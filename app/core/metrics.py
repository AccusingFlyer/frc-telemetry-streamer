# app/core/metrics.py
"""
app/core/metrics.py

Lightweight in-process performance metrics for multi-robot stress
testing (Step 3).

Design notes
------------
This is a single-process, single-event-loop FastAPI app -- there is no
cross-process aggregation to do -- so this deliberately avoids pulling
in `prometheus_client` (a registry + exposition format the app has no
other use for) in favor of a small stdlib-only recorder:

  - `Counter`: monotonic int increment. O(1), no allocation.
  - `Histogram`: fixed-capacity reservoir (`deque(maxlen=N)`) of raw
    samples. Percentiles are computed on *read* (a sort over at most
    `maxlen` floats), not maintained incrementally on every `observe()`.
    That keeps the hot-path cost of `observe()` at O(1) amortized
    (deque eviction, no sort) -- the O(n log n) read cost is only ever
    paid when something scrapes `/api/metrics`, not 300 times a second
    on the WebSocket ingest path.

Every `observe()`/`inc()` call is synchronous and allocation-free on the
steady-state path (the deque is pre-sized; appending past `maxlen`
evicts the oldest sample instead of growing). That makes every hook in
this module safe to call directly and unconditionally from the ingest
hot path, the batch writer's flush loop, and the DB layer, without
needing to guard them behind a "verbose mode" flag or await anything.

This module holds one process-wide singleton, `metrics`, following the
same pattern as `app.db.session.db` / `app.services.batch_writer.batch_writer`
/ `app.services.analytics.brownout_predictor`.
"""

from __future__ import annotations

import statistics
import time
from collections import deque
from typing import Deque, Optional


class Histogram:
    """Fixed-capacity sample reservoir with on-read percentile computation."""

    __slots__ = ("_samples", "_maxlen", "_count", "_sum")

    def __init__(self, maxlen: int = 5000) -> None:
        self._samples: Deque[float] = deque(maxlen=maxlen)
        self._maxlen = maxlen
        self._count = 0  # lifetime count, independent of the retained window
        self._sum = 0.0  # lifetime sum, for a mean that isn't skewed by eviction

    def observe(self, value: float) -> None:
        self._samples.append(value)
        self._count += 1
        self._sum += value

    def snapshot(self) -> dict:
        if not self._samples:
            return {
                "count": self._count, "windowed_count": 0, "mean": 0.0,
                "p50": 0.0, "p95": 0.0, "p99": 0.0, "min": 0.0, "max": 0.0,
            }
        ordered = sorted(self._samples)
        n = len(ordered)

        def pct(p: float) -> float:
            idx = min(n - 1, int(p * n))
            return ordered[idx]

        return {
            "count": self._count,
            "windowed_count": n,
            "mean": round(self._sum / self._count, 4) if self._count else 0.0,
            "p50": round(pct(0.50), 4),
            "p95": round(pct(0.95), 4),
            "p99": round(pct(0.99), 4),
            "min": round(ordered[0], 4),
            "max": round(ordered[-1], 4),
        }

    def clear(self) -> None:
        self._samples.clear()
        self._count = 0
        self._sum = 0.0


class Counter:
    __slots__ = ("_value",)

    def __init__(self) -> None:
        self._value = 0

    def inc(self, n: int = 1) -> None:
        self._value += n

    @property
    def value(self) -> int:
        return self._value


class StressMetrics:
    """
    Process-wide metrics singleton, exported as `metrics`.

    Grouped by the pipeline stage each metric instruments -- see the
    call sites this module is wired into:
      - ingest (app/api/telemetry.py): frame validation + predictor cost
      - batch_writer (app/services/batch_writer.py): flush cadence/size/duration
      - database (app/db/session.py): pool acquisition wait + insert latency
      - broadcast (app/api/telemetry.py): per-frame dashboard fan-out cost
    """

    def __init__(self) -> None:
        # -- ingest --------------------------------------------------------
        self.frames_received = Counter()
        self.frames_rejected = Counter()
        self.predictor_latency_us = Histogram()

        # -- batch writer ----------------------------------------------------
        self.flush_batch_sizes = Histogram(maxlen=2000)
        self.flush_interval_ms = Histogram(maxlen=2000)
        self.flush_duration_ms = Histogram(maxlen=2000)
        self.flush_rows_dropped = Counter()
        self.write_queue_depth = Histogram(maxlen=2000)
        self._last_flush_started_at: Optional[float] = None

        # -- database --------------------------------------------------------
        self.pool_acquire_wait_ms = Histogram(maxlen=5000)
        self.db_insert_latency_ms = Histogram(maxlen=5000)

        # -- broadcast -------------------------------------------------------
        self.broadcast_fanout_us = Histogram(maxlen=5000)

        self._started_at = time.monotonic()

    # -- batch writer hooks --------------------------------------------------

    def record_flush_start(self, queue_depth_before: int) -> float:
        """Call immediately before a flush begins. Returns a token for record_flush_done()."""
        now = time.perf_counter()
        if self._last_flush_started_at is not None:
            self.flush_interval_ms.observe((now - self._last_flush_started_at) * 1000.0)
        self._last_flush_started_at = now
        self.write_queue_depth.observe(queue_depth_before)
        return now

    def record_flush_done(self, started_at: float, batch_size: int, dropped: int) -> None:
        elapsed_ms = (time.perf_counter() - started_at) * 1000.0
        self.flush_duration_ms.observe(elapsed_ms)
        self.flush_batch_sizes.observe(batch_size)
        if dropped:
            self.flush_rows_dropped.inc(dropped)

    # -- reporting -------------------------------------------------------------

    def snapshot(self) -> dict:
        return {
            "uptime_s": round(time.monotonic() - self._started_at, 1),
            "ingest": {
                "frames_received": self.frames_received.value,
                "frames_rejected": self.frames_rejected.value,
                "predictor_latency_us": self.predictor_latency_us.snapshot(),
            },
            "batch_writer": {
                "flush_batch_sizes": self.flush_batch_sizes.snapshot(),
                "flush_interval_ms": self.flush_interval_ms.snapshot(),
                "flush_duration_ms": self.flush_duration_ms.snapshot(),
                "write_queue_depth_at_flush": self.write_queue_depth.snapshot(),
                "rows_dropped_total": self.flush_rows_dropped.value,
            },
            "database": {
                "pool_acquire_wait_ms": self.pool_acquire_wait_ms.snapshot(),
                "insert_latency_ms": self.db_insert_latency_ms.snapshot(),
            },
            "broadcast": {
                "fanout_us": self.broadcast_fanout_us.snapshot(),
            },
        }

    def log_summary(self, logger) -> None:
        """One-line-per-stage summary, for a periodic background logger during a stress run."""
        s = self.snapshot()
        bw = s["batch_writer"]
        db = s["database"]
        logger.info(
            "[metrics] ingest: recv=%d rej=%d predictor_p99=%.1fus | "
            "batch_writer: flush_p50/p99=%.1f/%.1fms size_p50=%d interval_p50=%.1fms | "
            "db: acquire_p99=%.2fms insert_p99=%.1fms | dropped=%d",
            s["ingest"]["frames_received"], s["ingest"]["frames_rejected"],
            s["ingest"]["predictor_latency_us"]["p99"],
            bw["flush_duration_ms"]["p50"], bw["flush_duration_ms"]["p99"],
            int(bw["flush_batch_sizes"]["p50"]), bw["flush_interval_ms"]["p50"],
            db["pool_acquire_wait_ms"]["p99"], db["insert_latency_ms"]["p99"],
            bw["rows_dropped_total"],
        )


# Process-wide singleton.
metrics = StressMetrics()