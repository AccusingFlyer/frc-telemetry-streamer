"""
app/services/analytics.py

Live, per-team stateful brownout prediction for the 50Hz telemetry stream.

This is the online counterpart to scripts/analyze_brownouts.py's offline
vectorized regression. The math is identical (trailing least-squares slope
+ R^2 over a fixed-size window, linear extrapolation to a voltage
threshold), but the implementation here is deliberately *not* numpy-based.

Why not numpy on the hot path
------------------------------
The offline script vectorizes over an entire match's worth of history at
once (thousands of rows), which is where numpy wins. Here we get exactly
one new sample at a time, 50 times a second, per robot. Building a numpy
array (or a sliding_window_view) out of a 10-element window on every tick
would mean an array allocation + dtype dispatch per frame per team --
pure GC/allocator pressure for a "vectorized" op that's only 10 elements
wide to begin with.

Instead, each team's rolling window keeps O(1) running sums (n, Sx, Sy,
Sxy, Sxx, Syy) over a `collections.deque(maxlen=WINDOW)`. Every new frame:
  - evicts the oldest sample's contribution from the running sums in O(1)
    if the window is full,
  - folds the new sample's contribution into the running sums in O(1),
  - recomputes slope/R^2 from the running sums with a handful of scalar
    float ops.
No allocations, no Python-level loop over the window, no numpy import
needed on this path at all. This is the same closed-form least-squares
identity the offline script uses (sum-of-deviations form); it's just
expressed as incremental sums instead of a batched numpy reduction.

State lifecycle
----------------
Windows are keyed by (match_id, team_number) rather than just
team_number, because match_elapsed_ms resets to 0 at the start of every
match -- carrying a team's window across a match boundary would let the
regression fit a phantom voltage jump/discontinuity at t=0. Call
`clear_match()` when a match ends (e.g. from the match-end API handler)
to bound memory; stale entries are otherwise harmless (10-tuple deques
per key) but there's no reason to keep them once a match table row is
final.
"""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional

logger = logging.getLogger("frc_telemetry.analytics")

# Mirrors scripts/analyze_brownouts.py defaults -- keep these two in sync
# if either the live or offline threshold ever changes.
DEFAULT_WINDOW: int = 10                 # ticks; 10 * 20ms = 200ms trailing window
DEFAULT_HORIZON_MS: int = 500            # flag if extrapolated crossing is within this horizon
DEFAULT_R2_FLOOR: float = 0.6            # minimum fit quality to trust the slope
DEFAULT_VOLTAGE_THRESHOLD: float = 6.8   # roboRIO 2.0 brownout protection engages here


@dataclass(frozen=True, slots=True)
class PredictionResult:
    """Output of one BrownoutPredictor.predict() call. Cheap to construct (slots, no defaults to resolve)."""

    dv_dt: float
    r2: float
    time_to_threshold_s: Optional[float]  # None == not falling / not extrapolating (treated as +inf)
    brownout_warning: bool
    confidence: float


class _WindowState:
    """
    Fixed-size trailing window for one (match_id, team_number) key, with
    O(1)-maintained least-squares running sums. Not thread-safe -- callers
    (the WebSocket ingest handler) run single-threaded on the asyncio
    event loop, so no lock is needed as long as `predict()` is only ever
    awaited/called from that loop.
    """

    __slots__ = (
        "times",
        "voltages",
        "window",
        "sum_x",
        "sum_y",
        "sum_xy",
        "sum_xx",
        "sum_yy",
    )

    def __init__(self, window: int) -> None:
        self.window = window
        self.times: Deque[float] = deque(maxlen=window)
        self.voltages: Deque[float] = deque(maxlen=window)
        self.sum_x = 0.0
        self.sum_y = 0.0
        self.sum_xy = 0.0
        self.sum_xx = 0.0
        self.sum_yy = 0.0

    def push(self, t_s: float, voltage: float) -> None:
        if len(self.times) == self.window:
            old_t = self.times.popleft()
            old_v = self.voltages.popleft()
            self.sum_x -= old_t
            self.sum_y -= old_v
            self.sum_xy -= old_t * old_v
            self.sum_xx -= old_t * old_t
            self.sum_yy -= old_v * old_v

        self.times.append(t_s)
        self.voltages.append(voltage)
        self.sum_x += t_s
        self.sum_y += voltage
        self.sum_xy += t_s * voltage
        self.sum_xx += t_s * t_s
        self.sum_yy += voltage * voltage

    @property
    def n(self) -> int:
        return len(self.times)

    def slope_and_r2(self) -> tuple[float, float]:
        """
        Closed-form least-squares slope + R^2 from the running sums, using
        the standard sum-of-squares identity (equivalent to the
        mean-centered deviation form the offline script uses, just
        expressed without materializing the deviations):

            ss_xx = Sxx - Sx^2/n
            ss_yy = Syy - Sy^2/n
            ss_xy = Sxy - Sx*Sy/n
        """
        n = self.n
        if n < self.window:
            return 0.0, 0.0

        ss_xy = self.sum_xy - (self.sum_x * self.sum_y) / n
        ss_xx = self.sum_xx - (self.sum_x * self.sum_x) / n
        ss_yy = self.sum_yy - (self.sum_y * self.sum_y) / n

        slope = ss_xy / ss_xx if ss_xx != 0.0 else 0.0
        denom = ss_xx * ss_yy
        r2 = (ss_xy * ss_xy) / denom if denom != 0.0 else 0.0
        return slope, r2


class BrownoutPredictor:
    """
    Stateful, synchronous brownout predictor. One instance is shared
    across all connected teams/matches for the process lifetime (create
    it once in app.main's lifespan and hand the same instance to the
    ingest router).

    `predict()` is pure CPU-bound arithmetic -- O(1), no I/O, no await --
    so it's called synchronously and directly on the event loop between
    validating an inbound frame and enqueuing/broadcasting it. It must
    stay that way: never make this method `async def` or give it a reason
    to block, or every ingest connection stalls behind it.
    """

    def __init__(
        self,
        window: int = DEFAULT_WINDOW,
        horizon_ms: int = DEFAULT_HORIZON_MS,
        r2_floor: float = DEFAULT_R2_FLOOR,
        voltage_threshold: float = DEFAULT_VOLTAGE_THRESHOLD,
    ) -> None:
        self._window = window
        self._horizon_s = horizon_ms / 1000.0
        self._r2_floor = r2_floor
        self._voltage_threshold = voltage_threshold
        self._states: dict[tuple[int, int], _WindowState] = {}

    def predict(
        self,
        match_id: int,
        team_number: int,
        match_elapsed_ms: int,
        battery_voltage: float,
    ) -> PredictionResult:
        key = (match_id, team_number)
        state = self._states.get(key)
        if state is None:
            state = _WindowState(self._window)
            self._states[key] = state

        t_s = match_elapsed_ms / 1000.0
        state.push(t_s, battery_voltage)

        dv_dt, r2 = state.slope_and_r2()

        time_to_threshold_s: Optional[float] = None
        warning = False
        confidence = 0.0

        declining = dv_dt < 0.0
        above_threshold = battery_voltage > self._voltage_threshold
        have_full_window = state.n == self._window

        if declining and above_threshold and have_full_window:
            time_to_threshold_s = (battery_voltage - self._voltage_threshold) / -dv_dt
            if time_to_threshold_s <= self._horizon_s and r2 >= self._r2_floor:
                warning = True
                proximity = 1.0 - (time_to_threshold_s / self._horizon_s)
                proximity = 0.0 if proximity < 0.0 else (1.0 if proximity > 1.0 else proximity)
                confidence = r2 * proximity

        return PredictionResult(
            dv_dt=dv_dt,
            r2=r2,
            time_to_threshold_s=time_to_threshold_s,
            brownout_warning=warning,
            confidence=confidence,
        )

    def clear_match(self, match_id: int) -> None:
        """Drop all per-team windows for a finished match. Call this from the match-end handler."""
        stale_keys = [key for key in self._states if key[0] == match_id]
        for key in stale_keys:
            del self._states[key]
        if stale_keys:
            logger.info("Cleared %d brownout-predictor window(s) for match_id=%d", len(stale_keys), match_id)

    def reset(self, match_id: int, team_number: int) -> None:
        """Drop a single team's window (e.g. on reconnect after a gap, to avoid a stale-window discontinuity)."""
        self._states.pop((match_id, team_number), None)


# Process-wide singleton. Constructed once in app.main's lifespan and
# imported directly by app.api.telemetry, mirroring the existing
# app.db.session.db / app.services.batch_writer.batch_writer pattern.
brownout_predictor = BrownoutPredictor()