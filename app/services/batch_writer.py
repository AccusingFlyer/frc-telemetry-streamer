# app/services/batch_writer.py
"""
app/services/batch_writer.py

Background consumer that drains the write-queue of validated
`TelemetryFrame` objects and persists them to `robot_hardware_state` in
bounded batches.

Flush triggers (whichever fires first, per `Settings`):
  - the in-memory buffer reaches `settings.batch_max_frames` frames, or
  - `settings.batch_max_interval_ms` has elapsed since the *first* frame
    in the current buffer arrived.

This bounds both worst-case write latency (a lone frame trickling in
during a quiet period still lands in the DB within batch_max_interval_ms)
and worst-case transaction size (a traffic burst still flushes every
batch_max_frames rows, so the in-memory buffer never grows unbounded).

Vision-target rows (`vision_targets`) are intentionally out of scope here:
`TelemetryFrame` (Phase 1) only carries hardware state, so this writer's
sole responsibility is `robot_hardware_state`.
"""

import asyncio
import json
import logging
import time
from typing import List, Optional

from app.core.config import settings
from app.core.metrics import metrics
from app.db.session import Database, db
from app.models.telemetry import TelemetryFrame

logger = logging.getLogger("frc_telemetry.batch_writer")


_INSERT_SQL = """
    INSERT INTO robot_hardware_state (
        match_id, team_number, alliance, sequence_num, match_elapsed_ms,
        timestamp_ms, battery_voltage, total_current_amps, is_brownout,
        gyro_heading_deg, gyro_pitch_deg, gyro_roll_deg, gyro_angular_velocity_dps,
        motors_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def _frame_to_params(frame: TelemetryFrame) -> tuple:
    """
    Maps a validated `TelemetryFrame` onto the column order of `_INSERT_SQL`.
    `motors_json` matches the shape documented in schema.sql's comment on
    `robot_hardware_state.motors_json`:
        [{"motor_id": str, "can_id": int, "rpm": float,
          "percent_output": float, "current_amps": float, "temperature_c": float}, ...]
    """
    motors_json = json.dumps(
        [
            {
                "motor_id": motor.motor_id,
                "can_id": motor.can_id,
                "rpm": motor.rpm,
                "percent_output": motor.percent_output,
                "current_amps": motor.current_amps,
                "temperature_c": motor.temperature_c,
            }
            for motor in frame.hardware.motors
        ]
    )
    return (
        frame.match_id,
        frame.team_number,
        frame.alliance.value,
        frame.sequence_num,
        frame.match_elapsed_ms,
        frame.timestamp_ms,
        frame.hardware.power.battery_voltage,
        frame.hardware.power.total_current_amps,
        bool(frame.is_brownout),
        frame.hardware.gyro.heading_deg,
        frame.hardware.gyro.pitch_deg,
        frame.hardware.gyro.roll_deg,
        frame.hardware.gyro.angular_velocity_dps,
        motors_json,
    )


class BatchWriter:
    def __init__(
        self,
        database: Optional[Database] = None,
        max_frames: Optional[int] = None,
        max_interval_ms: Optional[int] = None,
        queue_max_size: Optional[int] = None,
    ) -> None:
        self._db = database or db
        self._max_frames = max_frames or settings.batch_max_frames
        self._max_interval_s = (max_interval_ms or settings.batch_max_interval_ms) / 1000.0
        self._queue_max_size = queue_max_size or settings.write_queue_max_size
        # `asyncio.Queue` and `asyncio.Event` bind to whichever event loop
        # first uses them and raise if later used from a different one.
        # Both are therefore created fresh in `start()` -- which always
        # runs on the loop that will actually drive this writer -- rather
        # than here at construction time, when no loop may even be running
        # yet (this class is instantiated once at module import).
        self._queue: Optional["asyncio.Queue[TelemetryFrame]"] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._task: Optional[asyncio.Task] = None
        self._frames_written_total = 0
        self._frames_dropped_total = 0

    # -- public API --------------------------------------------------------

    @property
    def queue_size(self) -> int:
        return self._queue.qsize() if self._queue is not None else 0

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def stats(self) -> dict:
        return {
            "frames_written_total": self._frames_written_total,
            "frames_dropped_total": self._frames_dropped_total,
            "queue_size": self.queue_size,
            "queue_max_size": self._queue_max_size,
        }

    async def enqueue(self, frame: TelemetryFrame) -> None:
        """
        Queues a validated frame for persistence.

        If the queue is full (the writer can't keep up with ingestion
        volume), the oldest buffered frame is dropped to admit the new one.
        An unbounded queue would eventually exhaust memory under sustained
        overload; blocking here would propagate backpressure all the way up
        into the WebSocket ingest loop and stall live ingestion entirely.
        Dropping the oldest, least-current frame is the better trade-off
        for a real-time telemetry stream.
        """
        if self._queue is None:
            raise RuntimeError("BatchWriter is not running. Call start() first.")

        try:
            self._queue.put_nowait(frame)
            return
        except asyncio.QueueFull:
            pass

        try:
            self._queue.get_nowait()
            self._frames_dropped_total += 1
            logger.warning(
                "Write queue full (max=%d) -- dropped oldest buffered frame to admit new one.",
                self._queue_max_size,
            )
        except asyncio.QueueEmpty:
            pass
        self._queue.put_nowait(frame)

    async def start(self) -> None:
        if self.is_running:
            logger.warning("BatchWriter.start() called while already running; ignoring.")
            return
        self._queue = asyncio.Queue(maxsize=self._queue_max_size)
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._run(), name="batch-writer")
        logger.info(
            "Batch writer started (max_frames=%d, max_interval=%.3fs, queue_max=%d)",
            self._max_frames, self._max_interval_s, self._queue_max_size,
        )

    async def stop(self) -> None:
        """
        Signals the consumer loop to stop, waits for it to exit (flushing
        its in-flight buffer on the way out), and then performs one final
        drain-and-flush of anything left in the queue -- so a shutdown
        mid-buffer never silently loses telemetry.
        """
        if self._task is None:
            return
        assert self._stop_event is not None  # set in start(), which must precede a live self._task

        self._stop_event.set()
        shutdown_timeout = self._max_interval_s + 5.0
        try:
            await asyncio.wait_for(self._task, timeout=shutdown_timeout)
        except asyncio.TimeoutError:
            logger.error("Batch writer did not stop within %.1fs; cancelling task.", shutdown_timeout)
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        finally:
            self._task = None

        remaining = self._drain_queue()
        if remaining:
            await self._flush(remaining)
            logger.info("Flushed %d remaining frame(s) on shutdown.", len(remaining))

    # -- internal ------------------------------------------------------------

    def _drain_queue(self) -> List[TelemetryFrame]:
        drained: List[TelemetryFrame] = []
        if self._queue is None:
            return drained
        while True:
            try:
                drained.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        return drained

    async def _run(self) -> None:
        # Guaranteed non-None: _run() only ever executes as the task created
        # in start(), immediately after both are freshly assigned there.
        assert self._queue is not None
        assert self._stop_event is not None
        queue = self._queue
        stop_event = self._stop_event

        buffer: List[TelemetryFrame] = []
        buffer_started_at: Optional[float] = None

        while not stop_event.is_set():
            timeout = self._time_until_deadline(buffer_started_at)

            try:
                frame = await asyncio.wait_for(queue.get(), timeout=timeout)
            except asyncio.TimeoutError:
                frame = None

            if frame is not None:
                if buffer_started_at is None:
                    buffer_started_at = time.monotonic()
                buffer.append(frame)

            hit_size_trigger = len(buffer) >= self._max_frames
            hit_time_trigger = (
                buffer_started_at is not None
                and (time.monotonic() - buffer_started_at) >= self._max_interval_s
            )

            if buffer and (hit_size_trigger or hit_time_trigger):
                await self._flush(buffer)
                buffer = []
                buffer_started_at = None

        # Stop was requested: flush whatever had already accumulated before
        # the loop exited. Anything that arrives after this point (a narrow
        # race) is handled by stop()'s explicit drain-and-flush.
        if buffer:
            await self._flush(buffer)

    def _time_until_deadline(self, buffer_started_at: Optional[float]) -> float:
        if buffer_started_at is None:
            # No partial batch in flight: wait up to one full interval for
            # the first frame, then re-check the stop condition. Bounded,
            # rather than blocking indefinitely.
            return self._max_interval_s
        elapsed = time.monotonic() - buffer_started_at
        return max(0.0, self._max_interval_s - elapsed)

    async def _flush(self, frames: List[TelemetryFrame]) -> None:
        if not frames:
            return
        # `record_flush_start` also measures the *interval* since the
        # previous flush (i.e. whether we're hitting the size trigger or
        # the time trigger under load -- distinguishable in the metrics
        # snapshot by comparing flush_interval_ms against
        # settings.batch_max_interval_ms) and the queue depth this flush
        # is draining from, which is the leading indicator of the writer
        # falling behind ingestion before frames actually start dropping.
        flush_started_at = metrics.record_flush_start(queue_depth_before=self.queue_size)

        params = [_frame_to_params(f) for f in frames]
        written, failures = await self._db.execute_many_resilient(_INSERT_SQL, params)
        self._frames_written_total += written
        self._frames_dropped_total += len(failures)

        metrics.record_flush_done(flush_started_at, batch_size=len(frames), dropped=len(failures))

        if failures:
            logger.error(
                "Batch flush: %d/%d frame(s) failed to persist and were dropped.",
                len(failures), len(frames),
            )
        logger.debug("Flushed batch of %d frame(s) (%d written, %d dropped).", len(frames), written, len(failures))


# Module-level singleton, started/stopped by app.main's lifespan and fed by
# app.api.telemetry's /ws/telemetry endpoint.
batch_writer = BatchWriter()