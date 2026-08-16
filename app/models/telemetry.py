# app/models/telemetry.py
"""
models/telemetry.py

Pydantic v2 schemas for the primary 50Hz (20ms) robot hardware telemetry
stream: per-motor state, gyro/IMU readings, power distribution readings,
and the top-level frame/batch envelopes that carry them over the wire.

These are the models the WebSocket ingestion endpoint will validate every
inbound JSON frame against (Phase 2), and the models the batch writer will
serialize back out for `executemany()` SQL inserts (Phase 2). Getting
validation right here is what keeps physically-impossible sensor readings
(a motor at 40,000 RPM, a battery at -3V, a frame from the future) out of
the database entirely, rather than trying to clean them up after the fact.

Immutability note: every model below is `frozen=True`. A single
`TelemetryFrame` instance is handed to two independent asyncio consumers
(the WebSocket broadcast fan-out and the SQL batch-write queue) and must
never be mutated by either one.

Phase 3 addition -- BrownoutPrediction / broadcast payload
------------------------------------------------------------
`BrownoutPrediction` is deliberately *not* a field on `TelemetryFrame`.
`TelemetryFrame` is `extra="forbid"` and is the schema inbound robot
publishers are validated against; a robot-side client has no business
sending prediction data, and bolting an optional field onto the ingest
schema just to reuse it for broadcast would blur that boundary and make
`model_validate_json` accept (or silently ignore) a field it shouldn't
know about.

Instead, `build_broadcast_payload()` composes the validated frame and a
`BrownoutPrediction` (produced by `app.services.analytics.BrownoutPredictor`)
into a single flat JSON-able dict at the point of broadcast, after
ingestion validation has already happened and the raw frame has already
been hashed off to the batch writer. The dashboard receives one message
per tick with a `prediction` object alongside the existing hardware
fields; nothing about the DB write path or the ingest validation path
changes.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from app.models.enums import AllianceColor, MotorController

# ---------------------------------------------------------------------------
# Domain constants -- derived from WPILib hardware specs and FRC game rules.
# Centralized here so validation ranges are self-documenting and there is
# exactly one place to update them if a rule/hardware assumption changes.
# ---------------------------------------------------------------------------

MIN_BATTERY_VOLTAGE: float = 0.0
MAX_BATTERY_VOLTAGE: float = 16.0  # absolute ceiling; lead-acid nominal is 12.7V resting
BROWNOUT_VOLTAGE_THRESHOLD: float = 6.8  # roboRIO 2.0 brownout protection engages ~6.8V

MIN_TOTAL_CURRENT_AMPS: float = 0.0
MAX_TOTAL_CURRENT_AMPS: float = 240.0  # PDH hard breaker ceiling

MIN_MOTOR_RPM: float = -6500.0  # covers Kraken X60 (6000), Falcon 500 (6380), NEO (5820) free speed
MAX_MOTOR_RPM: float = 6500.0

MIN_PERCENT_OUTPUT: float = -1.0
MAX_PERCENT_OUTPUT: float = 1.0

MIN_MOTOR_CURRENT_AMPS: float = 0.0
MAX_MOTOR_CURRENT_AMPS: float = 120.0  # generous stall-current ceiling across common FRC motors

MIN_MOTOR_TEMP_C: float = -40.0
MAX_MOTOR_TEMP_C: float = 130.0  # most FRC brushless motors thermal-limit in the 100-120C range

MATCH_DURATION_MS: int = 150_000
MATCH_ELAPSED_CEILING_MS: int = MATCH_DURATION_MS + 5_000  # small buffer for field-timer slack

CLOCK_SKEW_TOLERANCE_MS: int = 5_000  # max allowed robot/server clock drift

MAX_CAN_ID: int = 62  # CAN 2.0 addressable device ceiling on the FRC CAN bus


class MotorState(BaseModel):
    """
    A single motor controller's readings at one 20ms tick.

    `motor_id` is a human-assigned logical name (e.g. "front_left_drive",
    "shooter_flywheel") rather than just the CAN ID, so downstream
    dashboards/queries don't need a separate lookup table to make sense of
    the data.
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    motor_id: str = Field(min_length=1, max_length=32, description="Logical name, e.g. 'front_left_drive'")
    controller_type: MotorController = MotorController.OTHER
    can_id: int = Field(ge=0, le=MAX_CAN_ID)

    rpm: float = Field(ge=MIN_MOTOR_RPM, le=MAX_MOTOR_RPM)
    percent_output: float = Field(ge=MIN_PERCENT_OUTPUT, le=MAX_PERCENT_OUTPUT)
    current_amps: float = Field(ge=MIN_MOTOR_CURRENT_AMPS, le=MAX_MOTOR_CURRENT_AMPS)
    temperature_c: float = Field(ge=MIN_MOTOR_TEMP_C, le=MAX_MOTOR_TEMP_C)
    inverted: bool = False

    @property
    def is_overheating(self) -> bool:
        """True once a motor crosses into the thermal-warning band (>100C)."""
        return self.temperature_c > 100.0

    @property
    def is_likely_stalled(self) -> bool:
        """
        Heuristic: commanding significant output but seeing ~zero RPM back
        usually means the mechanism is jammed/stalled, not just idling.
        """
        return abs(self.percent_output) > 0.3 and abs(self.rpm) < 50.0


class GyroState(BaseModel):
    """Single-tick IMU/gyro reading (e.g. navX, Pigeon 2.0, ADIS16470)."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    heading_deg: float = Field(ge=-360.0, le=360.0, description="Yaw, field-relative")
    pitch_deg: float = Field(ge=-180.0, le=180.0)
    roll_deg: float = Field(ge=-180.0, le=180.0)
    angular_velocity_dps: float = Field(ge=-2000.0, le=2000.0, description="Yaw rate, degrees/sec")


class PowerState(BaseModel):
    """Power Distribution Panel/Hub summary reading for one tick."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    battery_voltage: float = Field(ge=MIN_BATTERY_VOLTAGE, le=MAX_BATTERY_VOLTAGE)
    total_current_amps: float = Field(ge=MIN_TOTAL_CURRENT_AMPS, le=MAX_TOTAL_CURRENT_AMPS)

    @property
    def is_brownout(self) -> bool:
        return self.battery_voltage < BROWNOUT_VOLTAGE_THRESHOLD


class RobotHardwareState(BaseModel):
    """All hardware subsystem readings bundled for a single 20ms tick."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    motors: list[MotorState] = Field(min_length=1, max_length=32)
    gyro: GyroState
    power: PowerState

    @field_validator("motors")
    @classmethod
    def _unique_motor_ids_and_can_ids(cls, motors: list[MotorState]) -> list[MotorState]:
        motor_ids = [m.motor_id for m in motors]
        if len(motor_ids) != len(set(motor_ids)):
            raise ValueError("Duplicate motor_id values within a single hardware frame")

        can_ids = [m.can_id for m in motors]
        if len(can_ids) != len(set(can_ids)):
            raise ValueError("Duplicate can_id values within a single hardware frame -- CAN bus IDs must be unique")

        return motors


class TelemetryFrame(BaseModel):
    """
    The top-level, wire-format telemetry frame: one robot, one 20ms tick.
    This is what the WebSocket ingestion endpoint parses each inbound JSON
    message into (Phase 2).
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    match_id: int = Field(ge=1)
    team_number: int = Field(ge=1, le=9999)
    alliance: AllianceColor

    sequence_num: int = Field(ge=0, description="Monotonic per (match_id, team_number) frame counter")
    match_elapsed_ms: int = Field(ge=0, le=MATCH_ELAPSED_CEILING_MS)
    timestamp_ms: int = Field(gt=0, description="Robot-side capture time, Unix epoch milliseconds")

    hardware: RobotHardwareState

    @field_validator("timestamp_ms")
    @classmethod
    def _timestamp_not_absurdly_future(cls, v: int) -> int:
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        if v > now_ms + CLOCK_SKEW_TOLERANCE_MS:
            raise ValueError(
                f"timestamp_ms ({v}) is more than {CLOCK_SKEW_TOLERANCE_MS}ms in the future "
                "-- check robot/server clock sync before trusting this frame"
            )
        return v

    @property
    def is_brownout(self) -> bool:
        return self.hardware.power.is_brownout


class TelemetryBatch(BaseModel):
    """
    A validated, strictly time-ordered batch of frames for a single robot,
    queued for one non-blocking `executemany()` SQL write (see Phase 2
    batch-writer service).

    Capping `frames` at 250 keeps a single batch's SQL transaction small
    (250 frames @ 50Hz == 5 seconds of telemetry), which bounds both
    worst-case write-lock hold time and the memory footprint of any one
    queue item.
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    match_id: int = Field(ge=1)
    team_number: int = Field(ge=1, le=9999)
    frames: list[TelemetryFrame] = Field(min_length=1, max_length=250)

    @model_validator(mode="after")
    def _validate_batch_consistency_and_ordering(self) -> "TelemetryBatch":
        prev_seq: int | None = None
        prev_ts: int | None = None

        for frame in self.frames:
            if frame.match_id != self.match_id:
                raise ValueError(
                    f"Frame match_id={frame.match_id} does not match batch match_id={self.match_id}"
                )
            if frame.team_number != self.team_number:
                raise ValueError(
                    f"Frame team_number={frame.team_number} does not match "
                    f"batch team_number={self.team_number}"
                )

            if prev_seq is not None:
                if frame.sequence_num <= prev_seq:
                    raise ValueError(
                        f"Out-of-order sequence_num: frame {frame.sequence_num} "
                        f"follows {prev_seq} but must strictly increase"
                    )
                if frame.timestamp_ms < prev_ts:  # type: ignore[operator]
                    raise ValueError(
                        f"Non-monotonic timestamp_ms: frame at {frame.timestamp_ms} "
                        f"follows {prev_ts} -- clock went backwards"
                    )

            prev_seq = frame.sequence_num
            prev_ts = frame.timestamp_ms

        return self

    @property
    def frame_count(self) -> int:
        return len(self.frames)


# ---------------------------------------------------------------------------
# Phase 3: live brownout prediction -- broadcast-only schema
# ---------------------------------------------------------------------------

class BrownoutPrediction(BaseModel):
    """
    One tick's output from app.services.analytics.BrownoutPredictor.

    Not `extra="forbid"`-strict against inbound data because this model is
    never used to validate anything a client sends -- it's constructed
    directly from a `PredictionResult` dataclass on the server and only
    ever serialized outward. `strict=True` still applies so a programming
    error upstream (e.g. accidentally passing a numpy.float64 through)
    fails loudly in dev rather than silently coercing.
    """

    model_config = ConfigDict(strict=True, frozen=True)

    dv_dt: float = Field(description="Trailing fit slope, volts/second (negative == discharging)")
    r2: float = Field(ge=0.0, le=1.0, description="Trailing fit quality, 0-1")
    time_to_threshold_s: Optional[float] = Field(
        default=None,
        description="Linear-extrapolated seconds to brownout threshold; null if not falling or not extrapolating",
    )
    brownout_warning: bool = Field(description="True if a brownout is predicted within the configured horizon")
    confidence: float = Field(
        ge=0.0, le=1.0,
        description="Bounded heuristic (R^2 * horizon proximity), not a calibrated probability",
    )

    @classmethod
    def from_result(cls, result: Any) -> "BrownoutPrediction":
        """Build directly from an app.services.analytics.PredictionResult (kept decoupled via duck typing to avoid models -> services import)."""
        return cls(
            dv_dt=result.dv_dt,
            r2=result.r2,
            time_to_threshold_s=result.time_to_threshold_s,
            brownout_warning=result.brownout_warning,
            confidence=result.confidence,
        )


def build_broadcast_payload(frame: TelemetryFrame, prediction: BrownoutPrediction) -> dict[str, Any]:
    """
    Compose the validated inbound frame and its live prediction into the
    single flat dict published to /ws/dashboard clients. This is the only
    place prediction data and hardware telemetry are combined -- the
    ingest validation path (TelemetryFrame) and the DB write path
    (batch_writer, fed the bare `frame`) never see this shape.
    """
    payload = frame.model_dump(mode="json")
    payload["prediction"] = prediction.model_dump(mode="json")
    return payload