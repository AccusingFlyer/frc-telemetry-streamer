"""
tests/test_models.py

Unit tests for the Phase 1 Pydantic models. These focus on the safety-
critical validation paths: out-of-range sensor values, malformed vision
poses, and frame/batch sequencing -- the exact conditions that must never
reach the database.

Run with: pytest tests/test_models.py -v
"""

from __future__ import annotations

import time

import pytest
from pydantic import ValidationError

from app.models import (
    AllianceColor,
    AllianceRoster,
    AprilTagPose,
    GyroState,
    MatchCreate,
    MatchType,
    MotorState,
    PowerState,
    RobotHardwareState,
    TelemetryBatch,
    TelemetryFrame,
    VisionFrame,
)


def _make_motor(**overrides) -> MotorState:
    defaults = dict(
        motor_id="front_left_drive",
        can_id=1,
        rpm=3000.0,
        percent_output=0.5,
        current_amps=20.0,
        temperature_c=45.0,
    )
    defaults.update(overrides)
    return MotorState(**defaults)


def _make_hardware(**motor_overrides) -> RobotHardwareState:
    return RobotHardwareState(
        motors=[_make_motor(**motor_overrides)],
        gyro=GyroState(heading_deg=90.0, pitch_deg=0.0, roll_deg=0.0, angular_velocity_dps=10.0),
        power=PowerState(battery_voltage=12.6, total_current_amps=30.0),
    )


def _make_frame(sequence_num: int = 0, timestamp_ms: int | None = None, **hw_overrides) -> TelemetryFrame:
    ts = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
    return TelemetryFrame(
        match_id=1,
        team_number=5511,
        alliance=AllianceColor.RED,
        sequence_num=sequence_num,
        match_elapsed_ms=sequence_num * 20,
        timestamp_ms=ts,
        hardware=_make_hardware(**hw_overrides),
    )


# ---------------------------------------------------------------------------
# MotorState / PowerState range validation
# ---------------------------------------------------------------------------

class TestMotorStateValidation:
    def test_valid_motor_state_accepted(self) -> None:
        motor = _make_motor()
        assert motor.rpm == 3000.0

    def test_rpm_over_ceiling_rejected(self) -> None:
        with pytest.raises(ValidationError):
            _make_motor(rpm=10_000.0)

    def test_percent_output_out_of_range_rejected(self) -> None:
        with pytest.raises(ValidationError):
            _make_motor(percent_output=1.5)

    def test_negative_current_rejected(self) -> None:
        with pytest.raises(ValidationError):
            _make_motor(current_amps=-5.0)

    def test_is_likely_stalled_heuristic(self) -> None:
        stalled = _make_motor(percent_output=0.8, rpm=5.0)
        spinning = _make_motor(percent_output=0.8, rpm=3000.0)
        assert stalled.is_likely_stalled is True
        assert spinning.is_likely_stalled is False


class TestPowerStateValidation:
    def test_voltage_above_ceiling_rejected(self) -> None:
        with pytest.raises(ValidationError):
            PowerState(battery_voltage=20.0, total_current_amps=10.0)

    def test_negative_voltage_rejected(self) -> None:
        with pytest.raises(ValidationError):
            PowerState(battery_voltage=-1.0, total_current_amps=10.0)

    def test_brownout_detection(self) -> None:
        healthy = PowerState(battery_voltage=12.5, total_current_amps=20.0)
        browned_out = PowerState(battery_voltage=6.0, total_current_amps=20.0)
        assert healthy.is_brownout is False
        assert browned_out.is_brownout is True


class TestRobotHardwareState:
    def test_duplicate_motor_ids_rejected(self) -> None:
        with pytest.raises(ValidationError):
            RobotHardwareState(
                motors=[_make_motor(can_id=1), _make_motor(can_id=2)],  # same motor_id, different can_id
                gyro=GyroState(heading_deg=0.0, pitch_deg=0.0, roll_deg=0.0, angular_velocity_dps=0.0),
                power=PowerState(battery_voltage=12.0, total_current_amps=10.0),
            )

    def test_duplicate_can_ids_rejected(self) -> None:
        with pytest.raises(ValidationError):
            RobotHardwareState(
                motors=[
                    _make_motor(motor_id="left", can_id=1),
                    _make_motor(motor_id="right", can_id=1),  # duplicate CAN id
                ],
                gyro=GyroState(heading_deg=0.0, pitch_deg=0.0, roll_deg=0.0, angular_velocity_dps=0.0),
                power=PowerState(battery_voltage=12.0, total_current_amps=10.0),
            )


# ---------------------------------------------------------------------------
# TelemetryFrame / TelemetryBatch sequencing
# ---------------------------------------------------------------------------

class TestTelemetryFrame:
    def test_future_timestamp_rejected(self) -> None:
        far_future_ms = int(time.time() * 1000) + 60_000
        with pytest.raises(ValidationError):
            _make_frame(timestamp_ms=far_future_ms)

    def test_frame_is_immutable(self) -> None:
        frame = _make_frame()
        with pytest.raises(ValidationError):
            frame.sequence_num = 99  # type: ignore[misc]


class TestTelemetryBatch:
    def test_valid_increasing_sequence_accepted(self) -> None:
        base_ts = int(time.time() * 1000)
        frames = [_make_frame(sequence_num=i, timestamp_ms=base_ts + i * 20) for i in range(5)]
        batch = TelemetryBatch(match_id=1, team_number=5511, frames=frames)
        assert batch.frame_count == 5

    def test_out_of_order_sequence_rejected(self) -> None:
        base_ts = int(time.time() * 1000)
        frames = [
            _make_frame(sequence_num=0, timestamp_ms=base_ts),
            _make_frame(sequence_num=0, timestamp_ms=base_ts + 20),  # repeats sequence_num=0
        ]
        with pytest.raises(ValidationError):
            TelemetryBatch(match_id=1, team_number=5511, frames=frames)

    def test_mismatched_match_id_in_frame_rejected(self) -> None:
        frame = _make_frame(sequence_num=0)  # match_id=1
        wrong_match_frame = frame.model_copy(update={"match_id": 2})
        with pytest.raises(ValidationError):
            TelemetryBatch(match_id=1, team_number=5511, frames=[frame, wrong_match_frame])

    def test_batch_size_ceiling_enforced(self) -> None:
        base_ts = int(time.time() * 1000)
        frames = [_make_frame(sequence_num=i, timestamp_ms=base_ts + i * 20) for i in range(251)]
        with pytest.raises(ValidationError):
            TelemetryBatch(match_id=1, team_number=5511, frames=frames)


# ---------------------------------------------------------------------------
# Vision models
# ---------------------------------------------------------------------------

class TestAprilTagPose:
    def test_valid_unit_quaternion_accepted(self) -> None:
        pose = AprilTagPose(
            tag_id=7,
            translation_x_m=1.2,
            translation_y_m=0.3,
            translation_z_m=0.5,
            rotation_w=1.0,
            rotation_x=0.0,
            rotation_y=0.0,
            rotation_z=0.0,
            distance_m=1.3,
            ambiguity=0.05,
        )
        assert pose.is_reliable is True

    def test_non_normalized_quaternion_rejected(self) -> None:
        with pytest.raises(ValidationError):
            AprilTagPose(
                tag_id=7,
                translation_x_m=1.0,
                translation_y_m=1.0,
                translation_z_m=1.0,
                rotation_w=0.9,
                rotation_x=0.5,
                rotation_y=0.5,
                rotation_z=0.5,  # |q| = sqrt(0.81 + 0.75) ~= 1.249 -- not unit-normalized
                distance_m=1.0,
                ambiguity=0.1,
            )

    def test_high_ambiguity_marks_unreliable(self) -> None:
        pose = AprilTagPose(
            tag_id=7,
            translation_x_m=1.0,
            translation_y_m=0.0,
            translation_z_m=0.0,
            rotation_w=1.0,
            rotation_x=0.0,
            rotation_y=0.0,
            rotation_z=0.0,
            distance_m=1.0,
            ambiguity=0.4,
        )
        assert pose.is_reliable is False


class TestVisionFrame:
    def test_duplicate_tag_ids_rejected(self) -> None:
        tag = AprilTagPose(
            tag_id=3,
            translation_x_m=1.0,
            translation_y_m=0.0,
            translation_z_m=0.0,
            rotation_w=1.0,
            rotation_x=0.0,
            rotation_y=0.0,
            rotation_z=0.0,
            distance_m=1.0,
            ambiguity=0.05,
        )
        with pytest.raises(ValidationError):
            VisionFrame(
                match_id=1,
                team_number=5511,
                sequence_num=0,
                match_elapsed_ms=0,
                timestamp_ms=int(time.time() * 1000),
                capture_latency_ms=15.0,
                targets=[tag, tag],
            )

    def test_empty_targets_is_valid(self) -> None:
        frame = VisionFrame(
            match_id=1,
            team_number=5511,
            sequence_num=0,
            match_elapsed_ms=0,
            timestamp_ms=int(time.time() * 1000),
            capture_latency_ms=15.0,
            targets=[],
        )
        assert frame.best_target is None


# ---------------------------------------------------------------------------
# Match models
# ---------------------------------------------------------------------------

class TestMatchCreate:
    def test_valid_match_accepted(self) -> None:
        match = MatchCreate(
            event_key="2026mnmi",
            match_type=MatchType.QUALIFICATION,
            match_number=42,
            red=AllianceRoster(team_1=1114, team_2=254, team_3=5511),
            blue=AllianceRoster(team_1=118, team_2=971, team_3=2056),
        )
        assert match.match_number == 42

    def test_team_on_both_alliances_rejected(self) -> None:
        with pytest.raises(ValidationError):
            MatchCreate(
                event_key="2026mnmi",
                match_type=MatchType.QUALIFICATION,
                match_number=42,
                red=AllianceRoster(team_1=1114, team_2=254, team_3=5511),
                blue=AllianceRoster(team_1=1114, team_2=971, team_3=2056),  # 1114 duplicated
            )

    def test_duplicate_teams_within_alliance_rejected(self) -> None:
        with pytest.raises(ValidationError):
            AllianceRoster(team_1=1114, team_2=1114, team_3=5511)
