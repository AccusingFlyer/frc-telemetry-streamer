"""
models/vision.py

Pydantic v2 schemas for AprilTag vision-targeting telemetry, as reported by
a robot's vision coprocessor (PhotonVision, Limelight, etc.) each tick.
Correlates back to `robot_hardware_state` via (match_id, team_number,
sequence_num) -- see `schema.sql::vision_targets` foreign key.
"""

from __future__ import annotations

import math

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.models.telemetry import MATCH_ELAPSED_CEILING_MS

# 36h11 is the AprilTag family used by FRC's vision system; this is the
# maximum tag ID theoretically encodable in that family, used as a loose
# sanity ceiling (the actual in-game tag set per season is far smaller).
MAX_APRILTAG_ID: int = 587

MAX_DETECTION_RANGE_M: float = 30.0
MAX_CAPTURE_LATENCY_MS: float = 1000.0

QUATERNION_NORM_TOLERANCE: float = 0.02  # allowed drift from a unit quaternion (|q| == 1)


class AprilTagPose(BaseModel):
    """
    A single AprilTag detection: the tag's 3D pose relative to the
    robot/camera, expressed as a translation vector (meters) plus a
    rotation quaternion.
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    tag_id: int = Field(ge=1, le=MAX_APRILTAG_ID)

    translation_x_m: float = Field(ge=-MAX_DETECTION_RANGE_M, le=MAX_DETECTION_RANGE_M)
    translation_y_m: float = Field(ge=-MAX_DETECTION_RANGE_M, le=MAX_DETECTION_RANGE_M)
    translation_z_m: float = Field(ge=-MAX_DETECTION_RANGE_M, le=MAX_DETECTION_RANGE_M)

    rotation_w: float = Field(ge=-1.0, le=1.0)
    rotation_x: float = Field(ge=-1.0, le=1.0)
    rotation_y: float = Field(ge=-1.0, le=1.0)
    rotation_z: float = Field(ge=-1.0, le=1.0)

    distance_m: float = Field(ge=0.0, le=MAX_DETECTION_RANGE_M)
    ambiguity: float = Field(ge=0.0, le=1.0, description="PnP pose ambiguity ratio; >0.2 is generally unreliable")

    @model_validator(mode="after")
    def _quaternion_is_approximately_normalized(self) -> "AprilTagPose":
        norm = math.sqrt(
            self.rotation_w**2 + self.rotation_x**2 + self.rotation_y**2 + self.rotation_z**2
        )
        if abs(norm - 1.0) > QUATERNION_NORM_TOLERANCE:
            raise ValueError(
                f"Rotation quaternion is not unit-normalized (|q|={norm:.4f}); "
                "this indicates a malformed vision pose solve, not valid sensor data"
            )
        return self

    @property
    def is_reliable(self) -> bool:
        """Conservative reliability heuristic used by the dashboard/consumers."""
        return self.ambiguity <= 0.2 and self.distance_m <= MAX_DETECTION_RANGE_M


class VisionFrame(BaseModel):
    """
    All AprilTag detections seen by one robot at one 20ms tick. `targets`
    may legitimately be empty (no tags in view this tick).
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    match_id: int = Field(ge=1)
    team_number: int = Field(ge=1, le=9999)

    sequence_num: int = Field(ge=0, description="Correlates to the matching robot_hardware_state row")
    match_elapsed_ms: int = Field(ge=0, le=MATCH_ELAPSED_CEILING_MS)
    timestamp_ms: int = Field(gt=0)

    capture_latency_ms: float = Field(ge=0.0, le=MAX_CAPTURE_LATENCY_MS)
    targets: list[AprilTagPose] = Field(default_factory=list, max_length=16)

    @model_validator(mode="after")
    def _no_duplicate_simultaneous_tag_ids(self) -> "VisionFrame":
        tag_ids = [t.tag_id for t in self.targets]
        if len(tag_ids) != len(set(tag_ids)):
            raise ValueError("Duplicate tag_id values within a single vision frame")
        return self

    @property
    def best_target(self) -> AprilTagPose | None:
        """The most reliable (lowest-ambiguity) detection in this frame, if any."""
        if not self.targets:
            return None
        return min(self.targets, key=lambda t: t.ambiguity)
