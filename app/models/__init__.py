"""
app.models

Public schema surface for the FRC Telemetry Streamer. Import from this
package (`from app.models import TelemetryFrame`) rather than reaching into
submodules directly, so internal reorganization doesn't break callers.
"""

from app.models.enums import AllianceColor, MatchStatus, MatchType, MotorController
from app.models.match import AllianceRoster, Match, MatchCreate, MatchStatusUpdate
from app.models.telemetry import (
    GyroState,
    MotorState,
    PowerState,
    RobotHardwareState,
    TelemetryBatch,
    TelemetryFrame,
)
from app.models.vision import AprilTagPose, VisionFrame

__all__ = [
    "AllianceColor",
    "MatchStatus",
    "MatchType",
    "MotorController",
    "AllianceRoster",
    "Match",
    "MatchCreate",
    "MatchStatusUpdate",
    "GyroState",
    "MotorState",
    "PowerState",
    "RobotHardwareState",
    "TelemetryBatch",
    "TelemetryFrame",
    "AprilTagPose",
    "VisionFrame",
]
