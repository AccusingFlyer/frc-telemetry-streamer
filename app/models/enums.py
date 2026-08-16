"""
models/enums.py

Shared enumerations used across match, hardware, and vision models.
Kept as plain `str, Enum` subclasses (rather than `IntEnum` or plain
`Literal`s) so values serialize as readable strings in JSON payloads and in
the SQLite/Postgres `TEXT` columns they're persisted to, while still being
comparable and exhaustively checkable in Python.
"""

from __future__ import annotations

from enum import Enum


class MatchType(str, Enum):
    """FRC match phase within an event."""

    PRACTICE = "practice"
    QUALIFICATION = "qualification"
    PLAYOFF = "playoff"


class MatchStatus(str, Enum):
    """Lifecycle status of a single match's telemetry session."""

    SCHEDULED = "scheduled"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    ABORTED = "aborted"


class AllianceColor(str, Enum):
    """Alliance color assignment for a robot within a match."""

    RED = "red"
    BLUE = "blue"


class MotorController(str, Enum):
    """
    Common FRC motor/controller combinations. Used for informational
    display and for applying controller-specific RPM ceilings if ever
    needed; validation ranges in `telemetry.py` currently use a single
    conservative envelope that covers all of these.
    """

    FALCON_500 = "falcon_500"
    KRAKEN_X60 = "kraken_x60"
    NEO = "neo"
    NEO_550 = "neo_550"
    CIM = "cim"
    MINI_CIM = "mini_cim"
    VICTOR_SPX_BRUSHED = "victor_spx_brushed"
    OTHER = "other"
