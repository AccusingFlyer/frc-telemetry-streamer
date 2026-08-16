"""
models/match.py

Pydantic v2 schemas for FRC match metadata: the anchor record that all
high-frequency telemetry (robot_hardware_state, vision_targets) foreign-keys
into. These models are used both for validating inbound "create/start match"
API payloads and for shaping outbound query results.
"""

from __future__ import annotations

from datetime import datetime, timezone

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from app.models.enums import AllianceColor, MatchStatus, MatchType

# 2m30s standard FRC match: 15s autonomous + 2m15s teleop. A small buffer is
# allowed on top of this for field-management/clock-sync slack elsewhere,
# but this constant represents the *nominal* match length.
MATCH_DURATION_MS: int = 150_000


class AllianceRoster(BaseModel):
    """The three team numbers making up one alliance in a match."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    team_1: int = Field(ge=1, le=9999)
    team_2: int = Field(ge=1, le=9999)
    team_3: int = Field(ge=1, le=9999)

    @model_validator(mode="after")
    def _teams_are_unique(self) -> "AllianceRoster":
        teams = {self.team_1, self.team_2, self.team_3}
        if len(teams) != 3:
            raise ValueError("Alliance roster must contain 3 distinct team numbers")
        return self


class MatchCreate(BaseModel):
    """
    Inbound payload for registering a match before telemetry starts
    flowing. This is intentionally decoupled from `Match` (the persisted
    read model) since creation doesn't yet have a `match_id`, scores, or
    actual start/end timestamps.
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    event_key: str = Field(min_length=1, max_length=16, description="TBA-style event code, e.g. '2026mnmi'")
    match_type: MatchType
    match_number: int = Field(gt=0)
    set_number: int = Field(default=1, gt=0, description="Playoff set number; always 1 for qualification/practice")

    red: AllianceRoster
    blue: AllianceRoster

    scheduled_start_utc: datetime | None = None

    @model_validator(mode="after")
    def _no_team_plays_both_alliances(self) -> "MatchCreate":
        red_teams = {self.red.team_1, self.red.team_2, self.red.team_3}
        blue_teams = {self.blue.team_1, self.blue.team_2, self.blue.team_3}
        overlap = red_teams & blue_teams
        if overlap:
            raise ValueError(f"Teams {overlap} cannot appear on both alliances in the same match")
        return self


class Match(BaseModel):
    """
    Persisted match record, as read back from the `matches` table.
    Mirrors `schema.sql::matches` column-for-column.
    """

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    match_id: int = Field(ge=1)
    event_key: str = Field(min_length=1, max_length=16)
    match_type: MatchType
    match_number: int = Field(gt=0)
    set_number: int = Field(default=1, gt=0)

    red: AllianceRoster
    blue: AllianceRoster

    scheduled_start_utc: datetime | None = None
    actual_start_utc: datetime | None = None
    actual_end_utc: datetime | None = None

    status: MatchStatus = MatchStatus.SCHEDULED

    red_score: int | None = Field(default=None, ge=0)
    blue_score: int | None = Field(default=None, ge=0)

    created_at: datetime

    @model_validator(mode="after")
    def _end_after_start(self) -> "Match":
        if self.actual_start_utc and self.actual_end_utc:
            if self.actual_end_utc < self.actual_start_utc:
                raise ValueError("actual_end_utc cannot precede actual_start_utc")
            elapsed = (self.actual_end_utc - self.actual_start_utc).total_seconds() * 1000
            # Generous ceiling: nominal match + 30s of field-management slack
            if elapsed > MATCH_DURATION_MS + 30_000:
                raise ValueError(
                    f"Match duration {elapsed:.0f}ms exceeds plausible ceiling "
                    f"({MATCH_DURATION_MS + 30_000}ms); check timestamps"
                )
        return self

    def alliance_of(self, team_number: int) -> AllianceColor | None:
        """Return which alliance a given team number played on, if any."""
        red_teams = {self.red.team_1, self.red.team_2, self.red.team_3}
        blue_teams = {self.blue.team_1, self.blue.team_2, self.blue.team_3}
        if team_number in red_teams:
            return AllianceColor.RED
        if team_number in blue_teams:
            return AllianceColor.BLUE
        return None


class MatchStatusUpdate(BaseModel):
    """Minimal payload for transitioning a match's lifecycle status."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    status: MatchStatus
    at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("at")
    @classmethod
    def _not_in_future(cls, v: datetime) -> datetime:
        now = datetime.now(timezone.utc)
        if v > now:
            raise ValueError("Status update timestamp cannot be in the future")
        return v
