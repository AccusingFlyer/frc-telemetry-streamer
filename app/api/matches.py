# app/api/matches.py
"""
app/api/matches.py

REST endpoints for historical match querying: the match catalog and
per-match telemetry playback data consumed by the dashboard's Historical
Playback mode.

Mounted under the `/api` prefix in app/main.py -- keeps these
request/response, HTTP-shaped endpoints separate from the WebSocket
ingestion/broadcast/health surface in app/api/telemetry.py.
"""

import json
import logging
from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Query

from app.db.session import db

logger = logging.getLogger("frc_telemetry.api.matches")
router = APIRouter()


@router.get("/matches")
async def list_matches() -> list[dict[str, Any]]:
    """
    Returns every recorded match, most recently created first. Used to
    populate the dashboard's match-selector dropdown.

    All 6 alliance-roster team numbers (red_1_team .. blue_3_team) are
    included in the projection -- not just red_1_team -- so the frontend
    can populate a per-match team selector without a second round trip.
    """
    rows = await db.fetch_all(
        """
        SELECT match_id, event_key, match_type, match_number, set_number,
               red_1_team, red_2_team, red_3_team,
               blue_1_team, blue_2_team, blue_3_team,
               status
        FROM matches
        ORDER BY created_at DESC
        """
    )
    return rows


def _row_to_frame(row: dict[str, Any]) -> dict[str, Any]:
    """
    Reshapes a flattened `robot_hardware_state` row into the same nested
    envelope a live broadcast frame uses (see
    `TelemetryFrame.model_dump(mode="json")` in app/api/telemetry.py and
    the schema in app/models/telemetry.py: {..., hardware: {motors, gyro,
    power}}). Doing the reshape here -- instead of in the frontend -- lets
    the dashboard's existing `handleFrame()` consume live and historical
    frames through one code path.

    `motors_json` comes back from asyncpg as a JSON-text string: the pool's
    `init` hook (app/db/session.py::_init_connection) registers a
    passthrough jsonb codec that returns the raw text rather than an
    already-parsed Python object, so it must be json.loads()'d here.
    """
    motors_raw = row["motors_json"]
    motors = json.loads(motors_raw) if isinstance(motors_raw, str) else motors_raw

    return {
        "match_id": row["match_id"],
        "team_number": row["team_number"],
        "alliance": row["alliance"],
        "sequence_num": row["sequence_num"],
        "match_elapsed_ms": row["match_elapsed_ms"],
        "timestamp_ms": row["timestamp_ms"],
        "hardware": {
            "motors": motors,
            "gyro": {
                "heading_deg": row["gyro_heading_deg"],
                "pitch_deg": row["gyro_pitch_deg"],
                "roll_deg": row["gyro_roll_deg"],
                "angular_velocity_dps": row["gyro_angular_velocity_dps"],
            },
            "power": {
                "battery_voltage": row["battery_voltage"],
                "total_current_amps": row["total_current_amps"],
                "is_brownout": row["is_brownout"],
            },
        },
    }


@router.get("/matches/{match_id}/telemetry")
async def get_match_telemetry(
    match_id: int,
    team_number: int = Query(
        ...,
        ge=1,
        le=9999,
        description=(
            "Team to fetch telemetry for. Must be one of the 6 teams on "
            "this match's alliance rosters (see GET /api/matches)."
        ),
    ),
    start_ms: Optional[int] = Query(None, ge=0, description="Minimum match_elapsed_ms (inclusive)"),
    end_ms: Optional[int] = Query(None, ge=0, description="Maximum match_elapsed_ms (inclusive)"),
    downsample: int = Query(1, ge=1, le=1000, description="Return every Nth frame"),
) -> dict[str, Any]:
    """
    Historical telemetry for one robot in one match, ordered by
    sequence_num (equivalently, chronological order within that robot's
    stream). Powers the dashboard's Historical Playback mode.

    A match has 6 robots on the field at once (schema.sql: matches.red_1_team
    .. blue_3_team); the dashboard -- live or historical -- has always only
    ever plotted one robot's motors/gyro/power at a time (the live path
    fixes `motorIds` from whatever the first broadcast frame it sees
    contains), so this endpoint keeps that same single-robot shape.
    `team_number` is a required, caller-supplied parameter -- it is *not*
    inferred or defaulted, so the frontend's team selector is the sole
    source of truth for which of the 6 robots gets fetched. Requesting a
    team_number that did not play in this match (i.e. isn't one of the 6
    roster slots) is a 400, not a silently-empty result set, since that
    almost always means a stale/mismatched match_id + team_number pairing
    on the caller's side.

    `downsample=N` returns every Nth row *after* the DB has already
    ordered by sequence_num, so the returned series stays evenly spaced
    in time regardless of the underlying 50Hz rate -- this is what keeps
    a full ~2.5 minute match (~7500 frames/robot) light enough to hand to
    the browser over one HTTP response.
    """
    match = await db.fetch_one(
        """
        SELECT match_id, red_1_team, red_2_team, red_3_team,
               blue_1_team, blue_2_team, blue_3_team
        FROM matches
        WHERE match_id = ?
        """,
        (match_id,),
    )
    if match is None:
        raise HTTPException(status_code=404, detail=f"Match {match_id} not found")

    roster = {
        match["red_1_team"]: "red",
        match["red_2_team"]: "red",
        match["red_3_team"]: "red",
        match["blue_1_team"]: "blue",
        match["blue_2_team"]: "blue",
        match["blue_3_team"]: "blue",
    }
    if team_number not in roster:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Team {team_number} did not play in match {match_id}. "
                f"Valid teams for this match: {sorted(roster)}"
            ),
        )

    if start_ms is not None and end_ms is not None and start_ms > end_ms:
        raise HTTPException(status_code=400, detail="start_ms must be <= end_ms")

    # The `?::int IS NULL OR ...` pairing lets start_ms/end_ms stay fully
    # optional without branching the SQL string -- each bound parameter is
    # given an explicit ::int cast so asyncpg can resolve its type even
    # when the value passed is None (a bare untyped NULL parameter next
    # to a bigint column raises "could not determine data type").
    rows = await db.fetch_all(
        """
        SELECT match_id, team_number, alliance, sequence_num, match_elapsed_ms, timestamp_ms,
               battery_voltage, total_current_amps, is_brownout,
               gyro_heading_deg, gyro_pitch_deg, gyro_roll_deg, gyro_angular_velocity_dps,
               motors_json
        FROM robot_hardware_state
        WHERE match_id = ?
          AND team_number = ?
          AND (?::int IS NULL OR match_elapsed_ms >= ?)
          AND (?::int IS NULL OR match_elapsed_ms <= ?)
        ORDER BY sequence_num
        """,
        (match_id, team_number, start_ms, start_ms, end_ms, end_ms),
    )

    if not rows:
        # Not a 404/400: the match exists and team_number is a valid
        # roster slot, it just has no telemetry for this range yet (e.g.
        # a match that was registered but never played).
        logger.info(
            "No telemetry rows for match_id=%d team_number=%d (start_ms=%s, end_ms=%s)",
            match_id, team_number, start_ms, end_ms,
        )

    sampled = rows[::downsample] if downsample > 1 else rows
    frames = [_row_to_frame(row) for row in sampled]

    return {
        "match_id": match_id,
        "team_number": team_number,
        "alliance": roster[team_number],
        "downsample": downsample,
        "frame_count": len(frames),
        "frames": frames,
    }