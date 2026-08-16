"""
scripts/analyze_brownouts.py

Phase 3: Predictive brownout analysis over historical robot_hardware_state
telemetry.

Given a match_id (and optionally a team_number), this script:

  1. Pulls the ordered 50Hz battery_voltage time series from PostgreSQL.
  2. Computes a trailing rolling linear regression (dV/dt slope + R^2) over
     the voltage series using a fully vectorized O(N) implementation
     (numpy.lib.stride_tricks.sliding_window_view -- no per-row Python loop).
  3. Uses that trailing slope to linearly extrapolate time-to-threshold
     (6.8V) at each tick, and flags a WARNING wherever the extrapolated
     crossing falls inside a configurable horizon AND the fit quality (R^2)
     clears a configurable confidence floor.
  4. Locates actual brownout onsets (voltage crossing below 6.8V) and, for
     each one, reports the earliest contiguous WARNING tick that preceded
     it -- i.e. the realized lead time a causal, real-time model running
     on this same data stream could have achieved.
  5. Prints a terminal summary per event plus an aggregate table.

Model note: the "probability" column is not a calibrated statistical
probability. It is a bounded heuristic, confidence = R^2 * proximity,
where proximity is how close (in time, relative to the horizon) the
extrapolated crossing is. It is meant to rank warnings by how much a
real-time system should trust them, not to be interpreted as P(brownout).

Live counterpart: app/services/analytics.py's BrownoutPredictor computes
the same slope/R^2/time-to-threshold math per-tick, online, for the
/ws/dashboard broadcast. This script is the offline/retrospective tool
for tuning that predictor's window/horizon/R^2-floor parameters against
real match history and reporting how much lead time it would have bought.

Data source note (Phase 3 change)
----------------------------------
This script previously read from a local SQLite file via `sqlite3`. The
service now persists to PostgreSQL through an `asyncpg` pool
(app/db/session.py). This script is intentionally kept as a *standalone*
asyncpg client rather than importing and driving the full
`app.db.session.Database` wrapper: that wrapper's `connect()` also runs
`_init_schema()` (executes schema.sql against the target database) on
every connect, which is the right behavior for the running service but
is not something a read-only offline analysis script should be doing as
a side effect. A single `asyncpg.connect()` is used for the one query
this script needs; if this script grows more queries later, switching it
over to `app.db.session.Database` (and just skipping/guarding the schema
step) is a reasonable follow-up.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from dataclasses import dataclass

import asyncpg
import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view

BROWNOUT_VOLTAGE_THRESHOLD_DEFAULT = 6.8  # roboRIO 2.0 brownout protection engages here
ROLLING_WINDOW_DEFAULT = 10               # ticks; 10 * 20ms = 200ms trailing window
WARNING_HORIZON_MS_DEFAULT = 500          # flag if extrapolated crossing is within this horizon
R2_CONFIDENCE_FLOOR_DEFAULT = 0.6         # minimum fit quality to trust the slope


# ---------------------------------------------------------------------------
# Data access
# ---------------------------------------------------------------------------

async def load_frames(database_url: str, match_id: int, team_number: int | None) -> pd.DataFrame:
    """
    Async PostgreSQL equivalent of the old sqlite3-based loader. Opens a
    single short-lived connection (this is a one-shot CLI script, not a
    long-running service, so a full pool is unnecessary), runs one query,
    and returns the same shape of DataFrame the rest of the script already
    expects -- so annotate()/find_events()/print_* below are unchanged.
    """
    query = """
        SELECT
            sequence_num,
            match_elapsed_ms,
            timestamp_ms,
            team_number,
            battery_voltage,
            is_brownout
        FROM robot_hardware_state
        WHERE match_id = $1
        {team_filter}
        ORDER BY team_number, sequence_num
    """.format(team_filter="AND team_number = $2" if team_number is not None else "")

    params: tuple = (match_id,) if team_number is None else (match_id, team_number)

    conn = await asyncpg.connect(dsn=database_url)
    try:
        rows = await conn.fetch(query, *params)
    finally:
        await conn.close()

    if not rows:
        raise SystemExit(
            f"No robot_hardware_state rows found for match_id={match_id}"
            + (f", team_number={team_number}" if team_number is not None else "")
        )

    df = pd.DataFrame([dict(row) for row in rows])

    if df["team_number"].nunique() > 1:
        raise SystemExit(
            "Multiple teams present in result set; pass --team-number to disambiguate "
            f"(found: {sorted(df['team_number'].unique().tolist())})"
        )

    return df.reset_index(drop=True)


# ---------------------------------------------------------------------------
# Vectorized trailing rolling linear regression
# ---------------------------------------------------------------------------

def rolling_slope_and_r2(voltage: np.ndarray, time_s: np.ndarray, window: int) -> tuple[np.ndarray, np.ndarray]:
    """
    For every index i, fit a line to the trailing `window` samples ending at
    i (i.e. only past/current data -- causal, matching what a real-time
    model would actually have available). Returns (slope, r2) arrays the
    same length as the input, with NaN for the first `window - 1` indices
    where no full trailing window exists yet.

    Fully vectorized: builds all windows at once via sliding_window_view and
    computes closed-form least-squares slope/R^2 across all windows in a
    handful of array ops. No Python-level loop over N.
    """
    n = len(voltage)
    if n < window:
        return np.full(n, np.nan), np.full(n, np.nan)

    v_win = sliding_window_view(voltage, window)   # shape (n - window + 1, window)
    t_win = sliding_window_view(time_s, window)

    x_mean = t_win.mean(axis=1, keepdims=True)
    y_mean = v_win.mean(axis=1, keepdims=True)
    x_dev = t_win - x_mean
    y_dev = v_win - y_mean

    ss_xy = (x_dev * y_dev).sum(axis=1)
    ss_xx = (x_dev ** 2).sum(axis=1)
    ss_yy = (y_dev ** 2).sum(axis=1)

    slope = np.divide(ss_xy, ss_xx, out=np.zeros_like(ss_xy), where=ss_xx != 0)
    denom = ss_xx * ss_yy
    r2 = np.divide(ss_xy ** 2, denom, out=np.zeros_like(ss_xy), where=denom != 0)

    pad = window - 1
    slope_full = np.concatenate([np.full(pad, np.nan), slope])
    r2_full = np.concatenate([np.full(pad, np.nan), r2])
    return slope_full, r2_full


# ---------------------------------------------------------------------------
# Warning / event detection
# ---------------------------------------------------------------------------

def annotate(
    df: pd.DataFrame,
    window: int,
    horizon_ms: int,
    r2_floor: float,
    voltage_threshold: float,
) -> pd.DataFrame:
    df = df.copy()
    df["t_s"] = df["match_elapsed_ms"] / 1000.0

    slope, r2 = rolling_slope_and_r2(df["battery_voltage"].to_numpy(), df["t_s"].to_numpy(), window)
    df["dv_dt"] = slope       # volts / second, trailing fit
    df["r2"] = r2

    horizon_s = horizon_ms / 1000.0

    # Extrapolated time-to-threshold at current rate. Only defined (and only
    # meaningful) while voltage is falling (dv_dt < 0) and still above the
    # threshold.
    declining = df["dv_dt"] < 0
    above_threshold = df["battery_voltage"] > voltage_threshold
    time_to_threshold = pd.Series(np.inf, index=df.index)
    valid = declining & above_threshold & df["dv_dt"].notna()
    time_to_threshold.loc[valid] = (
        (df.loc[valid, "battery_voltage"] - voltage_threshold) / -df.loc[valid, "dv_dt"]
    )
    df["time_to_threshold_s"] = time_to_threshold

    df["warning"] = (
        valid
        & (df["time_to_threshold_s"] <= horizon_s)
        & (df["r2"] >= r2_floor)
    )

    proximity = np.clip(1.0 - (df["time_to_threshold_s"] / horizon_s), 0.0, 1.0)
    df["confidence"] = np.where(df["warning"], df["r2"].fillna(0.0) * proximity, 0.0)

    df["actual_brownout"] = df["battery_voltage"] < voltage_threshold
    return df


@dataclass
class BrownoutEvent:
    onset_idx: int
    onset_elapsed_ms: int
    onset_voltage: float
    first_warning_idx: int | None
    lead_time_ms: float | None


def find_events(df: pd.DataFrame) -> list[BrownoutEvent]:
    is_bo = df["actual_brownout"].to_numpy()
    onsets = np.where(is_bo & ~np.concatenate([[False], is_bo[:-1]]))[0]

    events: list[BrownoutEvent] = []
    prev_onset = -1
    for onset_idx in onsets:
        # Search window for a preceding warning run: from just after the
        # previous event's onset (so events don't share credit) up to this
        # onset.
        search_start = prev_onset + 1
        segment = df.iloc[search_start:onset_idx]
        warned = segment.index[segment["warning"]]

        first_warning_idx = int(warned[0]) if len(warned) else None
        lead_time_ms = None
        if first_warning_idx is not None:
            lead_time_ms = df.loc[onset_idx, "match_elapsed_ms"] - df.loc[first_warning_idx, "match_elapsed_ms"]

        events.append(
            BrownoutEvent(
                onset_idx=int(onset_idx),
                onset_elapsed_ms=int(df.loc[onset_idx, "match_elapsed_ms"]),
                onset_voltage=float(df.loc[onset_idx, "battery_voltage"]),
                first_warning_idx=first_warning_idx,
                lead_time_ms=lead_time_ms,
            )
        )
        prev_onset = onset_idx

    return events


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def print_event_table(df: pd.DataFrame, event: BrownoutEvent, event_num: int) -> None:
    print(f"\n--- Brownout event {event_num} ---")
    print(f"Onset: elapsed={event.onset_elapsed_ms}ms  voltage={event.onset_voltage:.3f}V")

    if event.first_warning_idx is None:
        print("No qualifying warning preceded this event (model would not have flagged it).")
        return

    print(f"Lead time: {event.lead_time_ms:.0f}ms (first warning at "
          f"elapsed={int(df.loc[event.first_warning_idx, 'match_elapsed_ms'])}ms)")

    window = df.loc[event.first_warning_idx:event.onset_idx]
    header = f"{'elapsed_ms':>10}  {'voltage_V':>9}  {'dV/dt (V/s)':>12}  {'R^2':>5}  {'t_to_thr_s':>10}  {'conf':>5}  flag"
    print(header)
    print("-" * len(header))
    for _, row in window.iterrows():
        flag = "WARNING" if row["warning"] else ("BROWNOUT" if row["actual_brownout"] else "")
        ttt = f"{row['time_to_threshold_s']:.3f}" if np.isfinite(row["time_to_threshold_s"]) else "  inf"
        print(
            f"{int(row['match_elapsed_ms']):>10}  {row['battery_voltage']:>9.3f}  "
            f"{row['dv_dt']:>12.3f}  {row['r2']:>5.2f}  {ttt:>10}  {row['confidence']:>5.2f}  {flag}"
        )


def print_summary(df: pd.DataFrame, events: list[BrownoutEvent], team_number: int, match_id: int) -> None:
    total_ticks = len(df)
    total_warnings = int(df["warning"].sum())
    lead_times = [e.lead_time_ms for e in events if e.lead_time_ms is not None]

    print("\n" + "=" * 60)
    print(f"BROWNOUT PREDICTION SUMMARY  match_id={match_id}  team={team_number}")
    print("=" * 60)
    print(f"Total ticks analyzed:       {total_ticks}")
    print(f"Total ticks flagged WARNING:{total_warnings}")
    print(f"Brownout events detected:   {len(events)}")
    print(f"Events with a preceding warning: {len(lead_times)}/{len(events)}")
    if lead_times:
        arr = np.array(lead_times, dtype=float)
        print(f"Lead time (ms): min={arr.min():.0f}  mean={arr.mean():.0f}  max={arr.max():.0f}")
    if len(events) == 0:
        print("No brownout events in this match/team.")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _default_database_url() -> str:
    """
    Best-effort default so this script works out of the box in the same
    environment as the service, without hard-importing app.core.config
    (keeping this script runnable standalone, e.g. from a laptop with only
    `asyncpg`/`pandas`/`numpy` installed and a DATABASE_URL env var, no
    full app package on the path).
    """
    import os
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://localhost:5432/frc_telemetry",
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Analyze historical telemetry for leading indicators of brownouts.")
    p.add_argument(
        "--database-url",
        default=_default_database_url(),
        help="PostgreSQL DSN, e.g. postgresql://user:pass@host:5432/dbname "
             "(defaults to $DATABASE_URL, matching app.core.config.settings.database_url)",
    )
    p.add_argument("--match-id", type=int, required=True, help="matches.match_id to analyze")
    p.add_argument("--team-number", type=int, default=None, help="Restrict to one team (required if match has multiple)")
    p.add_argument("--window", type=int, default=ROLLING_WINDOW_DEFAULT, help="Trailing regression window, in ticks")
    p.add_argument("--horizon-ms", type=int, default=WARNING_HORIZON_MS_DEFAULT, help="Warning horizon in ms")
    p.add_argument("--r2-threshold", type=float, default=R2_CONFIDENCE_FLOOR_DEFAULT, help="Minimum trailing-fit R^2 to trust a slope")
    p.add_argument("--voltage-threshold", type=float, default=BROWNOUT_VOLTAGE_THRESHOLD_DEFAULT, help="Brownout voltage threshold")
    return p.parse_args(argv)


async def main_async(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    df = await load_frames(args.database_url, args.match_id, args.team_number)
    team_number = int(df["team_number"].iloc[0])

    df = annotate(
        df,
        window=args.window,
        horizon_ms=args.horizon_ms,
        r2_floor=args.r2_threshold,
        voltage_threshold=args.voltage_threshold,
    )

    events = find_events(df)

    for i, event in enumerate(events, start=1):
        print_event_table(df, event, i)

    print_summary(df, events, team_number, args.match_id)
    return 0


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(main_async(argv))


if __name__ == "__main__":
    sys.exit(main())