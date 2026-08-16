# scripts/stress_test.py
"""
scripts/stress_test.py

Multi-robot concurrent stress-test harness for the FRC Telemetry
Streamer -- Step 3, task 1.

Spins up N (default 6) concurrent `RobotSimulator` instances from
`scripts/simulate_robot.py`, each on its own WebSocket connection to
`/ws/telemetry`, streaming a full simulated match (auton + teleop) at
50Hz apiece -- 6 robots x 50Hz = 300Hz combined ingest rate, matching a
real FRC match's full 6-robot field (3 red + 3 blue).

Why a separate script rather than a `--num-robots` flag bolted onto
simulate_robot.py
-------------------------------------------------------------------------
simulate_robot.py's CLI, physics model, and bootstrap step are all
single-robot concepts (one `--team-number`, one `--alliance`, one
`bootstrap_match_record()` call). Multi-robot orchestration is a
different concern layered on top -- N concurrent connections, a shared
match row all N robots reference, aggregate cross-robot throughput
accounting, and a combined progress/summary view -- so it gets its own
entrypoint that *imports and reuses* `RobotSimulator`,
`SimulationStats`, and `_receive_loop` from simulate_robot.py rather
than duplicating or forking them.

IMPORTANT -- bootstrap has been ported from SQLite to Postgres
-------------------------------------------------------------------------
simulate_robot.py's `bootstrap_match_record()` talks to a local SQLite
file (`--db-path telemetry.db`) via stdlib `sqlite3`. That matches an
earlier version of this backend; `app/db/session.py` now runs on
PostgreSQL via `asyncpg` (see that module's docstring). Against the
current backend, simulate_robot.py's bootstrap step is a no-op at best
(writes to a SQLite file the server never reads) and every frame's FK
check on `match_id` would fail server-side, silently discarding all of
this run's telemetry via the resilient-writer's per-row fallback.

This script's `bootstrap_match_record_async()` below is the corrected,
async/asyncpg equivalent -- same logic (idempotent upsert of one `matches`
row + a 6-slot roster), run once before any robot connects. If you're
also still using simulate_robot.py standalone for single-robot runs,
port its bootstrap the same way or point it at this script's bootstrap
via `--bootstrap-only`.

Usage
-----
    # 1. Start the backend first (in another terminal), from the repo root:
    uvicorn app.main:app

    # 2. Then run a full 6-robot match:
    pip install websockets asyncpg
    python scripts/stress_test.py --match-id 2026001 --database-url postgresql://...

    # Custom roster / lower-load smoke test:
    python scripts/stress_test.py --teams 1868,254,118,4414,2056,6328 --hz 20

Run `python scripts/stress_test.py --help` for all options.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import statistics
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

try:
    import websockets
except ImportError:
    print("ERROR: the 'websockets' package is required.\n    pip install websockets", file=sys.stderr)
    sys.exit(1)

try:
    import asyncpg
except ImportError:
    print("ERROR: the 'asyncpg' package is required.\n    pip install asyncpg", file=sys.stderr)
    sys.exit(1)

# Make `app.*` and `scripts.*` importable regardless of cwd.
_REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_REPO_ROOT))

from scripts.simulate_robot import RobotSimulator, SimulationStats  # noqa: E402

try:
    from pydantic import ValidationError

    from app.models.telemetry import TelemetryFrame

    _LOCAL_VALIDATION_AVAILABLE = True
except ImportError:
    _LOCAL_VALIDATION_AVAILABLE = False

try:
    from app.core.config import settings as _app_settings
except ImportError:
    _app_settings = None


DEFAULT_TEAMS = [1868, 254, 118, 4414, 2056, 6328]  # 3 arbitrary "red" + 3 "blue"


# =============================================================================
# CLI
# =============================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stress-test the FRC Telemetry Streamer with N concurrent simulated robots.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    conn = parser.add_argument_group("Connection")
    conn.add_argument("--host", default="localhost")
    conn.add_argument("--port", type=int, default=8000)
    conn.add_argument("--path", default="/ws/telemetry")
    conn.add_argument(
        "--database-url", default=None,
        help="Postgres DSN for the bootstrap step (postgresql://user:pass@host/db). "
             "Defaults to app.core.config.settings.database_url if importable.",
    )

    match = parser.add_argument_group("Match")
    match.add_argument("--match-id", type=int, default=2026001)
    match.add_argument("--event-key", default="2026simu")
    match.add_argument("--match-type", choices=["practice", "qualification", "playoff"], default="qualification")
    match.add_argument("--match-number", type=int, default=1)
    match.add_argument(
        "--teams", default=None,
        help=f"Comma-separated list of 1-6 team numbers, first half red, second half blue. "
             f"Default: {','.join(str(t) for t in DEFAULT_TEAMS)}",
    )
    match.add_argument(
        "--num-robots", type=int, default=6, choices=range(1, 7),
        help="Robots to simulate when --teams isn't given (slices DEFAULT_TEAMS).",
    )

    timing = parser.add_argument_group("Timing")
    timing.add_argument("--hz", type=float, default=50.0, help="Per-robot target telemetry rate.")
    timing.add_argument("--auton-duration-s", type=float, default=15.0)
    timing.add_argument("--teleop-duration-s", type=float, default=135.0)
    timing.add_argument(
        "--stagger-ms", type=float, default=150.0,
        help="Delay between each robot's connection start, to avoid a simultaneous "
             "6-way connect burst that isn't representative of real field startup "
             "(driver stations don't all enable in the same tick).",
    )

    behavior = parser.add_argument_group("Behavior")
    behavior.add_argument("--seed", type=int, default=None, help="Base RNG seed; each robot gets seed+i.")
    behavior.add_argument("--max-in-flight", type=int, default=100)
    behavior.add_argument("--no-local-validation", dest="validate_locally", action="store_false")
    behavior.add_argument("--quiet", action="store_true", help="Suppress the live aggregate progress line.")
    behavior.add_argument(
        "--bootstrap-only", action="store_true",
        help="Just upsert the matches row and exit, without streaming any telemetry.",
    )
    behavior.add_argument(
        "--report-json", default=None,
        help="If set, write the final aggregate + per-robot report as JSON to this path.",
    )

    args = parser.parse_args()
    args.total_duration_s = args.auton_duration_s + args.teleop_duration_s

    if args.teams:
        args.team_list = [int(t.strip()) for t in args.teams.split(",") if t.strip()]
        if not (1 <= len(args.team_list) <= 6):
            parser.error("--teams must list between 1 and 6 team numbers.")
    else:
        args.team_list = DEFAULT_TEAMS[: args.num_robots]

    if args.validate_locally and not _LOCAL_VALIDATION_AVAILABLE:
        print(
            "[warn] Could not import app.models.telemetry -- continuing without "
            "client-side validation. The server will still validate every frame.",
            file=sys.stderr,
        )
        args.validate_locally = False

    if args.database_url is None:
        args.database_url = getattr(_app_settings, "database_url", None)
    if args.database_url is None:
        parser.error(
            "No Postgres DSN available: pass --database-url explicitly, or run this "
            "from the repo root so app.core.config.settings is importable."
        )

    return args


# =============================================================================
# Bootstrap (async, asyncpg) -- see module docstring for why this replaces
# simulate_robot.py's sqlite3-based bootstrap_match_record().
# =============================================================================

async def bootstrap_match_record_async(args: argparse.Namespace) -> None:
    """
    Idempotent upsert of one `matches` row covering every robot in
    `args.team_list`, split red/blue in list order (first half red,
    second half blue -- or all-red if fewer than 2 robots). Placeholder
    team numbers pad any of the 6 roster slots this run doesn't use, to
    satisfy `matches`' NOT NULL columns without inventing a 6th robot's
    worth of telemetry that never actually connects.

    Every one of this run's `TelemetryFrame`s references `match_id` via a
    FK on `robot_hardware_state.match_id REFERENCES matches(match_id)`;
    without this row existing first, the batch writer's
    `execute_many_resilient()` fallback would catch and drop every single
    frame's insert individually rather than crash -- so a missing/failed
    bootstrap manifests as "the stress test appears to run fine, but
    `frames_dropped_total` in /api/metrics is ~100% of frames sent",
    not as an obvious error at connect time.
    """
    conn = await asyncpg.connect(dsn=args.database_url)
    try:
        half = max(1, len(args.team_list) // 2) if len(args.team_list) > 1 else len(args.team_list)
        red_teams = args.team_list[:half] if len(args.team_list) > 1 else args.team_list
        blue_teams = args.team_list[half:] if len(args.team_list) > 1 else []

        def pad(teams: list[int], base: int) -> list[int]:
            out = list(teams)
            while len(out) < 3:
                out.append(base + len(out) * 1000 + 9000)
            return out[:3]

        red = pad(red_teams, base=args.match_id)
        blue = pad(blue_teams, base=args.match_id)

        now_iso = datetime.now(timezone.utc)

        existing = await conn.fetchrow("SELECT match_id FROM matches WHERE match_id = $1", args.match_id)
        if existing is not None:
            await conn.execute(
                "UPDATE matches SET status = 'in_progress', actual_start_utc = $1 WHERE match_id = $2",
                now_iso, args.match_id,
            )
            print(f"[bootstrap] match_id={args.match_id} already existed -- marked in_progress.")
        else:
            await conn.execute(
                """
                INSERT INTO matches (
                    match_id, event_key, match_type, match_number, set_number,
                    red_1_team, red_2_team, red_3_team,
                    blue_1_team, blue_2_team, blue_3_team,
                    status, actual_start_utc
                ) VALUES ($1, $2, $3, $4, 1, $5, $6, $7, $8, $9, $10, 'in_progress', $11)
                """,
                args.match_id, args.event_key, args.match_type, args.match_number,
                red[0], red[1], red[2], blue[0], blue[1], blue[2],
                now_iso,
            )
            print(
                f"[bootstrap] Inserted match_id={args.match_id} ({args.event_key} "
                f"{args.match_type} #{args.match_number}) -- red={red} blue={blue}"
            )
    finally:
        await conn.close()


# =============================================================================
# Per-robot streaming (thin wrapper around simulate_robot.py's building
# blocks, adding an ack-latency histogram and aggregate-stats bookkeeping)
# =============================================================================

@dataclass
class RobotRunResult:
    team_number: int
    alliance: str
    stats: SimulationStats
    ack_latency_ms: list = field(default_factory=list)  # sampled, not exhaustive -- see _receive_loop_timed

    def summary(self) -> dict:
        wall_s = (self.stats.ended_at - self.stats.started_at) if (self.stats.started_at and self.stats.ended_at) else 0.0
        d = {
            "team_number": self.team_number,
            "alliance": self.alliance,
            "frames_sent": self.stats.frames_sent,
            "acks_received": self.stats.acks_received,
            "errors_received": self.stats.errors_received,
            "effective_hz": round(self.stats.frames_sent / wall_s, 2) if wall_s > 0 else 0.0,
            "wall_s": round(wall_s, 2),
        }
        if self.ack_latency_ms:
            ordered = sorted(self.ack_latency_ms)
            n = len(ordered)
            d["ack_latency_ms"] = {
                "mean": round(statistics.fmean(ordered), 2),
                "p50": round(ordered[int(0.50 * n)], 2),
                "p95": round(ordered[min(n - 1, int(0.95 * n))], 2),
                "p99": round(ordered[min(n - 1, int(0.99 * n))], 2),
                "max": round(ordered[-1], 2),
            }
        return d


async def _timed_send_receive(
    ws, args: argparse.Namespace, stats: SimulationStats, ack_latency_ms: list
) -> None:
    """
    Combines simulate_robot.py's send/receive loop logic into one
    coroutine per robot so send timestamps and their matching acks can be
    paired for a latency sample, while keeping full reuse of
    `RobotSimulator` for the physics/frame generation itself.

    Pairing strategy: acks are sent by the server synchronously, once per
    accepted frame, in the same order frames were received on that
    connection (see app/api/telemetry.py's ingest loop -- one recv, one
    ack, before the next recv). A single WebSocket is a strictly ordered
    byte stream in both directions, so a FIFO queue of send timestamps
    correctly pairs with acks arriving in that same order, with no need
    to correlate by sequence number.
    """
    sim = RobotSimulator(args)
    total_ticks = int(round(args.total_duration_s * args.hz))
    tick_interval = 1.0 / args.hz
    start = time.monotonic()
    send_times: "deque[float]" = deque()

    async def receiver() -> None:
        async for raw in ws:
            recv_t = time.monotonic()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                stats.unknown_messages += 1
                continue
            msg_type = msg.get("type")
            if msg_type == "ack":
                stats.acks_received += 1
                if send_times:
                    sent_t = send_times.popleft()
                    ack_latency_ms.append((recv_t - sent_t) * 1000.0)
            elif msg_type == "error":
                stats.errors_received += 1
                if send_times:
                    send_times.popleft()  # keep the queue aligned even on a rejected frame
            else:
                stats.unknown_messages += 1

    recv_task = asyncio.create_task(receiver(), name=f"recv-{args.team_number}")

    try:
        for tick in range(total_ticks):
            target_time = start + tick * tick_interval
            now = time.monotonic()
            if target_time > now:
                await asyncio.sleep(target_time - now)

            while stats.in_flight >= args.max_in_flight:
                await asyncio.sleep(0.005)

            frame = sim.next_frame(tick)

            if args.validate_locally:
                try:
                    validated = TelemetryFrame.model_validate_json(json.dumps(frame))
                    payload = validated.model_dump(mode="json")
                except ValidationError as exc:
                    stats.local_validation_failures += 1
                    continue
            else:
                payload = frame

            send_times.append(time.monotonic())
            await ws.send(json.dumps(payload))
            stats.frames_sent += 1

        drain_deadline = time.monotonic() + 2.0
        while stats.in_flight > 0 and time.monotonic() < drain_deadline:
            await asyncio.sleep(0.05)
    finally:
        recv_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await recv_task


async def run_one_robot(
    args: argparse.Namespace, team_number: int, alliance: str, delay_s: float, seed: Optional[int]
) -> RobotRunResult:
    robot_args = argparse.Namespace(**vars(args))
    robot_args.team_number = team_number
    robot_args.alliance = alliance
    robot_args.seed = seed

    stats = SimulationStats()
    ack_latency_ms: list = []

    if delay_s > 0:
        await asyncio.sleep(delay_s)

    uri = f"ws://{args.host}:{args.port}{args.path}"
    stats.started_at = time.monotonic()
    try:
        async with websockets.connect(uri, ping_interval=20, ping_timeout=20) as ws:
            await _timed_send_receive(ws, robot_args, stats, ack_latency_ms)
    except OSError as exc:
        print(f"[team {team_number}] connection failed: {exc}", file=sys.stderr)
    except websockets.exceptions.ConnectionClosedError as exc:
        print(f"[team {team_number}] connection closed unexpectedly: {exc}", file=sys.stderr)
    finally:
        stats.ended_at = time.monotonic()

    return RobotRunResult(team_number=team_number, alliance=alliance, stats=stats, ack_latency_ms=ack_latency_ms)


# =============================================================================
# Aggregate progress reporting
# =============================================================================

async def _progress_reporter(results_in_progress: list, total_ticks_per_robot: int, quiet: bool) -> None:
    """Prints a combined "all N robots" line once a second until cancelled."""
    if quiet:
        return
    while True:
        await asyncio.sleep(1.0)
        total_sent = sum(r.stats.frames_sent for r in results_in_progress)
        total_acks = sum(r.stats.acks_received for r in results_in_progress)
        total_errs = sum(r.stats.errors_received for r in results_in_progress)
        print(
            f"\r[aggregate] sent={total_sent:6d} acks={total_acks:6d} errs={total_errs:4d} "
            f"robots={len(results_in_progress)}   ",
            end="", flush=True,
        )


# =============================================================================
# Entry point
# =============================================================================

async def run_stress_test(args: argparse.Namespace) -> list[RobotRunResult]:
    alliances = (["red"] * ((len(args.team_list) + 1) // 2)) + (["blue"] * (len(args.team_list) // 2))

    results: list[RobotRunResult] = []
    tasks = []
    reporter = asyncio.create_task(
        _progress_reporter(results, int(round(args.total_duration_s * args.hz)), args.quiet)
    )

    for i, (team, alliance) in enumerate(zip(args.team_list, alliances)):
        seed = None if args.seed is None else args.seed + i
        # A placeholder result mutated in place by run_one_robot's `stats`
        # object (SimulationStats fields are updated live during the run,
        # not just at the end) is what lets `_progress_reporter` above
        # read live aggregate totals without a second communication
        # channel between each robot task and the reporter task.
        placeholder = RobotRunResult(team_number=team, alliance=alliance, stats=SimulationStats())
        placeholder.stats.started_at = time.monotonic()
        results.append(placeholder)

        async def _runner(idx=i, team=team, alliance=alliance, seed=seed) -> None:
            result = await run_one_robot(args, team, alliance, delay_s=idx * (args.stagger_ms / 1000.0), seed=seed)
            results[idx] = result

        tasks.append(asyncio.create_task(_runner(), name=f"robot-{team}"))

    await asyncio.gather(*tasks)
    reporter.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await reporter

    if not args.quiet:
        print()
    return results


def print_final_report(results: list[RobotRunResult], args: argparse.Namespace) -> dict:
    per_robot = [r.summary() for r in results]
    total_sent = sum(r.stats.frames_sent for r in results)
    total_acks = sum(r.stats.acks_received for r in results)
    total_errs = sum(r.stats.errors_received for r in results)
    wall_starts = [r.stats.started_at for r in results if r.stats.started_at]
    wall_ends = [r.stats.ended_at for r in results if r.stats.ended_at]
    wall_s = (max(wall_ends) - min(wall_starts)) if (wall_starts and wall_ends) else 0.0
    aggregate_hz = total_sent / wall_s if wall_s > 0 else 0.0

    print("\n" + "=" * 72)
    print("STRESS TEST SUMMARY")
    print("=" * 72)
    print(f"  Robots:                 {len(results)}  (target combined rate: {len(results) * args.hz:.0f} Hz)")
    print(f"  Total frames sent:      {total_sent}")
    print(f"  Total acks received:    {total_acks}")
    print(f"  Total errors received:  {total_errs}")
    print(f"  Wall-clock duration:    {wall_s:.2f}s")
    print(f"  Aggregate effective Hz: {aggregate_hz:.1f}")
    print("-" * 72)
    for r in per_robot:
        lat = r.get("ack_latency_ms", {})
        lat_str = f"ack_p50/p99={lat.get('p50', 0):.1f}/{lat.get('p99', 0):.1f}ms" if lat else "ack_latency=n/a"
        print(
            f"  team {r['team_number']:5d} ({r['alliance']:4s})  "
            f"sent={r['frames_sent']:6d} errs={r['errors_received']:3d} "
            f"hz={r['effective_hz']:6.1f}  {lat_str}"
        )
    print("=" * 72)

    report = {
        "config": {
            "teams": args.team_list, "hz_per_robot": args.hz,
            "total_duration_s": args.total_duration_s, "match_id": args.match_id,
        },
        "aggregate": {
            "total_frames_sent": total_sent, "total_acks_received": total_acks,
            "total_errors_received": total_errs, "wall_s": round(wall_s, 2),
            "aggregate_effective_hz": round(aggregate_hz, 2),
        },
        "per_robot": per_robot,
    }
    return report


def main() -> None:
    args = parse_args()

    print("FRC Telemetry Streamer -- Multi-Robot Stress Test")
    print(f"  match_id={args.match_id}  teams={args.team_list}")
    print(f"  per-robot hz={args.hz:.0f}  duration={args.total_duration_s:.0f}s  "
          f"target combined={len(args.team_list) * args.hz:.0f}Hz  stagger={args.stagger_ms:.0f}ms")

    asyncio.run(bootstrap_match_record_async(args))
    if args.bootstrap_only:
        return

    results = asyncio.run(run_stress_test(args))
    report = print_final_report(results, args)

    if args.report_json:
        Path(args.report_json).write_text(json.dumps(report, indent=2))
        print(f"\nWrote report to {args.report_json}")


if __name__ == "__main__":
    main()