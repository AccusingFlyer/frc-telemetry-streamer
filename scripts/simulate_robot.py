# scripts/simulate_robot.py
"""
scripts/simulate_robot.py

Standalone FRC robot simulator: acts like a physical robot's roboRIO during
a 150-second competitive match (15s autonomous + 135s teleop), streaming
50Hz telemetry over WebSocket into the FRC Telemetry Streamer backend.

Usage
-----
    # 1. Start the backend first (in another terminal), from the repo root:
    uvicorn app.main:app

    # 2. Then run this script (also from the repo root, so --db-path's
    #    default of "telemetry.db" matches the server's working directory):
    pip install websockets
    python scripts/simulate_robot.py --team-number 1868 --alliance red --match-id 2026001

Run `python scripts/simulate_robot.py --help` for all options.

Note on the brownout threshold
-------------------------------
`app/models/telemetry.py` defines `BROWNOUT_VOLTAGE_THRESHOLD = 6.8` (what
`PowerState.is_brownout` actually checks -- matching the real roboRIO 2.0
spec), not the more casual "~10.5V is getting low" figure sometimes quoted
informally. The simulated brownout windows below dip voltage well under
6.8V specifically so they reliably flip `is_brownout` server-side and
exercise the backend's `idx_hw_brownouts` partial index -- a shallower dip
would validate fine but never actually register as a brownout.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import random
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

try:
    import websockets
except ImportError:
    print(
        "ERROR: the 'websockets' package is required.\n"
        "    pip install websockets",
        file=sys.stderr,
    )
    sys.exit(1)

# Make `app.*` importable when this script is run as `python scripts/simulate_robot.py`
# from anywhere -- argv[0]'s directory (scripts/) is on sys.path by default, not
# the repo root, so `import app` would otherwise fail regardless of cwd.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:
    from pydantic import ValidationError

    from app.models.enums import MotorController
    from app.models.telemetry import TelemetryFrame

    _LOCAL_VALIDATION_AVAILABLE = True
except ImportError:
    _LOCAL_VALIDATION_AVAILABLE = False


# =============================================================================
# Physics/telemetry tuning constants
# =============================================================================

MAX_FREE_SPEED_RPM = 5800.0        # Kraken X60-ish free speed at 12V
MOTOR_TIME_CONSTANT_S = 0.35       # spin-up/down lag (first-order approximation)
PEAK_ACCEL_CURRENT_A = 45.0        # current spike while chasing a big rpm error
HOLD_CURRENT_BASE_A = 10.0         # steady-state holding current at full output
MAX_MOTOR_CURRENT_A = 120.0        # matches MotorState.current_amps ceiling
AMBIENT_TEMP_C = 24.0
HEAT_GAIN_PER_TICK_C = 0.012
COOLING_RATE_PER_TICK = 0.004

MAX_TURN_RATE_DPS = 180.0
BUMP_EVENT_PROBABILITY_PER_TICK = 0.0008  # small chance per tick of a field-bump jolt

BATTERY_OCV_START = 12.9           # open-circuit voltage at match start
BATTERY_OCV_END = 12.1             # open-circuit voltage by match end (slow depletion)
BATTERY_INTERNAL_RESISTANCE_OHM = 0.014
AUX_CURRENT_DRAW_A = 6.0           # roboRIO/radio/coprocessor baseline draw
MAX_TOTAL_CURRENT_A = 240.0        # matches PowerState.total_current_amps ceiling (PDH breaker)
FORCED_BROWNOUT_SAG_V = 5.5        # extra deliberate sag applied during brownout windows --
                                    # tuned (see scripts/simulate_robot.py test notes) so the
                                    # dip reliably clears the real 6.8V is_brownout threshold
                                    # across the natural current variance between random seeds

MAX_ERROR_SAMPLES = 5


# =============================================================================
# CLI
# =============================================================================

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Simulate a physical FRC robot streaming 50Hz telemetry into the backend.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    conn = parser.add_argument_group("Connection")
    conn.add_argument("--host", default="localhost", help="Backend host.")
    conn.add_argument("--port", type=int, default=8000, help="Backend port.")
    conn.add_argument("--path", default="/ws/telemetry", help="WebSocket ingestion path.")
    conn.add_argument(
        "--db-path", default="telemetry.db",
        help="Path to the SQLite file the backend is using (for the match bootstrap step). "
             "Run this script from the same directory the server was started from, or pass this explicitly.",
    )

    match = parser.add_argument_group("Match")
    match.add_argument("--match-id", type=int, default=2026001, help="matches.match_id (also used as the FK target).")
    match.add_argument("--event-key", default="2026simu", help="e.g. '2026mnmi' (TBA-style event code).")
    match.add_argument("--match-type", choices=["practice", "qualification", "playoff"], default="qualification")
    match.add_argument("--match-number", type=int, default=1)
    match.add_argument("--team-number", type=int, default=1868, help="This robot's team number (1-9999).")
    match.add_argument("--alliance", choices=["red", "blue"], default="red")

    timing = parser.add_argument_group("Timing")
    timing.add_argument("--hz", type=float, default=50.0, help="Target telemetry rate.")
    timing.add_argument("--auton-duration-s", type=float, default=15.0)
    timing.add_argument("--teleop-duration-s", type=float, default=135.0)

    behavior = parser.add_argument_group("Behavior")
    behavior.add_argument("--seed", type=int, default=None, help="RNG seed, for a reproducible run.")
    behavior.add_argument(
        "--max-in-flight", type=int, default=100,
        help="Backpressure ceiling: pause sending once this many frames are unacknowledged.",
    )
    behavior.add_argument(
        "--no-local-validation", dest="validate_locally", action="store_false",
        help="Skip client-side Pydantic validation before sending (raw throughput; server still validates).",
    )
    behavior.add_argument("--quiet", action="store_true", help="Suppress the live progress line.")

    args = parser.parse_args()
    args.total_duration_s = args.auton_duration_s + args.teleop_duration_s

    if args.validate_locally and not _LOCAL_VALIDATION_AVAILABLE:
        print(
            "[warn] Could not import app.models.telemetry (pydantic/app package not on the path) "
            "-- continuing without client-side validation. The server will still validate every frame.",
            file=sys.stderr,
        )
        args.validate_locally = False

    return args


# =============================================================================
# Database bootstrap (plain, synchronous stdlib sqlite3 -- runs once, before
# the event loop exists, so there is no reason to reach for aiosqlite here)
# =============================================================================

def bootstrap_match_record(args: argparse.Namespace) -> None:
    """
    Ensures `matches` has a row for `args.match_id` before we start streaming.

    `robot_hardware_state.match_id` is declared `REFERENCES matches(match_id)`
    and the backend runs with `PRAGMA foreign_keys = ON`. Without a matching
    row here, every single frame we send would fail that FK check -- the
    batch writer's resilient fallback would catch and log each one
    individually rather than crash, but we'd silently persist nothing.
    """
    db_path = Path(args.db_path)
    if not db_path.exists():
        print(
            f"[bootstrap] WARNING: '{db_path}' does not exist yet. Start the FastAPI server "
            "first (its startup lifespan creates the schema via schema.sql), then re-run this script.",
            file=sys.stderr,
        )

    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        row = conn.execute(
            "SELECT match_id FROM matches WHERE match_id = ?", (args.match_id,)
        ).fetchone()

        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

        if row is not None:
            conn.execute(
                "UPDATE matches SET status = 'in_progress', actual_start_utc = ? WHERE match_id = ?",
                (now_iso, args.match_id),
            )
            print(f"[bootstrap] match_id={args.match_id} already existed -- marked in_progress.")
        else:
            # Placeholder alliance rosters: our robot occupies the correct slot for
            # its alliance, the other five slots are filled with plausible dummy
            # team numbers purely to satisfy matches' NOT NULL columns.
            red = [args.team_number + 1000, args.team_number + 2000, args.team_number + 3000]
            blue = [args.team_number + 4000, args.team_number + 5000, args.team_number + 6000]
            if args.alliance == "red":
                red[0] = args.team_number
            else:
                blue[0] = args.team_number

            conn.execute(
                """
                INSERT INTO matches (
                    match_id, event_key, match_type, match_number, set_number,
                    red_1_team, red_2_team, red_3_team,
                    blue_1_team, blue_2_team, blue_3_team,
                    status, actual_start_utc
                ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, 'in_progress', ?)
                """,
                (
                    args.match_id, args.event_key, args.match_type, args.match_number,
                    red[0], red[1], red[2], blue[0], blue[1], blue[2],
                    now_iso,
                ),
            )
            print(
                f"[bootstrap] Inserted match_id={args.match_id} "
                f"({args.event_key} {args.match_type} #{args.match_number}), "
                f"team {args.team_number} on {args.alliance}."
            )
        conn.commit()
    finally:
        conn.close()


# =============================================================================
# Robot physics simulation
# =============================================================================

_TELEOP_MANEUVERS = [
    # (left_pct, right_pct, weight)
    (0.60, 0.60, 30),   # forward
    (0.40, 0.75, 10),   # forward arc left
    (0.75, 0.40, 10),   # forward arc right
    (-0.45, 0.45, 10),  # turn left in place
    (0.45, -0.45, 10),  # turn right in place
    (-0.50, -0.50, 10), # backward
    (1.00, 1.00, 8),    # sprint
    (0.00, 0.00, 12),   # stop / defense
]

# Scripted (deterministic) autonomous routine: (start_s, end_s, left_pct, right_pct).
_AUTON_SCRIPT = [
    (0.0, 3.0, 0.55, 0.55),    # taxi forward off the line
    (3.0, 4.5, 0.40, -0.40),   # turn to face a scoring element
    (4.5, 7.0, 0.60, 0.60),    # drive up to it
    (7.0, 8.0, 0.0, 0.0),      # brief stop to score
    (8.0, 10.5, -0.35, -0.35),# back off
    (10.5, 12.0, -0.40, 0.40),# turn back toward the taxi line
    (12.0, 15.0, 0.55, 0.55), # drive to final position
]


@dataclass
class MotorSim:
    motor_id: str
    can_id: int
    controller_type: str
    inverted: bool = False
    rpm: float = 0.0
    temperature_c: float = AMBIENT_TEMP_C


@dataclass
class SimulationStats:
    frames_sent: int = 0
    acks_received: int = 0
    errors_received: int = 0
    local_validation_failures: int = 0
    unknown_messages: int = 0
    error_samples: list = field(default_factory=list)
    started_at: Optional[float] = None
    ended_at: Optional[float] = None

    @property
    def in_flight(self) -> int:
        return self.frames_sent - self.acks_received - self.errors_received

    def summary(self) -> str:
        wall_s = (self.ended_at - self.started_at) if (self.started_at and self.ended_at) else 0.0
        effective_hz = (self.frames_sent / wall_s) if wall_s > 0 else 0.0
        lines = [
            "",
            "=" * 60,
            "SIMULATION SUMMARY",
            "=" * 60,
            f"  Frames sent:                {self.frames_sent}",
            f"  Acks received:               {self.acks_received}",
            f"  Errors received (server):    {self.errors_received}",
            f"  Local validation failures:   {self.local_validation_failures}",
            f"  Unknown/unrecognized replies:{self.unknown_messages}",
            f"  Unacknowledged at exit:      {self.in_flight}",
            f"  Wall-clock duration:         {wall_s:.2f}s",
            f"  Effective send rate:         {effective_hz:.1f} Hz",
        ]
        if self.error_samples:
            lines.append("  Sample server errors:")
            for sample in self.error_samples:
                lines.append(f"    - {sample}")
        lines.append("=" * 60)
        return "\n".join(lines)


class RobotSimulator:
    """Owns all evolving physical state and produces one wire-format frame per tick."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.rng = random.Random(args.seed)

        self.motors: dict[str, MotorSim] = {
            "front_left_drive": MotorSim("front_left_drive", 1, MotorController.KRAKEN_X60.value if _LOCAL_VALIDATION_AVAILABLE else "kraken_x60"),
            "front_right_drive": MotorSim("front_right_drive", 2, MotorController.KRAKEN_X60.value if _LOCAL_VALIDATION_AVAILABLE else "kraken_x60", inverted=True),
            "back_left_drive": MotorSim("back_left_drive", 3, MotorController.KRAKEN_X60.value if _LOCAL_VALIDATION_AVAILABLE else "kraken_x60"),
            "back_right_drive": MotorSim("back_right_drive", 4, MotorController.KRAKEN_X60.value if _LOCAL_VALIDATION_AVAILABLE else "kraken_x60", inverted=True),
        }

        self.heading_deg = 0.0
        self.pitch_deg = 0.0
        self.roll_deg = 0.0
        self.angular_velocity_dps = 0.0

        self._teleop_command = (0.0, 0.0)
        self._next_teleop_change_s = args.auton_duration_s

        self._brownout_windows = self._schedule_brownout_windows()

        # Updated each tick, purely for the live progress line.
        self.last_voltage = BATTERY_OCV_START
        self.last_brownout = False

    def _schedule_brownout_windows(self) -> list[tuple[float, float]]:
        windows = []
        teleop_start = self.args.auton_duration_s
        for frac in (0.30, 0.70):
            center = teleop_start + self.args.teleop_duration_s * frac + self.rng.uniform(-2.0, 2.0)
            duration = self.rng.uniform(1.2, 1.8)
            windows.append((center, center + duration))
        return windows

    def _driver_command(self, elapsed_s: float, phase: str) -> tuple[float, float]:
        if phase == "auton":
            for start, end, left, right in _AUTON_SCRIPT:
                if start <= elapsed_s < end:
                    return left, right
            return 0.0, 0.0

        if elapsed_s >= self._next_teleop_change_s:
            options = _TELEOP_MANEUVERS
            weights = [w for _, _, w in options]
            left, right, _ = self.rng.choices(options, weights=weights, k=1)[0]
            duration = self.rng.uniform(1.5, 3.5)
            self._teleop_command = (left, right)
            self._next_teleop_change_s = elapsed_s + duration
        return self._teleop_command

    def _integrate_gyro(self, left_pct: float, right_pct: float, dt: float) -> None:
        turn_rate_dps = (right_pct - left_pct) * MAX_TURN_RATE_DPS / 2.0
        turn_rate_dps += self.rng.gauss(0.0, 1.5)
        turn_rate_dps = max(-MAX_TURN_RATE_DPS, min(MAX_TURN_RATE_DPS, turn_rate_dps))
        self.angular_velocity_dps = turn_rate_dps

        self.heading_deg += turn_rate_dps * dt
        # Wrap into (-180, 180] so sustained turning over a full 150s match
        # can never walk outside the model's [-360, 360] bound.
        self.heading_deg = ((self.heading_deg + 180.0) % 360.0) - 180.0

    def _integrate_pitch_roll(self) -> None:
        self.pitch_deg = self.pitch_deg * 0.9 + self.rng.gauss(0.0, 0.4)
        self.roll_deg = self.roll_deg * 0.9 + self.rng.gauss(0.0, 0.4)
        if self.rng.random() < BUMP_EVENT_PROBABILITY_PER_TICK:
            self.pitch_deg += self.rng.uniform(-8.0, 8.0)
        self.pitch_deg = max(-45.0, min(45.0, self.pitch_deg))
        self.roll_deg = max(-45.0, min(45.0, self.roll_deg))

    def _update_motor(self, motor: MotorSim, pct_output: float, dt: float) -> float:
        target_rpm = pct_output * MAX_FREE_SPEED_RPM
        lag = min(1.0, dt / MOTOR_TIME_CONSTANT_S)
        motor.rpm += (target_rpm - motor.rpm) * lag

        rpm_error_frac = abs(target_rpm - motor.rpm) / MAX_FREE_SPEED_RPM
        accel_current = rpm_error_frac * PEAK_ACCEL_CURRENT_A
        holding_current = abs(pct_output) * HOLD_CURRENT_BASE_A
        noise = self.rng.gauss(0.0, 0.6)
        current = max(0.0, min(MAX_MOTOR_CURRENT_A, accel_current + holding_current + noise))

        heat_gain = (current / MAX_MOTOR_CURRENT_A) ** 2 * HEAT_GAIN_PER_TICK_C
        cooling = COOLING_RATE_PER_TICK * (motor.temperature_c - AMBIENT_TEMP_C)
        motor.temperature_c = max(-40.0, min(130.0, motor.temperature_c + heat_gain - cooling))

        return current

    def _update_battery(self, total_motor_current: float, elapsed_s: float, in_brownout_window: bool) -> tuple[float, float]:
        depletion_frac = min(1.0, elapsed_s / self.args.total_duration_s)
        ocv = BATTERY_OCV_START - (BATTERY_OCV_START - BATTERY_OCV_END) * depletion_frac

        total_current = min(MAX_TOTAL_CURRENT_A, total_motor_current + AUX_CURRENT_DRAW_A)
        voltage = ocv - total_current * BATTERY_INTERNAL_RESISTANCE_OHM
        voltage += self.rng.gauss(0.0, 0.03)

        if in_brownout_window:
            voltage -= FORCED_BROWNOUT_SAG_V

        voltage = max(0.0, min(16.0, voltage))
        return voltage, total_current

    def next_frame(self, tick: int) -> dict:
        elapsed_s = tick / self.args.hz
        dt = 1.0 / self.args.hz
        match_elapsed_ms = int(round(elapsed_s * 1000))
        phase = "auton" if elapsed_s < self.args.auton_duration_s else "teleop"

        left_pct, right_pct = self._driver_command(elapsed_s, phase)

        in_brownout_window = any(start <= elapsed_s < end for start, end in self._brownout_windows)
        if in_brownout_window:
            # A brownout is typically triggered by a sudden simultaneous
            # current demand spike (e.g. driver slams full throttle while
            # already under load) -- model that explicitly rather than just
            # forcing the voltage number down in isolation.
            left_pct, right_pct = 1.0, 1.0

        self._integrate_gyro(left_pct, right_pct, dt)
        self._integrate_pitch_roll()

        motor_payloads = []
        total_motor_current = 0.0
        for motor in self.motors.values():
            side_pct = left_pct if "left" in motor.motor_id else right_pct
            pct_output = -side_pct if motor.inverted else side_pct
            current = self._update_motor(motor, pct_output, dt)
            total_motor_current += current
            motor_payloads.append(
                {
                    "motor_id": motor.motor_id,
                    "controller_type": motor.controller_type,
                    "can_id": motor.can_id,
                    "rpm": round(motor.rpm, 2),
                    "percent_output": round(pct_output, 4),
                    "current_amps": round(current, 2),
                    "temperature_c": round(motor.temperature_c, 2),
                    "inverted": motor.inverted,
                }
            )

        battery_voltage, total_current = self._update_battery(total_motor_current, elapsed_s, in_brownout_window)
        self.last_voltage = battery_voltage
        self.last_brownout = battery_voltage < 6.8

        return {
            "match_id": self.args.match_id,
            "team_number": self.args.team_number,
            "alliance": self.args.alliance,
            "sequence_num": tick,
            "match_elapsed_ms": match_elapsed_ms,
            "timestamp_ms": int(time.time() * 1000),
            "hardware": {
                "motors": motor_payloads,
                "gyro": {
                    "heading_deg": round(self.heading_deg, 3),
                    "pitch_deg": round(self.pitch_deg, 3),
                    "roll_deg": round(self.roll_deg, 3),
                    "angular_velocity_dps": round(self.angular_velocity_dps, 3),
                },
                "power": {
                    "battery_voltage": round(battery_voltage, 3),
                    "total_current_amps": round(total_current, 2),
                },
            },
        }


# =============================================================================
# WebSocket streaming
# =============================================================================

async def _receive_loop(ws, stats: SimulationStats) -> None:
    """Drains server replies (ack/error) for the lifetime of the connection."""
    async for raw in ws:
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            stats.unknown_messages += 1
            continue

        msg_type = msg.get("type")
        if msg_type == "ack":
            stats.acks_received += 1
        elif msg_type == "error":
            stats.errors_received += 1
            if len(stats.error_samples) < MAX_ERROR_SAMPLES:
                stats.error_samples.append(msg)
        else:
            stats.unknown_messages += 1


def _print_progress(sim: RobotSimulator, stats: SimulationStats, tick: int, total_ticks: int, phase: str) -> None:
    pct = (tick + 1) / total_ticks * 100.0
    brownout_flag = "BROWNOUT!" if sim.last_brownout else ""
    print(
        f"\r[{phase.upper():6s}] t={tick / sim.args.hz:6.1f}s "
        f"seq={tick:5d}/{total_ticks} ({pct:5.1f}%) "
        f"batt={sim.last_voltage:5.2f}V {brownout_flag:9s} "
        f"acks={stats.acks_received:5d} errs={stats.errors_received:3d} "
        f"in_flight={stats.in_flight:4d}   ",
        end="",
        flush=True,
    )


async def _send_loop(ws, args: argparse.Namespace, stats: SimulationStats) -> None:
    sim = RobotSimulator(args)
    total_ticks = int(round(args.total_duration_s * args.hz))
    tick_interval = 1.0 / args.hz
    start = time.monotonic()

    current_phase: Optional[str] = None
    last_brownout_state = False
    next_progress_print = 0.0

    for tick in range(total_ticks):
        target_time = start + tick * tick_interval
        now = time.monotonic()
        if target_time > now:
            await asyncio.sleep(target_time - now)

        # Backpressure: never let more than --max-in-flight frames sit
        # unacknowledged. If the server (or network) can't keep up, slow
        # down rather than flooding the socket -- this is what keeps a
        # slow backend from turning into an unbounded client-side backlog.
        while stats.in_flight >= args.max_in_flight:
            await asyncio.sleep(0.005)

        elapsed_s = tick / args.hz
        phase = "auton" if elapsed_s < args.auton_duration_s else "teleop"
        if phase != current_phase:
            print(f"\n=== Entering {phase.upper()} phase (t={elapsed_s:.1f}s) ===")
            current_phase = phase

        frame = sim.next_frame(tick)

        if sim.last_brownout != last_brownout_state:
            state_str = "ENTERED brownout" if sim.last_brownout else "recovered from brownout"
            print(f"\n[!] {state_str} at t={elapsed_s:.1f}s (battery={sim.last_voltage:.2f}V)")
            last_brownout_state = sim.last_brownout

        if args.validate_locally:
            try:
                raw_json = json.dumps(frame)
                validated = TelemetryFrame.model_validate_json(raw_json)
                payload = validated.model_dump(mode="json")
            except ValidationError as exc:
                stats.local_validation_failures += 1
                print(f"\n[LOCAL VALIDATION FAILED] tick={tick}: {exc}")
                continue
        else:
            payload = frame

        await ws.send(json.dumps(payload))
        stats.frames_sent += 1

        now = time.monotonic()
        if not args.quiet and now >= next_progress_print:
            _print_progress(sim, stats, tick, total_ticks, phase)
            next_progress_print = now + 1.0

    if not args.quiet:
        print()

    # Give the server a moment to finish acking anything still in flight
    # before we tear the connection down, so the final tallies are accurate.
    drain_deadline = time.monotonic() + 2.0
    while stats.in_flight > 0 and time.monotonic() < drain_deadline:
        await asyncio.sleep(0.05)


async def run_simulation(args: argparse.Namespace, stats: SimulationStats) -> None:
    uri = f"ws://{args.host}:{args.port}{args.path}"
    print(f"Connecting to {uri} ...")

    try:
        async with websockets.connect(uri, ping_interval=20, ping_timeout=20) as ws:
            print(f"Connected. Simulating match_id={args.match_id}, "
                  f"team {args.team_number} ({args.alliance}), "
                  f"{args.total_duration_s:.0f}s @ {args.hz:.0f}Hz.")
            stats.started_at = time.monotonic()

            receiver = asyncio.create_task(_receive_loop(ws, stats), name="ack-receiver")
            try:
                await _send_loop(ws, args, stats)
            finally:
                receiver.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await receiver
    except OSError as exc:
        print(f"\n[error] Could not connect to {uri}: {exc}\n"
              f"        Is the FastAPI server running? (uvicorn app.main:app)", file=sys.stderr)
    except websockets.exceptions.ConnectionClosedError as exc:
        print(f"\n[error] Connection closed unexpectedly: {exc}", file=sys.stderr)
    finally:
        stats.ended_at = time.monotonic()


# =============================================================================
# Entry point
# =============================================================================

def main() -> None:
    args = parse_args()

    print("FRC Robot Telemetry Simulator")
    print(f"  match_id={args.match_id}  event={args.event_key}  "
          f"type={args.match_type} #{args.match_number}")
    print(f"  team={args.team_number}  alliance={args.alliance}")
    print(f"  auton={args.auton_duration_s:.0f}s  teleop={args.teleop_duration_s:.0f}s  "
          f"target_hz={args.hz:.0f}  local_validation={args.validate_locally}")

    bootstrap_match_record(args)

    stats = SimulationStats()
    try:
        asyncio.run(run_simulation(args, stats))
    except KeyboardInterrupt:
        print("\n\nInterrupted by user (Ctrl+C). Shutting down...")
    except Exception as exc:  # noqa: BLE001 -- top-level catch-all is intentional here
        print(f"\n\nSimulation ended due to an unexpected error: {exc}", file=sys.stderr)
    finally:
        if stats.ended_at is None:
            stats.ended_at = time.monotonic()
        print(stats.summary())


if __name__ == "__main__":
    main()