# tests/test_pipeline.py
"""
tests/test_pipeline.py

Integration tests covering the full pipeline:

    /ws/telemetry (validate) -> batch writer queue -> SQLite (robot_hardware_state)
                             -> broadcast manager  -> /ws/dashboard

Threading/event-loop note
--------------------------
`starlette.testclient.TestClient` runs the ASGI app (and therefore
`app.db.session.db`'s aiosqlite connection) on a dedicated background
event loop, managed via an `anyio` blocking portal exposed as
`client.portal` for the lifetime of the `with TestClient(app) as client:`
block. `aiosqlite` connections are bound to the loop they were opened on
(the background thread posts results back via `loop.call_soon_threadsafe`
against that specific loop) -- calling `db` methods from a *different*
loop (e.g. a bare `asyncio.run(...)` in the test's main thread) will hang
forever waiting on a future that a foreign loop never resolves. Every
direct `db` call in these tests therefore goes through
`client.portal.call(...)` so it runs on the same loop the app is using.

Each test uses its own on-disk SQLite file (via the `isolated_db` fixture)
so tests never contend with each other or leak state between runs.
"""

import time
import uuid

import pytest
from fastapi.testclient import TestClient

from app.db.session import db
from app.main import app


# ---------------------------------------------------------------------------
# Fixtures & helpers
# ---------------------------------------------------------------------------

@pytest.fixture()
def isolated_db(tmp_path):
    """Points the `db` singleton at a fresh on-disk SQLite file for this test."""
    original_url, original_path = db._database_url, db._db_path
    db_file = tmp_path / f"test_{uuid.uuid4().hex}.db"
    db._database_url = f"sqlite+aiosqlite:///{db_file}"
    db._db_path = str(db_file)
    yield
    db._database_url, db._db_path = original_url, original_path


def _sample_frame(match_id: int, sequence_num: int = 0, **overrides) -> dict:
    """A minimal, schema-valid TelemetryFrame payload (see app/models/telemetry.py)."""
    frame = {
        "match_id": match_id,
        "team_number": 254,
        "alliance": "red",
        "sequence_num": sequence_num,
        "match_elapsed_ms": 12_000,
        "timestamp_ms": int(time.time() * 1000),
        "hardware": {
            "motors": [
                {
                    "motor_id": "front_left_drive",
                    "can_id": 1,
                    "rpm": 3200.0,
                    "percent_output": 0.65,
                    "current_amps": 22.5,
                    "temperature_c": 45.0,
                },
                {
                    "motor_id": "front_right_drive",
                    "can_id": 2,
                    "rpm": 3180.0,
                    "percent_output": 0.64,
                    "current_amps": 21.9,
                    "temperature_c": 44.5,
                },
            ],
            "gyro": {
                "heading_deg": 87.3,
                "pitch_deg": 0.5,
                "roll_deg": -0.2,
                "angular_velocity_dps": 12.0,
            },
            "power": {
                "battery_voltage": 12.6,
                "total_current_amps": 45.2,
            },
        },
    }
    frame.update(overrides)
    return frame


def _next_match_id() -> int:
    # Kept well clear of any real event-import ID range.
    return 900_000 + (uuid.uuid4().int % 90_000)


async def _insert_match(match_id: int) -> None:
    """Satisfies robot_hardware_state's FK on matches(match_id)."""
    await db.execute(
        """
        INSERT INTO matches (
            match_id, event_key, match_type, match_number, set_number,
            red_1_team, red_2_team, red_3_team,
            blue_1_team, blue_2_team, blue_3_team,
            status
        ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, 'in_progress')
        """,
        (match_id, "2026test", "qualification", 1, 254, 111, 222, 333, 444, 555),
    )


def _wait_for(predicate, timeout: float = 5.0, interval: float = 0.05) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


# ---------------------------------------------------------------------------
# /health
# ---------------------------------------------------------------------------

class TestHealthEndpoint:
    def test_health_ok_after_startup(self, isolated_db):
        with TestClient(app) as client:
            response = client.get("/health")
            assert response.status_code == 200

            payload = response.json()
            assert payload["status"] == "ok"
            assert payload["database"]["connected"] is True
            assert payload["batch_writer"]["running"] is True
            assert payload["broadcast"]["connected_clients"] == 0


# ---------------------------------------------------------------------------
# /ws/telemetry ingestion + validation
# ---------------------------------------------------------------------------

class TestTelemetryIngestion:
    def test_valid_frame_is_acknowledged(self, isolated_db):
        match_id = _next_match_id()
        with TestClient(app) as client:
            client.portal.call(_insert_match, match_id)

            with client.websocket_connect("/ws/telemetry") as ws:
                ws.send_json(_sample_frame(match_id, sequence_num=0))
                ack = ws.receive_json()
                assert ack == {"type": "ack", "seq": 0}

    def test_invalid_frame_returns_error_without_closing_socket(self, isolated_db):
        match_id = _next_match_id()
        with TestClient(app) as client:
            client.portal.call(_insert_match, match_id)

            with client.websocket_connect("/ws/telemetry") as ws:
                bad_frame = _sample_frame(match_id, sequence_num=0)
                bad_frame["hardware"]["power"]["battery_voltage"] = 999.0  # exceeds MAX_BATTERY_VOLTAGE
                ws.send_json(bad_frame)

                err = ws.receive_json()
                assert err["type"] == "error"
                assert err["detail"] == "validation_error"

                # The rejected frame must not have closed or wedged the socket.
                ws.send_json(_sample_frame(match_id, sequence_num=1))
                ack = ws.receive_json()
                assert ack == {"type": "ack", "seq": 1}


# ---------------------------------------------------------------------------
# Batch writer -> SQLite persistence
# ---------------------------------------------------------------------------

class TestBatchPersistence:
    def test_ingested_frame_is_flushed_to_sqlite(self, isolated_db):
        match_id = _next_match_id()
        with TestClient(app) as client:
            client.portal.call(_insert_match, match_id)

            with client.websocket_connect("/ws/telemetry") as ws:
                ws.send_json(_sample_frame(match_id, sequence_num=0))
                ws.receive_json()  # ack

            def _row_written() -> bool:
                rows = client.portal.call(
                    db.fetch_all,
                    "SELECT * FROM robot_hardware_state WHERE match_id = ? AND sequence_num = 0",
                    (match_id,),
                )
                return len(rows) == 1

            assert _wait_for(_row_written, timeout=5.0), (
                "Batch writer did not flush the frame to SQLite within the timeout "
                "(check settings.batch_max_interval_ms)."
            )

            rows = client.portal.call(
                db.fetch_all,
                "SELECT * FROM robot_hardware_state WHERE match_id = ? AND sequence_num = 0",
                (match_id,),
            )
            row = rows[0]
            assert row["team_number"] == 254
            assert row["alliance"] == "red"
            assert row["is_brownout"] == 0
            assert abs(row["battery_voltage"] - 12.6) < 1e-6
            assert row["match_elapsed_ms"] == 12_000

    def test_batch_flushes_on_size_trigger(self, isolated_db):
        """Sends more than one full batch's worth of frames and confirms all are persisted."""
        match_id = _next_match_id()
        from app.core.config import settings

        frame_count = settings.batch_max_frames + 5

        with TestClient(app) as client:
            client.portal.call(_insert_match, match_id)

            with client.websocket_connect("/ws/telemetry") as ws:
                for seq in range(frame_count):
                    ws.send_json(_sample_frame(match_id, sequence_num=seq))
                    ws.receive_json()  # ack

            def _all_rows_written() -> bool:
                rows = client.portal.call(
                    db.fetch_all,
                    "SELECT COUNT(*) AS n FROM robot_hardware_state WHERE match_id = ?",
                    (match_id,),
                )
                return rows[0]["n"] == frame_count

            assert _wait_for(_all_rows_written, timeout=5.0)

    def test_frame_with_unregistered_match_id_is_dropped_not_fatal(self, isolated_db):
        """
        A frame referencing a match_id never inserted into `matches` violates
        the FK constraint. The batch writer must drop that one row (logged)
        rather than losing the rest of the batch or crashing the writer.
        """
        orphan_match_id = _next_match_id()  # intentionally never registered
        good_match_id = _next_match_id()

        with TestClient(app) as client:
            client.portal.call(_insert_match, good_match_id)

            with client.websocket_connect("/ws/telemetry") as ws:
                # Validation succeeds for both -- only the DB write should fail for the orphan.
                ws.send_json(_sample_frame(orphan_match_id, sequence_num=0))
                ack1 = ws.receive_json()
                assert ack1["type"] == "ack"

                ws.send_json(_sample_frame(good_match_id, sequence_num=0))
                ack2 = ws.receive_json()
                assert ack2["type"] == "ack"

            def _good_row_written() -> bool:
                rows = client.portal.call(
                    db.fetch_all,
                    "SELECT * FROM robot_hardware_state WHERE match_id = ?",
                    (good_match_id,),
                )
                return len(rows) == 1

            assert _wait_for(_good_row_written, timeout=5.0)

            orphan_rows = client.portal.call(
                db.fetch_all,
                "SELECT * FROM robot_hardware_state WHERE match_id = ?",
                (orphan_match_id,),
            )
            assert orphan_rows == []


# ---------------------------------------------------------------------------
# Broadcast fan-out
# ---------------------------------------------------------------------------

class TestBroadcastFanOut:
    def test_dashboard_receives_ingested_frame(self, isolated_db):
        match_id = _next_match_id()
        with TestClient(app) as client:
            client.portal.call(_insert_match, match_id)

            with client.websocket_connect("/ws/dashboard") as dashboard_ws:
                with client.websocket_connect("/ws/telemetry") as telemetry_ws:
                    telemetry_ws.send_json(_sample_frame(match_id, sequence_num=0))
                    telemetry_ws.receive_json()  # ack

                broadcast_msg = dashboard_ws.receive_json()
                assert broadcast_msg["match_id"] == match_id
                assert broadcast_msg["hardware"]["gyro"]["heading_deg"] == 87.3

    def test_multiple_dashboards_each_receive_broadcast(self, isolated_db):
        match_id = _next_match_id()
        with TestClient(app) as client:
            client.portal.call(_insert_match, match_id)

            with client.websocket_connect("/ws/dashboard") as dash_a, \
                 client.websocket_connect("/ws/dashboard") as dash_b:

                health_during = client.get("/health").json()
                assert health_during["broadcast"]["connected_clients"] == 2

                with client.websocket_connect("/ws/telemetry") as telemetry_ws:
                    telemetry_ws.send_json(_sample_frame(match_id, sequence_num=0))
                    telemetry_ws.receive_json()  # ack

                msg_a = dash_a.receive_json()
                msg_b = dash_b.receive_json()
                assert msg_a["match_id"] == match_id
                assert msg_b["match_id"] == match_id

    def test_dashboard_disconnect_is_cleaned_up(self, isolated_db):
        with TestClient(app) as client:
            with client.websocket_connect("/ws/dashboard"):
                mid_health = client.get("/health").json()
                assert mid_health["broadcast"]["connected_clients"] == 1

            after_health = client.get("/health").json()
            assert after_health["broadcast"]["connected_clients"] == 0