# app/api/telemetry.py
"""
app/api/telemetry.py

WebSocket ingestion/broadcast endpoints and health check for the FRC
Telemetry Streamer.

Phase 3: every accepted frame is now run synchronously through the
process-wide `brownout_predictor` (app.services.analytics) between
validation and enqueue/broadcast. The predictor call is pure O(1) scalar
arithmetic (see analytics.py docstring for why it's deliberately not
numpy-based) so it adds negligible latency to the ingest hot path and
never needs to be awaited.

Important: the *raw* validated `frame` -- not the broadcast payload -- is
still what gets handed to `batch_writer.enqueue()`. Predictions are a
broadcast-only concern; they are never persisted to
`robot_hardware_state`, so the DB schema/writer needed no changes.
"""

import logging
import time
from datetime import datetime, timezone

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, status
from pydantic import ValidationError

from app.core.metrics import metrics
from app.db.session import db
from app.models.telemetry import BrownoutPrediction, TelemetryFrame, build_broadcast_payload
from app.services.analytics import brownout_predictor
from app.services.batch_writer import batch_writer
from app.services.broadcast import broadcast_manager

logger = logging.getLogger("frc_telemetry.api")
router = APIRouter()

_SERVICE_START = datetime.now(timezone.utc)


def _client_label(websocket: WebSocket) -> str:
    if websocket.client:
        return f"{websocket.client.host}:{websocket.client.port}"
    return "unknown"


@router.websocket("/ws/telemetry")
async def ws_telemetry_ingest(websocket: WebSocket) -> None:
    """
    Ingestion endpoint for robot-side telemetry publishers.

    Every inbound JSON message is validated against `TelemetryFrame`
    (Phase 1). Valid frames are:
      1. run through `brownout_predictor.predict()` (Phase 3, synchronous,
         O(1)) to get this tick's dV/dt / R^2 / time-to-threshold,
      2. pushed onto the batch writer's queue *unmodified* for durable
         persistence, and
      3. published to the broadcast manager, merged with the prediction,
         for real-time fan-out to connected dashboards.
    Malformed frames do not close the connection -- an error
    acknowledgement is sent back so a misbehaving publisher can
    self-correct without dropping the whole telemetry session for the
    match.
    """
    await websocket.accept()
    client = _client_label(websocket)
    logger.info("Telemetry producer connected: %s", client)

    accepted = 0
    rejected = 0
    warnings_flagged = 0

    try:
        while True:
            raw_text = await websocket.receive_text()

            try:
                # Use model_validate_json instead of model_validate
                frame = TelemetryFrame.model_validate_json(raw_text)
            except ValidationError as exc:
                rejected += 1
                metrics.frames_rejected.inc()
                logger.warning("Rejected malformed frame from %s: %s", client, exc)
                await websocket.send_json(
                    {
                        "type": "error",
                        "detail": "validation_error",
                        "errors": exc.errors(include_url=False, include_context=False),
                    }
                )
                continue

            metrics.frames_received.inc()

            try:
                # Synchronous, O(1), no I/O -- safe to call directly on the
                # event loop between validation and enqueue/broadcast.
                # Timed in microseconds (not ms) since a single call is
                # expected to run in the low single-digit microseconds --
                # this is the metric that would catch it silently
                # regressing into something numpy-array-allocation-shaped
                # under review, well before it shows up as ingest latency.
                _predict_t0 = time.perf_counter()
                prediction_result = brownout_predictor.predict(
                    match_id=frame.match_id,
                    team_number=frame.team_number,
                    match_elapsed_ms=frame.match_elapsed_ms,
                    battery_voltage=frame.hardware.power.battery_voltage,
                )
                metrics.predictor_latency_us.observe((time.perf_counter() - _predict_t0) * 1_000_000.0)
                prediction = BrownoutPrediction.from_result(prediction_result)
                if prediction.brownout_warning:
                    warnings_flagged += 1
                    logger.info(
                        "Brownout warning: match_id=%d team=%d elapsed_ms=%d "
                        "voltage=%.3f dv_dt=%.3f r2=%.2f ttt_s=%.3f",
                        frame.match_id, frame.team_number, frame.match_elapsed_ms,
                        frame.hardware.power.battery_voltage, prediction.dv_dt,
                        prediction.r2, prediction.time_to_threshold_s or -1.0,
                    )

                await batch_writer.enqueue(frame)

                _broadcast_t0 = time.perf_counter()
                await broadcast_manager.publish(build_broadcast_payload(frame, prediction))
                metrics.broadcast_fanout_us.observe((time.perf_counter() - _broadcast_t0) * 1_000_000.0)
            except Exception:
                # A downstream failure here (unexpected internal error) must
                # not tear down the ingest socket for the rest of the match.
                logger.exception("Failed to enqueue/broadcast frame from %s", client)
                await websocket.send_json({"type": "error", "detail": "internal_error"})
                continue

            accepted += 1
            await websocket.send_json({"type": "ack", "seq": frame.sequence_num})

    except WebSocketDisconnect as exc:
        logger.info(
            "Telemetry producer disconnected: %s (code=%s, accepted=%d, rejected=%d, warnings=%d)",
            client, exc.code, accepted, rejected, warnings_flagged,
        )
    except Exception:
        logger.exception("Unexpected error on telemetry ingest socket %s", client)
        try:
            await websocket.close(code=status.WS_1011_INTERNAL_ERROR)
        except RuntimeError:
            pass  # already closed


@router.websocket("/ws/dashboard")
async def ws_dashboard_stream(websocket: WebSocket) -> None:
    """
    Fan-out endpoint for dashboard/consumer clients. Registers the socket
    with the broadcast manager, then relays every message published to
    that client's queue until it disconnects. Each relayed message is now
    the combined {..hardware fields.., "prediction": {...}} payload built
    by `build_broadcast_payload()`.
    """
    await broadcast_manager.connect(websocket)
    client = _client_label(websocket)
    logger.info("Dashboard client connected: %s", client)

    try:
        async for message in broadcast_manager.client_stream(websocket):
            await websocket.send_json(message)
    except WebSocketDisconnect as exc:
        logger.info("Dashboard client disconnected: %s (code=%s)", client, exc.code)
    except Exception:
        logger.exception("Unexpected error on dashboard socket %s", client)
    finally:
        broadcast_manager.disconnect(websocket)


@router.get("/health")
async def health() -> dict:
    """
    Liveness/readiness probe: process uptime, DB connectivity, batch
    writer backlog, and broadcast fan-out state -- enough to alert on
    backpressure before it becomes data loss.
    """
    uptime_seconds = (datetime.now(timezone.utc) - _SERVICE_START).total_seconds()

    db_ok = db.is_connected
    writer_running = batch_writer.is_running

    return {
        "status": "ok" if (db_ok and writer_running) else "degraded",
        "uptime_seconds": round(uptime_seconds, 2),
        "database": {
            "connected": db_ok,
        },
        "batch_writer": {
            "running": writer_running,
            "queue_size": batch_writer.queue_size,
            "stats": batch_writer.stats,
        },
        "broadcast": {
            "connected_clients": broadcast_manager.client_count,
            "queue_sizes": broadcast_manager.queue_sizes,
        },
    }