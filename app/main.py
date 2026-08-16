# app/main.py
"""
app/main.py

FastAPI application entrypoint. Lifespan startup connects the database and
starts the batch writer; shutdown stops the batch writer (flushing any
buffered frames) before closing the database connection.
"""

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, Any

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from app.api.matches import router as matches_router
from app.api.telemetry import router as telemetry_router
from app.core.metrics import metrics
from app.db.session import db
from app.services.batch_writer import batch_writer

class TelemetryPayload(BaseModel):
    timestamp: float
    data: Dict[str, Any]

STATIC_DIR = Path(__file__).resolve().parent / "static"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("frc_telemetry")

_METRICS_LOG_INTERVAL_S = 10.0


async def _metrics_logger_loop() -> None:
    """
    Background task, started only for the lifetime of a stress run's
    server process: logs one metrics.log_summary() line every
    `_METRICS_LOG_INTERVAL_S`, so `uvicorn`'s own stdout is a usable
    timeline of the run without needing to separately poll /api/metrics.
    Cancelled cleanly on shutdown -- CancelledError during the sleep is
    the expected exit path, not an error.
    """
    while True:
        await asyncio.sleep(_METRICS_LOG_INTERVAL_S)
        metrics.log_summary(logger)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting FRC Telemetry Streamer...")
    await db.connect()
    logger.info("Database connected and schema initialized/verified.")
    await batch_writer.start()
    logger.info("Batch writer running.")
    metrics_task = asyncio.create_task(_metrics_logger_loop(), name="metrics-logger")
    try:
        yield
    finally:
        logger.info("Shutting down FRC Telemetry Streamer...")
        metrics_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await metrics_task
        try:
            await batch_writer.stop()
            logger.info("Batch writer stopped; buffered frames flushed.")
        except Exception:
            logger.exception("Error while stopping batch writer.")
        try:
            await db.disconnect()
            logger.info("Database connection closed.")
        except Exception:
            logger.exception("Error while closing database connection.")

def create_app() -> FastAPI:
    app = FastAPI(
        title="FRC Telemetry Streamer",
        description="Real-time ingestion, persistence, and broadcast of FRC robot telemetry.",
        version="0.3.0",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(telemetry_router)

    # REST surface for historical querying (match catalog + per-match
    # telemetry playback data), consumed by the dashboard's Historical
    # Playback mode. Kept as its own router/module rather than folded into
    # app/api/telemetry.py, which is WebSocket ingestion/broadcast + health.
    app.include_router(matches_router, prefix="/api", tags=["matches"])

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    @app.get("/")
    async def serve_dashboard() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.post("/telemetry")
    async def ingest_telemetry(payload: TelemetryPayload):
        return {"status": "success", "message": "Telemetry queued for database"}

    @app.get("/api/metrics")
    async def get_metrics() -> Dict[str, Any]:
        """
        Stress-test benchmarking endpoint (Step 3, task 2): batch writer
        flush cadence/size, end-to-end DB insert latency, and asyncpg pool
        acquisition wait, all as count/mean/p50/p95/p99 histograms. Poll
        this during/after a `scripts/stress_test.py` run, e.g.:
            watch -n2 'curl -s localhost:8000/api/metrics | python -m json.tool'
        """
        return metrics.snapshot()

    return app

app = create_app()