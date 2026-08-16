"""
core/config.py

Centralized, environment-driven configuration for the telemetry streamer.

This module intentionally contains no I/O or framework-specific code — it is
consumed by both the (future) FastAPI app and the (future) background batch
writer service, so it stays a plain pydantic-settings model.
"""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):

    database_url: str = "postgresql://frc_user:frc_password@db:5432/frc_telemetry"
    """
    Application-wide runtime configuration, loaded from environment
    variables / a `.env` file. See `.env.example` for the full list.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="FRC_TELEMETRY_",
        extra="ignore",
    )

    # --- Database -----------------------------------------------------
    database_url: str = Field(
        default="sqlite+aiosqlite:///./telemetry.db",
        description=(
            "SQLAlchemy/driver-style connection string. Use "
            "'sqlite+aiosqlite:///./telemetry.db' for local/at-event "
            "logging, or 'postgresql+asyncpg://user:pass@host/db' for a "
            "centralized scouting server."
        ),
    )

    # --- Telemetry ingestion cadence -----------------------------------
    expected_frame_interval_ms: int = Field(
        default=20,
        ge=1,
        description="Nominal telemetry cadence. 20ms == 50Hz, matching the WPILib robot loop.",
    )

    # --- Async batch-write tuning ---------------------------------------
    batch_max_frames: int = Field(
        default=100,
        ge=1,
        le=250,
        description=(
            "Maximum frames buffered before a forced flush to SQL. "
            "100 frames @ 50Hz == 2s of telemetry per batch."
        ),
    )
    batch_max_interval_ms: int = Field(
        default=500,
        ge=1,
        description=(
            "Maximum time a batch is allowed to sit in the queue before "
            "being flushed, even if batch_max_frames hasn't been reached. "
            "Bounds worst-case write latency during low-traffic periods."
        ),
    )
    write_queue_max_size: int = Field(
        default=5000,
        ge=1,
        description=(
            "Backpressure ceiling for the asyncio.Queue between the "
            "WebSocket ingestion coroutine and the batch-writer coroutine. "
            "5000 frames == 100s of telemetry buffered at 50Hz."
        ),
    )

    # --- WebSocket broadcast ---------------------------------------------
    broadcast_queue_max_size: int = Field(
        default=1000,
        ge=1,
        description="Per-subscriber outbound queue cap for the live dashboard fan-out.",
    )


settings = Settings()
