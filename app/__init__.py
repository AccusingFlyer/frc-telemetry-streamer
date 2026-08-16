"""
FRC Telemetry Streamer
=======================

A high-throughput, real-time ingestion, processing, and storage system for
FIRST Robotics Competition (FRC) robot telemetry, sampled at 50Hz (20ms
intervals) during 2.5-minute matches.

Phase 1 (this codebase) provides:
    - SQL schema for time-series telemetry, match metadata, and vision data
    - Pydantic v2 data models for validating incoming telemetry frames
    - Project scaffolding for the async ingestion/broadcast pipeline

Phase 2 (not yet implemented) will add:
    - FastAPI WebSocket ingestion + broadcast endpoints (app/api/)
    - The asyncio.Queue-based batching writer (app/services/)
"""

__version__ = "0.1.0"
