# app/services/broadcast.py
"""
app/services/broadcast.py

Per-client WebSocket broadcast fan-out for live dashboard consumers.

Each connected dashboard gets its own bounded `asyncio.Queue`. Publishing a
message enqueues it onto every connected client's queue independently, so
one slow/stalled dashboard can never block delivery to the others -- and,
critically, can never apply backpressure to the telemetry ingest path
either. `publish()` never awaits a full queue: if a client's queue is full
(that dashboard isn't draining fast enough), the oldest buffered frame is
evicted to make room for the new one. For a *live* telemetry view, freshness
beats completeness for a lagging consumer; a dashboard that's behind should
catch up to "now", not slowly work through a backlog.
"""

import asyncio
import itertools
import logging
from typing import AsyncIterator, Dict

from fastapi import WebSocket

from app.core.config import settings

logger = logging.getLogger("frc_telemetry.broadcast")


class BroadcastManager:
    """
    Note on concurrency: registry mutations below (`self._clients` /
    `self._labels`) are plain dict operations with no `await` between the
    read and the write, so under asyncio's single-threaded cooperative
    scheduling they're already atomic -- no lock is needed, and
    deliberately none is used. An `asyncio.Lock` created once at
    module-import time (before any event loop is running) would bind
    itself to whichever loop first acquires it and then raise
    `RuntimeError: bound to a different event loop` if this singleton is
    ever used from a second loop (e.g. across separate test runs, each of
    which drives the app on its own loop) -- avoiding that class of
    primitive entirely here sidesteps the issue rather than working around it.
    """

    def __init__(self, max_queue_size: int | None = None) -> None:
        self._max_queue_size = max_queue_size or settings.broadcast_queue_max_size
        self._clients: Dict[WebSocket, "asyncio.Queue[dict]"] = {}
        self._labels: Dict[WebSocket, str] = {}
        self._label_counter = itertools.count(1)

    async def connect(self, websocket: WebSocket) -> None:
        """Accepts the WebSocket handshake and registers a fresh bounded queue for it."""
        await websocket.accept()
        self._clients[websocket] = asyncio.Queue(maxsize=self._max_queue_size)
        label = f"dashboard-{next(self._label_counter)}"
        self._labels[websocket] = label
        logger.info("Dashboard client registered: %s", label)

    def disconnect(self, websocket: WebSocket) -> None:
        label = self._labels.pop(websocket, "unknown")
        self._clients.pop(websocket, None)
        logger.info("Dashboard client unregistered: %s", label)

    async def publish(self, message: dict) -> None:
        """
        Fans `message` out to every connected client's queue.

        Non-blocking by design: a full queue has its oldest item evicted to
        make room rather than applying backpressure to the caller (the
        telemetry ingest WebSocket, which must keep draining at ~50Hz
        regardless of how dashboards are keeping up).
        """
        if not self._clients:
            return

        for websocket, queue in list(self._clients.items()):
            try:
                queue.put_nowait(message)
                continue
            except asyncio.QueueFull:
                pass

            label = self._labels.get(websocket, "unknown")
            try:
                queue.get_nowait()  # evict oldest to make room
            except asyncio.QueueEmpty:
                pass
            try:
                queue.put_nowait(message)
                logger.warning("Dashboard client %s is lagging; evicted oldest buffered frame.", label)
            except asyncio.QueueFull:
                logger.warning("Dropping frame for slow dashboard client %s (queue still full after eviction).", label)

    async def client_stream(self, websocket: WebSocket) -> AsyncIterator[dict]:
        """Yields messages queued for this specific client until it disconnects or is unregistered."""
        queue = self._clients.get(websocket)
        if queue is None:
            return
        while websocket in self._clients:
            message = await queue.get()
            yield message

    @property
    def client_count(self) -> int:
        return len(self._clients)

    @property
    def queue_sizes(self) -> Dict[str, int]:
        return {self._labels[ws]: q.qsize() for ws, q in self._clients.items()}


# Module-level singleton, shared by the /ws/telemetry (publisher) and
# /ws/dashboard (subscriber) endpoints in app.api.telemetry.
broadcast_manager = BroadcastManager()