# app/db/session.py
"""
app/db/session.py

Async PostgreSQL connection manager for the FRC Telemetry Streamer.

Design notes
------------
- A single `asyncpg.Pool` replaces the previous single-connection +
  `asyncio.Lock` design used for SQLite. SQLite serialized all writers at
  the file level regardless of connection count, so a manual lock was
  needed to prevent interleaved statements on the one connection.
  PostgreSQL uses MVCC and handles concurrent writers natively, so
  concurrency here is bounded by pool size (`min_pool_size`/
  `max_pool_size`), not by an application-level mutex.
- Callers elsewhere in the codebase (app/services/batch_writer.py,
  app/api/telemetry.py) were written against the SQLite backend and use
  `?`-style positional placeholders. `_qmark_to_dollar` translates these
  to asyncpg's native `$1, $2, ...` syntax so those call sites do not
  need to change.
- `execute_many_resilient` exists specifically for the batch writer: a
  single malformed/FK-violating row (e.g. telemetry for a `match_id` that
  was never registered in `matches`) must not silently discard an entire
  batch of otherwise-valid high-frequency telemetry. It attempts one
  `executemany()` inside a transaction; on any integrity violation it
  rolls back automatically (via the `async with conn.transaction()`
  context manager) and retries the batch row-by-row.
- A per-connection init hook registers a passthrough codec for `jsonb` so
  the JSON-encoded `motors` array your batch writer already produces
  (as required by the old SQLite TEXT column) continues to be accepted
  without adding explicit `::jsonb` casts at every INSERT call site.
"""

from __future__ import annotations

import contextlib
import json
import logging
import time
from pathlib import Path
from typing import Any, AsyncIterator, Iterable, Optional, Sequence

import asyncpg

from app.core.config import settings
from app.core.metrics import metrics

logger = logging.getLogger("frc_telemetry.db")


def _default_schema_path() -> Path:
    """
    Best-effort discovery of schema.sql. Tries, in order:
      1. app/db/schema.sql   (next to this module)
      2. <project root>/schema.sql
    Falls back to (2) if neither exists yet -- `connect()` will then raise
    a precise `FileNotFoundError` naming that exact path, rather than
    failing later with an opaque "relation does not exist" error.
    """
    module_dir = Path(__file__).resolve().parent
    project_root = module_dir.parent.parent
    candidates = [module_dir / "schema.sql", project_root / "schema.sql"]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return candidates[1]


def _qmark_to_dollar(query: str) -> str:
    """
    Translate '?'-style placeholders (SQLite convention, used by existing
    call sites in this codebase) to asyncpg's '$1, $2, ...' syntax.
    Does not attempt to parse string literals containing '?' -- none of
    the telemetry queries in this codebase embed literal '?' characters
    in string constants, so a straight character scan is sufficient here.
    """
    if "?" not in query:
        return query
    out: list[str] = []
    count = 0
    for ch in query:
        if ch == "?":
            count += 1
            out.append(f"${count}")
        else:
            out.append(ch)
    return "".join(out)


async def _init_connection(conn: asyncpg.Connection) -> None:
    """Registered as the pool's `init` callback; runs once per pooled connection."""
    await conn.set_type_codec(
        "jsonb",
        encoder=lambda v: v if isinstance(v, str) else json.dumps(v),
        decoder=lambda v: v,
        schema="pg_catalog",
        format="text",
    )


class Database:
    """Thin async wrapper around an asyncpg connection pool."""

    def __init__(
        self,
        database_url: Optional[str] = None,
        schema_path: Optional[Path] = None,
        min_pool_size: int = 5,
        max_pool_size: int = 20,
        command_timeout: float = 10.0,
    ) -> None:
        self._database_url = database_url or settings.database_url
        self._schema_path = schema_path or _default_schema_path()
        self._min_pool_size = min_pool_size
        self._max_pool_size = max_pool_size
        self._command_timeout = command_timeout
        self._pool: Optional[asyncpg.Pool] = None

    @property
    def is_connected(self) -> bool:
        return self._pool is not None

    async def connect(self) -> None:
        if self._pool is not None:
            logger.warning("Database.connect() called while already connected; ignoring.")
            return

        logger.info(
            "Opening asyncpg connection pool (min=%d, max=%d)",
            self._min_pool_size, self._max_pool_size,
        )
        self._pool = await asyncpg.create_pool(
            dsn=self._database_url,
            min_size=self._min_pool_size,
            max_size=self._max_pool_size,
            command_timeout=self._command_timeout,
            init=_init_connection,
        )
        await self._init_schema()

    async def _init_schema(self) -> None:
        if not self._schema_path.exists():
            raise FileNotFoundError(
                f"Schema file not found at {self._schema_path}. Place schema.sql there, "
                "or construct Database(schema_path=...) with an explicit path."
            )
        schema_sql = self._schema_path.read_text(encoding="utf-8")
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute(schema_sql)
        logger.info("Database schema initialized/verified from %s", self._schema_path)

    async def disconnect(self) -> None:
        if self._pool is None:
            return
        await self._pool.close()
        self._pool = None
        logger.info("Postgres connection pool closed.")

    def _require_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("Database is not connected. Call connect() first.")
        return self._pool

    @contextlib.asynccontextmanager
    async def _acquire(self, pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
        """
        Drop-in replacement for `async with pool.acquire() as conn:` that
        additionally times the wait between *requesting* a connection and
        actually *getting* one, and records it to `metrics.pool_acquire_wait_ms`.

        Under the 300Hz/6-robot stress scenario this is the number that
        reveals pool-size starvation: at low load `await pool.acquire()`
        returns near-instantly (an idle connection is always available);
        as concurrent writers approach `max_pool_size`, callers start
        queueing for a connection to free up, and this wait grows -- well
        before query latency itself does. Recording it here (once, in the
        one place every query path already funnels through) means every
        caller gets this for free without duplicating the timing logic.
        """
        t0 = time.perf_counter()
        conn = await pool.acquire()
        metrics.pool_acquire_wait_ms.observe((time.perf_counter() - t0) * 1000.0)
        try:
            yield conn
        finally:
            await pool.release(conn)

    async def execute(self, query: str, params: Sequence[Any] = ()) -> None:
        """Single-statement write (INSERT/UPDATE/DELETE), auto-committed."""
        pool = self._require_pool()
        q = _qmark_to_dollar(query)
        async with self._acquire(pool) as conn:
            await conn.execute(q, *params)

    async def executemany(self, query: str, params_seq: Iterable[Sequence[Any]]) -> int:
        """Runs `query` once per row in `params_seq`, inside a single transaction."""
        pool = self._require_pool()
        q = _qmark_to_dollar(query)
        params_list = list(params_seq)
        if not params_list:
            return 0
        async with self._acquire(pool) as conn:
            async with conn.transaction():
                await conn.executemany(q, params_list)
        # asyncpg's executemany() has no rowcount; row count is known a priori.
        return len(params_list)

    async def execute_many_resilient(
        self,
        query: str,
        params_seq: Sequence[Sequence[Any]],
    ) -> tuple[int, list[tuple[int, str]]]:
        """
        Attempts a single-transaction `executemany()`. If that fails an
        integrity check (a FOREIGN KEY, UNIQUE, or CHECK violation on any
        one row), the transaction is rolled back automatically on exit
        from the `async with conn.transaction()` block, and the method
        falls back to inserting rows one at a time in a second
        transaction -- so a single bad row (e.g. telemetry referencing an
        unregistered match_id) cannot drop an entire batch of otherwise
        valid, time-sensitive telemetry.

        Returns `(rows_written, failures)`, where `failures` is a list of
        `(row_index, error_message)` for rows that could not be written.
        """
        pool = self._require_pool()
        q = _qmark_to_dollar(query)
        params_list = list(params_seq)
        if not params_list:
            return 0, []

        # Wall-clock time for the whole resilient insert path (happy-path
        # executemany, or -- on an integrity failure -- the executemany
        # attempt plus the row-by-row fallback). This is the number that
        # answers "how long did this batch actually take to land in
        # Postgres", independent of how long the batch sat queued waiting
        # for a connection (that part is `pool_acquire_wait_ms`, above).
        insert_started_at = time.perf_counter()
        try:
            async with self._acquire(pool) as conn:
                try:
                    async with conn.transaction():
                        await conn.executemany(q, params_list)
                    return len(params_list), []
                except asyncpg.IntegrityConstraintViolationError as exc:
                    logger.warning(
                        "Batch executemany() failed an integrity check (%s); "
                        "retrying %d row(s) individually.",
                        exc, len(params_list),
                    )

                written = 0
                failures: list[tuple[int, str]] = []
                async with conn.transaction():
                    for idx, params in enumerate(params_list):
                        try:
                            async with conn.transaction():
                                await conn.execute(q, *params)
                            written += 1
                        except asyncpg.IntegrityConstraintViolationError as exc:
                            failures.append((idx, str(exc)))
                            logger.error("Dropping row %d of batch: %s", idx, exc)
                return written, failures
        finally:
            metrics.db_insert_latency_ms.observe((time.perf_counter() - insert_started_at) * 1000.0)

    async def fetch_all(self, query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        pool = self._require_pool()
        q = _qmark_to_dollar(query)
        async with self._acquire(pool) as conn:
            rows = await conn.fetch(q, *params)
        return [dict(row) for row in rows]

    async def fetch_one(self, query: str, params: Sequence[Any] = ()) -> Optional[dict[str, Any]]:
        pool = self._require_pool()
        q = _qmark_to_dollar(query)
        async with self._acquire(pool) as conn:
            row = await conn.fetchrow(q, *params)
        return dict(row) if row is not None else None


# Module-level singleton, consumed by app.main (lifespan), app.services.batch_writer,
# and app.api.telemetry.
db = Database()