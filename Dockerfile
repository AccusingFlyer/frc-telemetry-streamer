# syntax=docker/dockerfile:1

FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

# --- builder stage: compile/install dependencies only ----------------------
FROM base AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --user --no-cache-dir -r requirements.txt

# --- runtime stage: no compiler, no build cache, non-root -------------------
FROM base AS runtime

RUN useradd --create-home --uid 1000 appuser

COPY --from=builder /root/.local /home/appuser/.local
ENV PATH=/home/appuser/.local/bin:$PATH

COPY --chown=appuser:appuser app/ ./app/
COPY --chown=appuser:appuser scripts/ ./scripts/

USER appuser

EXPOSE 8000

# Assumes a GET /health endpoint per README's reference to it; adjust the
# path if your actual route differs.
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)"

# Single worker, intentionally. The batch writer, in-memory queue, and
# asyncpg pool in app/db/session.py are process-local singletons. Running
# multiple uvicorn workers would give each worker its own disconnected
# queue and pool, splitting a single robot's ordered 50Hz stream across
# processes with no shared state -- silently breaking the sequence_num
# ordering guarantee the schema enforces. Horizontal scaling past one
# process requires externalizing the queue (e.g. Redis Streams) first;
# that is out of scope here.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", \
     "--loop", "uvloop", "--http", "httptools", "--ws", "websockets"]