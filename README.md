# FRC Telemetry Streamer

Real time robot telemetry ingestion at 300Hz, with sub millisecond median latency and a live brownout predictor riding on top of the stream.

## What is this?

During an FRC match, six robots are all doing things at once and almost none of it gets captured anywhere useful. I wanted a system that could sit on the field, take in every robot's sensor state at 50Hz per robot, store it, and push it to a dashboard live, without falling behind or losing frames when all six robots are talking at the same time.

So I built a FastAPI backend that ingests telemetry over WebSockets, batches it into PostgreSQL in the background so writes never block ingestion, and broadcasts every frame out to a dashboard where you can watch voltage, motor RPM, and gyro data update in real time. On top of that I wrote a stateful predictor that watches each robot's battery curve and flags brownouts before they happen, with about 48 seconds of average lead time in my test data.

I stress tested the whole pipeline at a full 6 robot field (300Hz combined) and got 45,000 frames sent with 0 packet loss, p50 latency under 1ms and p99 under 4.2ms.

## The Tech Stack

- **Backend:** Python, FastAPI, asyncio
- **Database:** PostgreSQL via `asyncpg` (no ORM, more on that in ARCHITECTURE.md)
- **Transport:** WebSockets for both ingest (`/ws/telemetry`) and dashboard fan out (`/ws/dashboard`)
- **Frontend:** Vanilla JS, no framework, charted with uPlot
- **Validation:** Pydantic v2 models on every inbound frame
- **Analysis:** numpy/pandas for offline analysis, hand rolled O(1) math for the live path

I didn't reach for React or a heavier framework here on purpose. The frontend's whole job is to take a firehose of WebSocket messages and keep two charts updated without dropping frames, and vanilla JS with typed arrays gave me more control over that than a virtual DOM would have.

## Performance & Benchmarks

I wrote a custom harness (`scripts/stress_test.py`) that spins up 6 concurrent simulated robots, each streaming a full auton plus teleop match at 50Hz, for a combined ingest rate of 300Hz hitting the server at once. Every robot connects on its own WebSocket, staggered slightly so it isn't an unrealistic simultaneous connect burst.

Results from a full 6 robot run:

| Metric | Result |
|---|---|
| Frames sent | 45,000 |
| Packet loss | 0 |
| Ingest latency p50 | < 1ms |
| Ingest latency p99 | < 4.2ms |
| Combined ingest rate | 300Hz |
| Brownout warning lead time (mean) | ~48s |

The `/api/metrics` endpoint exposes live count/mean/p50/p95/p99 histograms for batch flush cadence, end to end DB insert latency, and asyncpg pool acquisition wait, so I could watch exactly where time was going during a run instead of guessing:

```
watch -n2 'curl -s localhost:8000/api/metrics | python -m json.tool'
```

The one that mattered most while I was tuning this was pool acquisition wait. Query latency itself stayed flat under load, but if I sized the connection pool too small, callers started queueing for a connection well before any query got slow, and that number is what caught it.

## Quickstart

### Run the stack

```bash
docker compose up --build
```

This brings up the FastAPI app and PostgreSQL together. Once it's up, the dashboard is at `http://localhost:8000`.

### Run the stress test

Start the server first, then in another terminal:

```bash
pip install websockets asyncpg
python scripts/stress_test.py --match-id 2026001 --database-url postgresql://...
```

For a lighter smoke test with fewer robots and a lower rate:

```bash
python scripts/stress_test.py --teams 1868,254,118 --hz 20
```

Run `python scripts/stress_test.py --help` for the full option list (match duration, connection stagger, in flight cap, JSON report output, etc).

### Offline brownout analysis

Once you've got match data in Postgres, you can run the same regression math the live predictor uses, offline and vectorized, against a full match's history:

```bash
python scripts/analyze_brownouts.py --match-id 2026001 --team-number 254
```

This prints every detected brownout event and how much lead time a real time model running on that same data would have bought, which is what I used to tune the live predictor's window size, horizon, and R^2 floor before trusting it on live matches.

## Architecture

For the deeper dive into the batch writer, the brownout predictor, and the frontend ring buffers, see [ARCHITECTURE.md](./ARCHITECTURE.md).