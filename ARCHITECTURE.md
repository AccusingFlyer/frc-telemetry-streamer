# Architecture

This doc covers the three parts of the system I'm actually proud of: the batch writer, the brownout predictor, and the frontend ring buffers. Everything else in the codebase (routing, Pydantic models, schema) is fairly standard FastAPI plumbing. These three are where the actual engineering decisions live.

## 1. The Asyncpg Batch Writer

### The problem

At 50Hz per robot, a single robot alone is sending a frame every 20ms. With six robots on the field that's 300 inserts a second, and every one of those going straight to Postgres as its own transaction would mean 300 round trips a second just for one match. That's a lot of overhead per row for data that doesn't need to be durable to the millisecond, it needs to be durable to roughly the batch interval.

So instead of writing on every frame, ingestion just drops validated frames into an `asyncio.Queue`, and a background task (`BatchWriter`) drains that queue and flushes to Postgres whenever either of two triggers fires first:

- the buffer hits `batch_max_frames`, or
- `batch_max_interval_ms` has passed since the first frame in the current buffer arrived

That second trigger matters more than it looks. Without it, a quiet stretch (say, a robot briefly stalls or a match slows down) could leave a handful of frames sitting in memory for a long time before the size trigger ever fires. The time trigger caps worst case latency even when volume drops.

If the writer can't keep up and the queue fills, `enqueue()` drops the oldest buffered frame to admit the new one instead of blocking. I made that call deliberately: this is a live telemetry stream, and blocking `enqueue()` would push backpressure straight back into the WebSocket ingest loop and stall live ingestion for everyone. Losing the stalest frame in an overload scenario is a better trade than freezing the whole pipeline.

### Why no ORM

I didn't reach for SQLAlchemy here, and it wasn't because I don't know how to use one. A few reasons:

- **The query surface is tiny.** This service does one INSERT shape (into `robot_hardware_state`) and a handful of SELECTs for the historical playback API. An ORM earns its keep when you've got a big, evolving object graph with lots of relationships to manage. I have one hot insert path and a couple of read queries.
- **`executemany()` inside one transaction is exactly what I want on the write path**, and I want it explicit, not abstracted behind a session/unit-of-work layer that's going to add its own overhead per row.
- **Row level integrity handling needed to be precise.** A single bad row (telemetry referencing a `match_id` that never got registered, for instance) can't be allowed to silently kill an entire batch of otherwise valid, time sensitive data. `execute_many_resilient()` tries the whole batch as one `executemany()` inside a transaction, and if that transaction hits an integrity violation, it rolls back automatically (via `async with conn.transaction()`) and falls back to inserting row by row in a second transaction, so only the actually bad rows get dropped. That's a specific, opinionated failure mode I wanted full control over. Writing it directly against `asyncpg` made it obvious exactly what happens on failure, instead of me having to reason about how an ORM's session rollback semantics interact with a partial batch.
- **Raw asyncpg is just faster for this shape of workload.** `asyncpg` skips a lot of the abstraction an ORM has to pay for, and at 300Hz sustained, those costs add up.

The tradeoff is real: no automatic migrations, no query builder, and the pool wrapper (`app/db/session.py`) has to hand roll some things an ORM would give me for free, like translating `?` style placeholders into asyncpg's `$1, $2, ...` syntax so the rest of the codebase didn't need to change when the backend moved from SQLite to Postgres. For this project, that trade was worth it.

One more thing worth calling out: every connection acquisition from the pool is timed and recorded to `pool_acquire_wait_ms`. That's the metric that actually told me when I had the pool sized wrong. Query latency itself stayed flat even under load, acquisition wait is what climbs first as concurrent writers approach `max_pool_size`, well before any individual query looks slow.

## 2. The O(1) Brownout Predictor

### The problem

I wanted the dashboard to flag a robot heading toward brownout before it actually happened, not just show a red badge once voltage already crossed the threshold. That means fitting a trailing regression line to recent battery voltage, extrapolating it forward, and checking if it crosses 6.8V (where the roboRIO's brownout protection kicks in) within some horizon.

My first version for the offline analysis script (`scripts/analyze_brownouts.py`) does exactly this with numpy, using `sliding_window_view` to build every trailing window across a whole match's history at once and running the least squares math vectorized. That's the right call offline: you've got thousands of rows sitting in a DataFrame already, so vectorizing over the whole thing is fast and clean.

The live path is a completely different shape of problem. I'm not looking at a whole match at once, I'm getting one new sample at a time, 50 times a second, per robot. If I tried to reuse the numpy approach here, I'd have to build a small numpy array (or windowed view) out of a 10 element window on literally every single tick, for every robot, which means an array allocation and dtype dispatch happening 300 times a second under full field load. I actually tried a version close to this early on and watched the event loop start hitching under load, garbage collection pressure from all those tiny array allocations was eating into the same event loop that has to service every WebSocket connection.

### The fix

I swapped it for a hand maintained rolling window with O(1) running sums. Each `(match_id, team_number)` pair gets a `collections.deque(maxlen=10)` plus six running scalars: `sum_x`, `sum_y`, `sum_xy`, `sum_xx`, `sum_yy`. Every new sample:

1. Evicts the oldest sample's contribution from the running sums in O(1), if the window is already full.
2. Folds the new sample into the running sums in O(1).
3. Recomputes slope and R^2 from those sums using the closed form least squares identity, a handful of scalar float ops, no array involved at all.

```
ss_xy = Sxy - Sx*Sy/n
ss_xx = Sxx - Sx^2/n
ss_yy = Syy - Sy^2/n
slope = ss_xy / ss_xx
r2    = ss_xy^2 / (ss_xx * ss_yy)
```

This is the exact same math the offline numpy version uses, the mean centered deviation form just gets expressed as incremental sums instead of a batched reduction. No allocations, no Python loop over the window contents, no numpy import anywhere near this code path.

I keep the state keyed by `(match_id, team_number)` rather than just team number, because `match_elapsed_ms` resets to 0 at the start of every match. If I kept a team's window across a match boundary, the regression would try to fit a slope across a fake voltage discontinuity at t=0, which would produce garbage warnings right when a new match starts.

`predict()` stays fully synchronous on purpose. It's pure CPU bound arithmetic, no I/O, no `await`, and it runs directly on the event loop between validating an inbound frame and broadcasting it. If I ever made this method `async def` or gave it any reason to block, every single ingest connection would stall behind it, and that defeats the entire point of avoiding the allocation overhead in the first place.

Tuned against the historical data with `analyze_brownouts.py`, this setup gets about 48 seconds of mean lead time before an actual brownout, which is a real amount of time for a driver to back off throttle before the roboRIO protection kicks in and the robot stops responding entirely.

## 3. The Frontend Ring Buffers

### The problem

The dashboard socket (`/ws/dashboard`) fans out every frame from every connected robot to every dashboard client, interleaved by arrival order. Under a full field that's up to 300 messages a second landing in one `onmessage` handler. If every one of those messages triggered a `uPlot.setData()` call directly, the chart library would be doing full redraws way faster than the browser can actually paint, and the UI would visibly choke.

### The fix

Two things had to be separated: how fast data arrives, and how fast the screen actually updates.

For storage, I built a small `RingBuffer` class backed by a fixed size `Float64Array` instead of a plain JS array:

```js
class RingBuffer {
  constructor(size) {
    this.buf = new Float64Array(size);
    this.head = 0;
    this.count = 0;
  }
  push(value) {
    this.buf[this.head] = value;
    this.head = (this.head + 1) % this.size;
    if (this.count < this.size) this.count++;
  }
}
```

`push()` is O(1) and never allocates, no `array.shift()`, no growing array that needs periodic garbage collection. Every one of the up to 6 live "channels" (one per distinct `team_number` seen on the socket) gets its own set of ring buffers, sized to a fixed window of 750 samples, so switching which robot you're viewing on the dropdown is just pointing at a different already populated buffer, not a resubscribe.

For rendering, the `onmessage` handler only ever calls `push()`. It never touches uPlot directly. Instead it calls `scheduleRender()`, which uses a boolean flag to make sure at most one `requestAnimationFrame` callback is pending at a time:

```js
function scheduleRender() {
  if (renderScheduled) return;
  renderScheduled = true;
  requestAnimationFrame(renderLive);
}
```

So no matter how many of the 300 messages a second belong to the currently active channel, the actual `uPlot.setData()` call (which is the expensive part, since reordering a ring buffer back into chronological order is O(window) and redrawing canvas is not free either) happens at most once per animation frame, capped to whatever the browser's actual refresh rate is. Ingestion and rendering are now on two different clocks, and the expensive one only runs as fast as the screen can show it.

The only mildly annoying part is that a ring buffer's underlying array isn't in chronological order once it wraps around, so `toArray()` has to reconstruct it by slicing from `head` to the end and then from the start to `head`. That reorder is O(window), which sounds worse than it is: it only ever runs inside `renderLive()`, capped at 60 times a second by rAF, never inside the WebSocket callback that's actually firing 300 times a second.