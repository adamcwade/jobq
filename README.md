# jobq

A distributed job queue on top of Postgres, in TypeScript. Workers across any
number of processes compete for jobs with `SELECT ... FOR UPDATE SKIP LOCKED`,
hold leases with heartbeats, retry with exponential backoff and jitter,
dead-letter on exhaustion, and give you exactly-once EFFECTS on top of honest
at-least-once delivery.

If you already run Postgres, you already run a durable, transactional,
inspectable queue; jobq is the few hundred lines that make it behave like one.
The reasoning behind every guarantee is written up in [DESIGN.md](DESIGN.md).

- Postgres-native: enqueue in the same transaction as your business writes
- Exactly-once enqueue via idempotency keys (unique-constraint dedupe)
- Exactly-once effects via transactional completion and a processed-jobs ledger
- Crash recovery: leases (visibility timeouts) + heartbeats + takeover
- Retries with exponential backoff and jitter, dead letter table, replay CLI
- Per-worker concurrency limits, priorities, delayed jobs
- Lifecycle events and queue depth/age metrics
- Runs against real Postgres (pg) or embedded in-process Postgres
  (@electric-sql/pglite) for tests and the demo: no Docker required

## Quickstart

```ts
import { JobQueue, createPgDriver } from "jobq";

const queue = new JobQueue(createPgDriver(process.env.DATABASE_URL!));
await queue.migrate();

await queue.enqueue("emails", { to: "ada@example.com" }, {
  idempotencyKey: "welcome:user-42",   // enqueueing twice is a no-op
  maxAttempts: 5,
  delayMs: 1_000,
});

const worker = queue.worker("emails", async (job, ctx) => {
  await ctx.withJobTransaction(async (tx) => {
    // these writes commit atomically with the job being marked done
    await tx.query("UPDATE users SET welcomed = true WHERE id = $1", [42]);
  });
}, { concurrency: 5, leaseMs: 30_000 });

worker.start();
// later: await worker.stop();  // graceful, waits for in-flight jobs
```

For local development without a Postgres server:

```ts
import { createPgliteDriver } from "jobq";
const queue = new JobQueue(createPgliteDriver()); // in-memory Postgres
```

## Guarantees, stated precisely

| Property | Guarantee |
| --- | --- |
| Enqueue with idempotency key | Exactly once. A unique index makes duplicate enqueues a no-op, even under producer races and retries. |
| Delivery | At least once. A job whose worker crashes, stalls, or loses its lease is redelivered. Exactly-once delivery between machines is impossible (Two Generals); see DESIGN.md. |
| Effects via `ctx.withJobTransaction` | Exactly once for same-database writes. Handler writes and job completion commit in one transaction, guarded so a stale worker can never commit. |
| Effects via the processed ledger | At most once per key for external side effects, with one irreducible window: a crash between the external call and COMMIT repeats the call. Pass the ledger key to the external API as an idempotency key to close it. |
| Ordering | Best effort: priority DESC, then run_at, then insertion order. Retries and takeovers reorder; do not depend on strict FIFO. |
| Dead-lettering | A job is moved to `jobq_dead_jobs` exactly once, after `maxAttempts` failed deliveries. |

## API

### `new JobQueue(db)`

`db` is a driver: `createPgDriver(connectionString, poolSize?)` for Postgres,
`createPgliteDriver(dataDir?)` for embedded PGlite (omit `dataDir` for
in-memory). Methods: `migrate()`, `enqueue()`, `worker()`, `stats()`,
`purgeCompleted(olderThanMs)`, `retryDead(id)`, `close()`. Everything is also
exported as standalone functions taking `db` first.

### `enqueue(queue, payload, opts?)`

| Option | Default | Meaning |
| --- | --- | --- |
| `priority` | `0` | Higher runs first. |
| `delayMs` / `runAt` | now | Earliest execution time. |
| `idempotencyKey` | none | Unique per (queue, key); duplicate enqueue is a no-op. |
| `maxAttempts` | `5` | Deliveries before dead-lettering. |

Returns `{ id, inserted }`; `inserted: false` means the key deduplicated.

### `queue.worker(name, handler, opts?)`

`handler(job, ctx)` receives the claimed job (`id`, `payload`, `attempts`,
`max_attempts`, ...) and a context:

- `ctx.withJobTransaction(fn)`: run `fn(txClient)` and the job's completion in
  ONE transaction. Throwing rolls everything back and the job retries. If the
  lease was lost, nothing commits and `LeaseLostError` is thrown.
- `ctx.leaseLost()`: true once a heartbeat noticed another worker took over.
- `ctx.touch()`: manually extend the lease (heartbeats do this automatically).

Options: `concurrency` (default 1), `pollIntervalMs` (500), `leaseMs`
(30000), `heartbeatMs` (leaseMs/3), `backoff: { baseMs, maxMs, jitter }`
(1000, 60000, 0.5), `workerId`.

Worker events: `job:start`, `job:complete`, `job:retry`, `job:dead`,
`job:lease-lost`, `worker:poll`, `worker:stopped`, `error`.

### Ledger helpers

`markProcessedOnce(clientOrDb, key)` returns `true` the first time a key is
recorded, `false` for duplicates. Use it inside `withJobTransaction` to guard
external side effects:

```ts
await ctx.withJobTransaction(async (tx) => {
  if (!(await markProcessedOnce(tx, `charge:${job.payload.orderId}`))) return;
  await stripe.charges.create({...}, { idempotencyKey: `charge:${job.payload.orderId}` });
});
```

### Observability

`getStats(db)` returns per-queue `{ pending, running, completed, dead,
oldestPendingAgeSeconds }`. Depth tells you if workers keep up; the age of the
oldest due job is the better paging signal.

## CLI

```
jobq migrate            apply schema migrations (plain SQL in migrations/)
jobq stats              per-queue depth, age, dead letter counts
jobq retry-dead <id>    move a dead-lettered job back onto its queue
jobq demo               run the multi-process exactly-once demo
```

Set `DATABASE_URL` for Postgres, or `JOBQ_PGLITE_DIR` for an embedded
database directory.

## The demo

`npm run demo` is the proof of the semantics. It starts 3 worker processes,
enqueues 200 jobs through 220 enqueue calls (20 are idempotency-key
duplicates), makes roughly a third of the jobs fail synthetically on their
first deliveries, SIGKILLs one worker while it holds leases, waits for the
queue to drain, and then audits the result. Effects go into a table with NO
unique constraint, so a double-processed job would be plainly visible as a
duplicate row.

By default it uses embedded PGlite, shared with the worker processes over an
IPC bridge, so it runs with zero external dependencies. With `DATABASE_URL`
set (e.g. `docker compose up -d` then
`DATABASE_URL=postgres://jobq:jobq@localhost:5439/jobq npm run demo`) the
workers connect straight to real Postgres instead.

Captured output (retry log trimmed):

```
jobq demo
backend: embedded pglite, shared with worker processes over IPC

== setup ==
migrations applied: 001_init.sql, 002_processed_ledger.sql
demo_effects table created (note: NO unique constraint, duplicates would show)

== starting 3 worker processes ==
  [worker-1] started (pid 84252, concurrency 4, lease 3000ms)
  [worker-2] started (pid 84253, concurrency 4, lease 3000ms)
  [worker-3] started (pid 84255, concurrency 4, lease 3000ms)

== producing 200 jobs (220 enqueue calls, 20 are idempotency-key duplicates) ==
enqueue calls: 220, jobs created: 200, deduplicated no-ops: 20

  [worker-2] job n=8 failed (attempt 1/8), retry in 163ms: synthetic failure (delivery 1/1 planned failures)
  [worker-1] job n=23 failed (attempt 1/8), retry in 211ms: synthetic failure (delivery 1/1 planned failures)
  ... (synthetic failures and backoff retries continue) ...

== chaos: SIGKILL worker-2 while it holds 4 leased job(s) ==
worker-2 killed. its leases expire in <= 3000ms, survivors will take the jobs over

  [worker-3] job n=67 failed (attempt 1/8), retry in 184ms: synthetic failure (delivery 1/2 planned failures)
  ... (survivors take over worker-2's leases and keep retrying) ...

== final report ==
jobs enqueued (unique):        200
duplicate enqueues deduped:    20
jobs completed:                200
jobs dead-lettered:            0
total deliveries (attempts):   284  <- at-least-once: retries + takeovers redeliver
jobs redelivered at least once: 63 (includes worker-2 takeovers and synthetic-failure retries)
effect rows written:           200
distinct jobs with an effect:  200
  effects by worker-1: 95
  effects by worker-2: 20
  effects by worker-3: 85

VERDICT: PASS. 200 jobs -> 200 effect rows, 200 distinct, 0 duplicates, 0 lost.
delivery was at-least-once (see deliveries > jobs), but every job's EFFECT happened exactly once.

== graceful shutdown of remaining workers ==
  [worker-1] graceful shutdown complete (95 jobs completed)
  [worker-3] graceful shutdown complete (85 jobs completed)
```

Note worker-2's 20 effects survive its SIGKILL (they committed before it
died), the 284 deliveries for 200 jobs, and still exactly 200 effect rows.

## Development

```
npm install
npm test          # vitest, runs on embedded PGlite, no setup needed
npm run build     # tsc -> dist/
npm run demo      # the multi-process demo above
```

Tests cover SKIP LOCKED competition, lease expiry takeover, retry/backoff
scheduling, idempotent enqueue, dead-lettering and replay, transactional
completion (commit and rollback paths), and the processed ledger.

## When you should not use this

jobq is a portfolio-grade implementation built to be read. It is honest and
tested, but if you want this design in production today, use
[pg-boss](https://github.com/timgit/pg-boss) or
[graphile-worker](https://github.com/graphile/worker); if you need more than
a few thousand jobs per second, use a real broker. DESIGN.md has the full
comparison and the scaling math.

## License

MIT, copyright 2026 Adam Wade.
