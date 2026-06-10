# Design notes

jobq is a distributed job queue built on a single Postgres table. This
document explains why that is a reasonable thing to build, exactly which
guarantees it provides, the mechanics that provide them, and where the design
runs out of road.

## Why Postgres as a queue

The default answer to "we need a queue" is to add infrastructure: Redis for
BullMQ, SQS, Kafka. Each of those is a fine tool, but every one of them adds a
second system of record next to your database, and that second system is where
the hard bugs live. The classic failure: a request handler commits an order to
Postgres, then enqueues a "send confirmation" job to Redis, and the process
dies between the two. Now the order exists but the job does not (or, with the
opposite ordering, the job exists for an order that was rolled back). You can
band-aid this with outbox tables and reconciliation crons, at which point you
have built a queue in Postgres anyway, just accidentally and without tests.

Putting the queue in Postgres makes the enqueue transactional with your data:

```sql
BEGIN;
INSERT INTO orders ...;
INSERT INTO jobq_jobs ...;   -- enqueue in the same transaction
COMMIT;
```

Either both happen or neither does. The same trick works on the consumer side
(see "Exactly-once" below), and it is the single biggest correctness win this
design has over any external broker.

Other reasons Postgres is a good queue substrate for a typical SaaS:

- You already run it, back it up, monitor it, and know how to query it.
  A queue you can `SELECT * FROM` during an incident is worth a lot.
- Durability is the database's durability. No separate persistence
  configuration, no AOF-vs-RDB decisions, no "the broker lost acked messages
  on failover" surprises.
- Rich queries for free: priorities, scheduled jobs, dead letter inspection,
  and ad hoc analytics are all just SQL.

The honest tradeoff: Postgres is not built for queue access patterns. Queues
are high-churn (every job is an insert, several updates, often a delete), and
MVCC means every update writes a new row version that autovacuum must clean
up. This caps throughput far below a purpose-built broker. The "Scaling
limits" section quantifies when that matters. For the very common case of
hundreds of thousands of jobs per day rather than per minute, it does not.

## SELECT ... FOR UPDATE SKIP LOCKED: the heart of the design

The entire concurrency story reduces to one statement (simplified):

```sql
WITH candidates AS (
  SELECT id FROM jobq_jobs
  WHERE queue = $1
    AND run_at <= now()
    AND (status = 'pending'
         OR (status = 'running' AND locked_until < now()))
  ORDER BY priority DESC, run_at, seq
  LIMIT $2
  FOR UPDATE SKIP LOCKED
)
UPDATE jobq_jobs j
SET status = 'running',
    locked_by = $3,
    locked_until = now() + lease,
    attempts = attempts + 1
FROM candidates c WHERE j.id = c.id
RETURNING j.*;
```

Unpacking the two clauses that matter:

- `FOR UPDATE` takes a row-level lock on each candidate row as it is read.
  If two workers run this statement at the same instant, the row locks
  guarantee they cannot both proceed with the same row. Without it, both
  would read the same "pending" row and both would update it; the second
  UPDATE would silently win and one job would run twice.

- `SKIP LOCKED` changes what happens when a candidate row is already locked
  by someone else: instead of blocking until that lock is released (the
  default), Postgres skips the row and moves on to the next candidate.
  This is the difference between a queue and a convoy. With plain
  FOR UPDATE, ten workers polling the same queue serialize behind whichever
  worker got there first; throughput collapses to single-consumer speed and
  you invite lock-wait timeouts. With SKIP LOCKED, ten workers grab ten
  disjoint batches concurrently with no coordination, no waiting, and no
  deadlock risk on the claim path.

Two subtleties worth knowing:

1. The CTE plus UPDATE is one statement, so claiming is atomic. There is no
   window where a job is "selected but not yet marked running" that another
   worker could observe.
2. The row lock only lives until the statement (its implicit transaction)
   ends. It is NOT what protects the job while the handler runs; that is the
   lease's job (next section). Some designs instead hold an open transaction
   with the row lock for the whole duration of the handler. That gives
   automatic release on crash, but it pins a connection per in-flight job,
   makes long jobs hold transactions open (bad for vacuum and for
   `idle_in_transaction_session_timeout`), and dies badly with poolers.
   jobq deliberately uses short claim transactions plus leases.

## Visibility timeout (leases), heartbeats, and their tradeoffs

A claimed job gets `locked_until = now() + leaseMs`. Until that timestamp the
job is invisible to other claimers; after it, the claim query's
`status = 'running' AND locked_until < now()` arm makes the job claimable
again. This is the same model as SQS's visibility timeout.

The fundamental problem the lease solves: a worker that crashes (or is
SIGKILLed, or loses its network) cannot tell anyone it died. The lease turns
"worker is dead" from something that must be communicated into something that
is inferred from silence. The cost is a tradeoff you cannot escape, only tune:

- Lease too short: a slow-but-alive worker gets its job stolen, and the job
  runs twice (this is a source of at-least-once delivery, see below).
- Lease too long: a genuinely dead worker's jobs sit invisible until the
  lease expires, adding worst-case latency equal to the lease length.

Heartbeats soften the dilemma: workers periodically extend `locked_until` for
their in-flight jobs (jobq defaults to every lease/3). That lets you configure
a short lease (fast crash recovery) while still supporting long-running jobs
(the heartbeat keeps extending as long as the worker is actually alive). The
residual risk is a worker alive enough to heartbeat but too stalled to make
progress; that is what `ctx.leaseLost()` and the guarded completion are for.

The completion guard is the last line of defense. Every state transition a
worker makes is qualified with `WHERE locked_by = $me AND status = 'running'`.
A worker that lost its lease (its job was taken over) matches zero rows, finds
out, and refuses to commit anything. A stale worker can waste work; it can
never corrupt state or double-complete a job.

## At-least-once delivery, exactly-once effects: the honest version

No system can promise exactly-once delivery between separate machines, and
you should distrust any that claims to. The reason is the Two Generals
problem: when a worker finishes a job it must tell the database "done", and
either the worker dies just before sending that acknowledgment (the work
happened but will be redelivered and happen again) or the acknowledgment is
sent but the worker dies before learning it was received (same outcome from
the worker's perspective). No number of confirmation round trips closes the
gap, because the last message can always be the one that is lost. Every real
queue therefore picks at-least-once (redeliver on doubt) or at-most-once
(drop on doubt). jobq picks at-least-once: a job whose worker died, stalled,
or lost its lease will run again.

What you CAN have is exactly-once EFFECTS: the job may run more than once,
but the world changes as if it ran once. jobq implements this with three
cooperating mechanisms:

1. Idempotent enqueue. A partial unique index on (queue, idempotency_key)
   plus `ON CONFLICT DO NOTHING` makes enqueue safe to retry: a producer that
   times out and retries, or two producers racing on the same logical event,
   create exactly one job. This pushes exactly-once to the producer edge.

2. Transactional completion (`ctx.withJobTransaction`). The handler's
   database writes and the `UPDATE ... SET status = 'completed'` commit in
   one transaction, and the completion UPDATE is guarded by
   `locked_by = $me AND status = 'running'`. Walk the failure cases:
   crash before commit, everything rolls back, redelivery starts from
   nothing; lease taken over mid-handler, the guard matches zero rows, the
   transaction rolls back, the usurper owns the job. In every interleaving,
   exactly one transaction both holds the job and commits the effects.
   For side effects that live in the same Postgres database, this is true
   exactly-once, and it is the pattern to reach for first.

3. The processed-jobs ledger (`markProcessedOnce`), for side effects that
   cannot be rolled back (emails, HTTP calls, charges). Inside the job
   transaction, insert a stable key into `jobq_processed`; if the insert
   conflicts, this is a duplicate delivery and the effect is skipped. The
   ledger commits atomically with job completion, so a redelivered job
   reliably detects that the previous delivery finished. What it cannot fix:
   a crash after the external call succeeds but before COMMIT still repeats
   the call on redelivery. That window is irreducible from our side (Two
   Generals again); closing it requires the external system to accept an
   idempotency key, which is exactly why Stripe et al. offer one. The ledger
   gives you the key discipline to use such APIs correctly.

The demo (`npm run demo`) makes this concrete: 200 jobs, random failures, a
SIGKILLed worker, 280+ deliveries, exactly 200 effect rows in a table with no
unique constraint to hide behind.

## Comparison with neighbors

- BullMQ (Redis): much higher throughput ceiling, mature ecosystem, nice
  features (rate limiting, flows). But it adds Redis as a second system of
  record: no transactional enqueue with your Postgres data, and exactly-once
  effects require you to build the outbox/ledger machinery yourself on the
  weaker durability of Redis. Choose it when throughput dominates
  correctness plumbing.
- pg-boss (Postgres): closest production-grade analog to jobq; same core
  trick (SKIP LOCKED claims, leases) plus years of hardening, cron
  scheduling, pub/sub, archiving. If you want this design in production,
  use pg-boss; jobq's value is that you can read all of it in an afternoon
  and understand exactly what is guaranteed and why.
- graphile-worker (Postgres): also SKIP LOCKED at its core, with
  LISTEN/NOTIFY so workers wake on enqueue instead of polling, giving low
  latency and strong benchmarked throughput. More opinionated (task files,
  one global job table). jobq polls instead of LISTEN/NOTIFY to stay
  driver-agnostic (PGlite, poolers like PgBouncer in transaction mode).
- SQS/Kafka: SQS is the managed version of exactly this visibility-timeout
  model, with effectively unlimited scale and the same at-least-once
  semantics; you give up transactional enqueue and local inspectability.
  Kafka is a different animal entirely: a replayable log for streams and
  fan-out, not a work queue; using it as a job queue means building
  visibility timeouts and per-message retries yourself.

## Scaling limits, and when to leave Postgres

What actually breaks first, in order:

1. Dead tuple churn. Every job is one insert plus two or three updates plus
   eventually a delete; under MVCC each update is a new row version. At
   sustained high rates the jobs table accumulates dead tuples faster than
   autovacuum reclaims them, the table and its indexes bloat, and the claim
   query (which must skip over dead versions) slows down, which makes
   workers poll longer, which compounds. Mitigations: keep the hot table
   small (jobq dead-letters out and provides `purgeCompleted`), tune
   autovacuum aggressively for this table, consider partitioning completed
   history out.
2. Claim contention. SKIP LOCKED removes waiting but not the cost of many
   workers re-scanning the same index head. Batch claims (claim N jobs per
   poll) amortize this; jobq does that via `concurrency`.
3. Connection pressure. Hundreds of workers polling means hundreds of
   connections; Postgres connections are expensive. Use a pooler, and note
   that jobq's lease model (no long-held transactions) is compatible with
   PgBouncer in transaction mode.

Rule-of-thumb numbers for a modestly provisioned Postgres: low thousands of
jobs per second sustained is achievable with batching and aggressive vacuum
settings; tens of thousands is fighting the database; beyond that you are
using the wrong tool. Leave Postgres when:

- sustained throughput needs exceed what one primary can absorb (queues are
  write-heavy, so read replicas do not help),
- you need fan-out or replay semantics (multiple independent consumers of
  the same events): that is a log, use Kafka,
- job latency requirements are sub-10ms at high volume (Redis territory),
- or queue traffic is starving the OLTP workload that shares the database,
  which is the operational smell that usually triggers the migration.

Until one of those is true, the queue that lives inside your transactions,
your backups, and your existing `psql` muscle memory is very hard to beat.
