-- jobq core schema.
--
-- One row per job. Workers claim rows with SELECT ... FOR UPDATE SKIP LOCKED
-- and hold a lease (locked_until). A job is visible to claimers when it is
-- pending and due, or when it is running but its lease has expired (the
-- previous worker is presumed dead).

CREATE TABLE IF NOT EXISTS jobq_jobs (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  -- seq exists only as a stable FIFO tiebreaker for ordering; never returned
  -- to clients (int8 serialization differs across drivers).
  seq             bigint GENERATED ALWAYS AS IDENTITY,
  queue           text NOT NULL,
  payload         jsonb NOT NULL DEFAULT '{}'::jsonb,
  priority        int NOT NULL DEFAULT 0,
  status          text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'running', 'completed')),
  run_at          timestamptz NOT NULL DEFAULT now(),
  attempts        int NOT NULL DEFAULT 0,
  max_attempts    int NOT NULL DEFAULT 5,
  idempotency_key text,
  locked_by       text,
  locked_until    timestamptz,
  last_error      text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  started_at      timestamptz,
  completed_at    timestamptz
);

-- Exactly-once enqueue: a second enqueue with the same (queue, idempotency_key)
-- hits this unique index and becomes a no-op (ON CONFLICT DO NOTHING).
CREATE UNIQUE INDEX IF NOT EXISTS jobq_jobs_idempotency_uq
  ON jobq_jobs (queue, idempotency_key)
  WHERE idempotency_key IS NOT NULL;

-- Claim path: pending jobs that are due, best priority first, FIFO within
-- a priority class.
CREATE INDEX IF NOT EXISTS jobq_jobs_claim_idx
  ON jobq_jobs (queue, priority DESC, run_at, seq)
  WHERE status = 'pending';

-- Lease-expiry path: running jobs whose lease may have lapsed.
CREATE INDEX IF NOT EXISTS jobq_jobs_lease_idx
  ON jobq_jobs (queue, locked_until)
  WHERE status = 'running';

-- Dead letter table: jobs that exhausted max_attempts are moved here so the
-- hot table stays small and failures are easy to inspect and replay.
CREATE TABLE IF NOT EXISTS jobq_dead_jobs (
  id              uuid PRIMARY KEY,
  queue           text NOT NULL,
  payload         jsonb NOT NULL,
  priority        int NOT NULL,
  attempts        int NOT NULL,
  max_attempts    int NOT NULL,
  idempotency_key text,
  last_error      text,
  created_at      timestamptz NOT NULL,
  failed_at       timestamptz NOT NULL DEFAULT now()
);
