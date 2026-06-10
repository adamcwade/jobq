-- Processed-jobs ledger.
--
-- Delivery is at-least-once: a job handler can run more than once (lease
-- takeover, crash after work but before ack). For side effects that live in
-- the same Postgres database, withJobTransaction already gives exactly-once
-- effects. For external side effects (send an email, charge a card), insert
-- into this ledger first, inside the job transaction, keyed by something
-- stable (job id, or a business key). The unique primary key makes the second
-- delivery a detectable duplicate, so the effect is skipped.

CREATE TABLE IF NOT EXISTS jobq_processed (
  key          text PRIMARY KEY,
  processed_at timestamptz NOT NULL DEFAULT now()
);
