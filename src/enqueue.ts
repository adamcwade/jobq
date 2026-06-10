import type { Db } from "./db/types.js";
import type { EnqueueOptions, EnqueueResult } from "./types.js";

/**
 * Enqueue a job.
 *
 * Exactly-once enqueue: when an idempotency key is provided, a partial unique
 * index on (queue, idempotency_key) makes the insert race-free. Two producers
 * (or one producer retrying after a network timeout) can call enqueue with
 * the same key; exactly one row is ever created. ON CONFLICT DO NOTHING means
 * the loser is a clean no-op rather than an error, which is what producer
 * retry loops want.
 */
export async function enqueue(
  db: Db,
  queue: string,
  payload: unknown,
  opts: EnqueueOptions = {},
): Promise<EnqueueResult> {
  if (!queue) throw new Error("queue name is required");
  const priority = opts.priority ?? 0;
  const maxAttempts = opts.maxAttempts ?? 5;
  if (maxAttempts < 1) throw new Error("maxAttempts must be >= 1");

  let runAtSql = "now()";
  const params: unknown[] = [
    queue,
    JSON.stringify(payload ?? {}),
    priority,
    maxAttempts,
    opts.idempotencyKey ?? null,
  ];
  if (opts.runAt) {
    params.push(opts.runAt.toISOString());
    runAtSql = `$${params.length}::timestamptz`;
  } else if (opts.delayMs && opts.delayMs > 0) {
    params.push(opts.delayMs / 1000);
    runAtSql = `now() + make_interval(secs => $${params.length})`;
  }

  const res = await db.query<{ id: string }>(
    `INSERT INTO jobq_jobs (queue, payload, priority, max_attempts, idempotency_key, run_at)
     VALUES ($1, $2::jsonb, $3, $4, $5, ${runAtSql})
     ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL
     DO NOTHING
     RETURNING id`,
    params,
  );

  const row = res.rows[0];
  if (row) return { id: row.id, inserted: true };
  return { id: null, inserted: false };
}
