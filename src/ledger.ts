import type { DbClient, Db } from "./db/types.js";

/**
 * Processed-jobs ledger: idempotency for EXTERNAL side effects.
 *
 * withJobTransaction makes same-database effects exactly-once, but an email
 * or an HTTP call cannot be rolled back. The pattern:
 *
 *   await ctx.withJobTransaction(async (tx) => {
 *     const first = await markProcessedOnce(tx, `charge:${job.payload.orderId}`);
 *     if (!first) return;            // duplicate delivery, skip the effect
 *     await chargeCard(...);          // the external effect
 *   });
 *
 * Recording the key INSIDE the job transaction means the ledger entry and
 * the job completion commit together. A redelivered job sees the key and
 * skips. The remaining hole is fundamental (see DESIGN.md): if the process
 * dies between chargeCard succeeding and COMMIT, the charge happens twice
 * unless the external system itself accepts an idempotency key. The ledger
 * shrinks the duplicate window to that one crash point; it cannot close it.
 */
export async function markProcessedOnce(client: DbClient | Db, key: string): Promise<boolean> {
  const res = await client.query<{ key: string }>(
    `INSERT INTO jobq_processed (key) VALUES ($1)
     ON CONFLICT (key) DO NOTHING
     RETURNING key`,
    [key],
  );
  return res.rows.length > 0;
}

/** True if `key` has already been recorded as processed. */
export async function wasProcessed(client: DbClient | Db, key: string): Promise<boolean> {
  const res = await client.query(`SELECT 1 FROM jobq_processed WHERE key = $1`, [key]);
  return res.rows.length > 0;
}
