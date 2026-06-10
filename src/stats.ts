import type { Db } from "./db/types.js";

export interface QueueStats {
  queue: string;
  pending: number;
  running: number;
  completed: number;
  dead: number;
  /** Age in seconds of the oldest job that is due but not yet claimed. */
  oldestPendingAgeSeconds: number | null;
}

/**
 * Queue depth and age metrics, suitable for scraping into a metrics system.
 * Depth (pending) tells you whether workers keep up; age of the oldest due
 * job is the better paging signal because it directly measures latency.
 */
export async function getStats(db: Db): Promise<QueueStats[]> {
  const res = await db.query<{
    queue: string;
    pending: number | string;
    running: number | string;
    completed: number | string;
    dead: number | string;
    oldest_pending_age: number | string | null;
  }>(
    `WITH live AS (
       SELECT queue,
              count(*) FILTER (WHERE status = 'pending')::int AS pending,
              count(*) FILTER (WHERE status = 'running')::int AS running,
              count(*) FILTER (WHERE status = 'completed')::int AS completed,
              extract(epoch FROM now() - min(run_at)
                FILTER (WHERE status = 'pending' AND run_at <= now()))::float AS oldest_pending_age
       FROM jobq_jobs
       GROUP BY queue
     ),
     dead AS (
       SELECT queue, count(*)::int AS dead FROM jobq_dead_jobs GROUP BY queue
     )
     SELECT COALESCE(live.queue, dead.queue) AS queue,
            COALESCE(live.pending, 0) AS pending,
            COALESCE(live.running, 0) AS running,
            COALESCE(live.completed, 0) AS completed,
            COALESCE(dead.dead, 0) AS dead,
            live.oldest_pending_age
     FROM live FULL OUTER JOIN dead ON live.queue = dead.queue
     ORDER BY 1`,
  );
  return res.rows.map((r) => ({
    queue: r.queue,
    pending: Number(r.pending),
    running: Number(r.running),
    completed: Number(r.completed),
    dead: Number(r.dead),
    oldestPendingAgeSeconds: r.oldest_pending_age === null ? null : Number(r.oldest_pending_age),
  }));
}

/** Delete completed jobs older than `olderThanMs` (housekeeping). */
export async function purgeCompleted(db: Db, olderThanMs: number): Promise<number> {
  const res = await db.query(
    `DELETE FROM jobq_jobs
     WHERE status = 'completed' AND completed_at < now() - make_interval(secs => $1)`,
    [olderThanMs / 1000],
  );
  return res.rowCount;
}

/** Move a dead-lettered job back to its queue with a fresh attempt budget. */
export async function retryDeadJob(db: Db, id: string): Promise<boolean> {
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    const moved = await client.query<{ id: string }>(
      `INSERT INTO jobq_jobs
         (id, queue, payload, priority, max_attempts, idempotency_key, created_at, status, run_at)
       SELECT id, queue, payload, priority, max_attempts, idempotency_key, created_at, 'pending', now()
       FROM jobq_dead_jobs WHERE id = $1
       RETURNING id`,
      [id],
    );
    if (moved.rows.length === 0) {
      await client.query("ROLLBACK");
      return false;
    }
    await client.query(`DELETE FROM jobq_dead_jobs WHERE id = $1`, [id]);
    await client.query("COMMIT");
    return true;
  } catch (err) {
    try {
      await client.query("ROLLBACK");
    } catch {
      /* ignore */
    }
    throw err;
  } finally {
    client.release();
  }
}
