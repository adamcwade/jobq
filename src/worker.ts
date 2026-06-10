import { EventEmitter } from "node:events";
import { hostname } from "node:os";
import { randomBytes } from "node:crypto";
import type { Db, DbClient } from "./db/types.js";
import { computeBackoffMs } from "./backoff.js";
import {
  LeaseLostError,
  type Job,
  type JobContext,
  type JobHandler,
  type WorkerOptions,
} from "./types.js";

const JOB_COLUMNS =
  "id, queue, payload, priority, status, attempts, max_attempts, idempotency_key, locked_by, last_error";

/**
 * Claim up to `limit` due jobs for `workerId`, in one atomic statement.
 *
 * This query is the heart of jobq. FOR UPDATE SKIP LOCKED is what makes a
 * pile of plain table rows behave like a queue:
 *
 *  - FOR UPDATE row-locks the candidate rows, so two workers that SELECT at
 *    the same instant cannot both claim the same job.
 *  - SKIP LOCKED tells Postgres "if someone else already locked a row, do
 *    not wait for it, just take the next one". Without it, every worker
 *    would queue up behind the first worker's row locks and the queue would
 *    serialize on one consumer. With it, N workers grab N disjoint jobs in
 *    parallel with zero coordination, no lock waits, and no deadlocks on the
 *    hot path.
 *
 * The CTE-select plus UPDATE runs as a single statement, so claiming is
 * atomic: a job goes from visible to leased in one step. The row lock exists
 * only for the duration of the statement; what keeps other workers away
 * afterwards is the lease (status = 'running' AND locked_until in the
 * future). A job whose lease has lapsed is claimable again, which is how a
 * crashed worker's jobs get taken over.
 */
async function claimJobs(
  db: Db,
  queue: string,
  workerId: string,
  limit: number,
  leaseMs: number,
): Promise<Job[]> {
  const res = await db.query<Job>(
    `WITH candidates AS (
       SELECT id FROM jobq_jobs
       WHERE queue = $1
         AND run_at <= now()
         AND (
           status = 'pending'
           OR (status = 'running' AND locked_until < now())
         )
       ORDER BY priority DESC, run_at ASC, seq ASC
       LIMIT $2
       FOR UPDATE SKIP LOCKED
     )
     UPDATE jobq_jobs j
     SET status = 'running',
         locked_by = $3,
         locked_until = now() + make_interval(secs => $4),
         attempts = j.attempts + 1,
         started_at = now()
     FROM candidates c
     WHERE j.id = c.id
     RETURNING ${JOB_COLUMNS.split(", ").map((col) => "j." + col).join(", ")}`,
    [queue, limit, workerId, leaseMs / 1000],
  );
  return res.rows;
}

export class Worker extends EventEmitter {
  readonly workerId: string;
  private readonly db: Db;
  private readonly queue: string;
  private readonly handler: JobHandler<never>;
  private readonly concurrency: number;
  private readonly pollIntervalMs: number;
  private readonly leaseMs: number;
  private readonly heartbeatMs: number;
  private readonly backoff: WorkerOptions["backoff"];

  private running = false;
  private loopPromise: Promise<void> | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private readonly inflight = new Map<string, { job: Job; leaseLost: boolean }>();
  private wake: (() => void) | null = null;

  constructor(db: Db, queue: string, handler: JobHandler<never>, opts: WorkerOptions = {}) {
    super();
    this.db = db;
    this.queue = queue;
    this.handler = handler;
    this.concurrency = opts.concurrency ?? 1;
    this.pollIntervalMs = opts.pollIntervalMs ?? 500;
    this.leaseMs = opts.leaseMs ?? 30_000;
    this.heartbeatMs = opts.heartbeatMs ?? Math.max(250, Math.floor(this.leaseMs / 3));
    this.backoff = opts.backoff;
    this.workerId =
      opts.workerId ?? `${hostname()}:${process.pid}:${randomBytes(3).toString("hex")}`;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.heartbeatTimer = setInterval(() => {
      this.heartbeat().catch((err: Error) => this.emit("error", err));
    }, this.heartbeatMs);
    // Do not let the heartbeat keep the process alive on its own.
    this.heartbeatTimer.unref?.();
    this.loopPromise = this.loop();
  }

  /**
   * Graceful shutdown: stop claiming, let in-flight handlers finish, then
   * resolve. Jobs still running when the process is hard-killed are simply
   * re-delivered after their lease expires; that is the at-least-once story.
   */
  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.wake?.();
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
    await this.loopPromise;
    this.emit("worker:stopped");
  }

  private async loop(): Promise<void> {
    const active = new Set<Promise<void>>();
    while (this.running) {
      const capacity = this.concurrency - active.size;
      let claimed: Job[] = [];
      if (capacity > 0) {
        try {
          claimed = await claimJobs(this.db, this.queue, this.workerId, capacity, this.leaseMs);
        } catch (err) {
          this.emit("error", err as Error);
        }
        this.emit("worker:poll", claimed.length);
      }
      for (const job of claimed) {
        const p = this.handle(job).finally(() => {
          active.delete(p);
          this.wake?.();
        });
        active.add(p);
      }
      if (claimed.length === 0 || active.size >= this.concurrency) {
        await this.sleep(this.pollIntervalMs);
      }
    }
    await Promise.allSettled(active);
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const t = setTimeout(() => {
        this.wake = null;
        resolve();
      }, ms);
      this.wake = () => {
        clearTimeout(t);
        this.wake = null;
        resolve();
      };
    });
  }

  /** Extend leases for every in-flight job in one statement. */
  private async heartbeat(): Promise<void> {
    if (this.inflight.size === 0) return;
    const entries = [...this.inflight.values()].filter((e) => !e.leaseLost);
    if (entries.length === 0) return;
    const ids = entries.map((e) => e.job.id);
    const res = await this.db.query<{ id: string }>(
      `UPDATE jobq_jobs
       SET locked_until = now() + make_interval(secs => $1)
       WHERE id = ANY($2::uuid[]) AND locked_by = $3 AND status = 'running'
       RETURNING id`,
      [this.leaseMs / 1000, ids, this.workerId],
    );
    const renewed = new Set(res.rows.map((r) => r.id));
    for (const entry of entries) {
      // The job may have finished (or been rescheduled for retry) while the
      // UPDATE was in flight; that is not a lost lease.
      if (!this.inflight.has(entry.job.id)) continue;
      if (!renewed.has(entry.job.id)) {
        // Someone else holds this job now (our lease lapsed, e.g. after an
        // event-loop stall). Flag it so completion paths refuse to commit.
        entry.leaseLost = true;
        this.emit("job:lease-lost", entry.job);
      }
    }
  }

  private makeContext(job: Job, entry: { job: Job; leaseLost: boolean }): JobContext & {
    completedInTx: boolean;
  } {
    const worker = this;
    const ctx = {
      workerId: this.workerId,
      completedInTx: false,
      leaseLost: () => entry.leaseLost,
      async touch(): Promise<void> {
        const res = await worker.db.query(
          `UPDATE jobq_jobs
           SET locked_until = now() + make_interval(secs => $1)
           WHERE id = $2 AND locked_by = $3 AND status = 'running'`,
          [worker.leaseMs / 1000, job.id, worker.workerId],
        );
        if (res.rowCount === 0) entry.leaseLost = true;
      },
      /**
       * Exactly-once effects for same-database work. The handler's writes
       * and the "mark job completed" UPDATE commit atomically. The UPDATE
       * is guarded by locked_by = workerId AND status = 'running': if a
       * slow worker lost its lease and the job was claimed (or even already
       * completed) by someone else, zero rows match, we ROLLBACK, and the
       * handler's writes vanish. Either this transaction owns the job and
       * commits everything, or it owns nothing and commits nothing.
       */
      async withJobTransaction<T>(fn: (client: DbClient) => Promise<T>): Promise<T> {
        const client = await worker.db.connect();
        try {
          await client.query("BEGIN");
          const result = await fn(client);
          const done = await client.query(
            `UPDATE jobq_jobs
             SET status = 'completed', completed_at = now(), locked_until = NULL
             WHERE id = $1 AND locked_by = $2 AND status = 'running'
             RETURNING id`,
            [job.id, worker.workerId],
          );
          if (done.rows.length === 0) {
            await client.query("ROLLBACK");
            entry.leaseLost = true;
            throw new LeaseLostError(job.id);
          }
          await client.query("COMMIT");
          ctx.completedInTx = true;
          return result;
        } catch (err) {
          if (!(err instanceof LeaseLostError)) {
            try {
              await client.query("ROLLBACK");
            } catch {
              /* connection may be unusable; release below */
            }
          }
          throw err;
        } finally {
          client.release();
        }
      },
    };
    return ctx;
  }

  private async handle(job: Job): Promise<void> {
    const entry = { job, leaseLost: false };
    this.inflight.set(job.id, entry);
    const ctx = this.makeContext(job, entry);
    const startedAt = Date.now();
    this.emit("job:start", job);
    try {
      await this.handler(job as never, ctx);
      if (!ctx.completedInTx) {
        const res = await this.db.query(
          `UPDATE jobq_jobs
           SET status = 'completed', completed_at = now(), locked_until = NULL
           WHERE id = $1 AND locked_by = $2 AND status = 'running'`,
          [job.id, this.workerId],
        );
        if (res.rowCount === 0) {
          // Lease was taken over while we worked; the other worker owns the
          // outcome. Our handler ran, but without withJobTransaction there
          // is nothing to undo; this is the documented at-least-once case.
          this.emit("job:lease-lost", job);
          return;
        }
      }
      this.emit("job:complete", job, Date.now() - startedAt);
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      if (error instanceof LeaseLostError) {
        this.emit("job:lease-lost", job);
        return; // the job belongs to another worker now; touch nothing
      }
      await this.failJob(job, error).catch((e: Error) => this.emit("error", e));
    } finally {
      this.inflight.delete(job.id);
    }
  }

  private async failJob(job: Job, error: Error): Promise<void> {
    const message = String(error.stack ?? error.message).slice(0, 4000);
    if (job.attempts >= job.max_attempts) {
      // Exhausted: move to the dead letter table, atomically with removal
      // from the hot table. Guarded by locked_by so a takeover cannot cause
      // a double dead-letter.
      const client = await this.db.connect();
      try {
        await client.query("BEGIN");
        const moved = await client.query(
          `INSERT INTO jobq_dead_jobs
             (id, queue, payload, priority, attempts, max_attempts, idempotency_key, last_error, created_at)
           SELECT id, queue, payload, priority, attempts, max_attempts, idempotency_key, $3, created_at
           FROM jobq_jobs
           WHERE id = $1 AND locked_by = $2 AND status = 'running'
           RETURNING id`,
          [job.id, this.workerId, message],
        );
        if (moved.rows.length > 0) {
          await client.query(`DELETE FROM jobq_jobs WHERE id = $1`, [job.id]);
          await client.query("COMMIT");
          this.emit("job:dead", job, error);
        } else {
          await client.query("ROLLBACK");
          this.emit("job:lease-lost", job);
        }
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
      return;
    }

    const delayMs = computeBackoffMs(job.attempts, this.backoff);
    const res = await this.db.query(
      `UPDATE jobq_jobs
       SET status = 'pending',
           run_at = now() + make_interval(secs => $1),
           locked_by = NULL,
           locked_until = NULL,
           last_error = $2
       WHERE id = $3 AND locked_by = $4 AND status = 'running'`,
      [delayMs / 1000, message, job.id, this.workerId],
    );
    if (res.rowCount === 0) {
      this.emit("job:lease-lost", job);
    } else {
      this.emit("job:retry", job, error, delayMs);
    }
  }
}

export { claimJobs };
