import type { Db } from "./db/types.js";
import { enqueue } from "./enqueue.js";
import { Worker } from "./worker.js";
import { migrate } from "./migrate.js";
import { getStats, purgeCompleted, retryDeadJob, type QueueStats } from "./stats.js";
import type { EnqueueOptions, EnqueueResult, JobHandler, WorkerOptions } from "./types.js";

/** Ergonomic facade binding a Db to the library functions. */
export class JobQueue {
  constructor(readonly db: Db) {}

  /** Apply schema migrations (idempotent). */
  migrate(dir?: string): Promise<string[]> {
    return migrate(this.db, dir);
  }

  enqueue(queue: string, payload: unknown, opts?: EnqueueOptions): Promise<EnqueueResult> {
    return enqueue(this.db, queue, payload, opts);
  }

  /** Create a worker for `queue`. Call worker.start() to begin polling. */
  worker<P = unknown>(queue: string, handler: JobHandler<P>, opts?: WorkerOptions): Worker {
    return new Worker(this.db, queue, handler as JobHandler<never>, opts);
  }

  stats(): Promise<QueueStats[]> {
    return getStats(this.db);
  }

  purgeCompleted(olderThanMs: number): Promise<number> {
    return purgeCompleted(this.db, olderThanMs);
  }

  retryDead(id: string): Promise<boolean> {
    return retryDeadJob(this.db, id);
  }

  close(): Promise<void> {
    return this.db.close();
  }
}
