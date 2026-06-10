import type { DbClient } from "./db/types.js";

/** A claimed job as handed to a handler. */
export interface Job<P = unknown> {
  id: string;
  queue: string;
  payload: P;
  priority: number;
  status: string;
  attempts: number;
  max_attempts: number;
  idempotency_key: string | null;
  locked_by: string | null;
  last_error: string | null;
}

export interface EnqueueOptions {
  /** Higher runs first. Default 0. */
  priority?: number;
  /** Delay execution by this many milliseconds from now. */
  delayMs?: number;
  /** Absolute earliest execution time. Wins over delayMs if both set. */
  runAt?: Date;
  /**
   * Unique key per (queue, key). Enqueueing the same key twice is a no-op:
   * this is the exactly-once-enqueue guarantee.
   */
  idempotencyKey?: string;
  /** Deliveries before the job is dead-lettered. Default 5. */
  maxAttempts?: number;
}

export interface EnqueueResult {
  /** Job id, or null when an idempotency key deduplicated the enqueue. */
  id: string | null;
  /** True when this call inserted a new job. */
  inserted: boolean;
}

export interface BackoffOptions {
  /** First retry delay in milliseconds. Default 1000. */
  baseMs?: number;
  /** Upper bound on any retry delay. Default 60000. */
  maxMs?: number;
  /**
   * Jitter fraction in [0, 1]. The delay is scaled by a random factor in
   * [1 - jitter, 1]. Default 0.5. Jitter spreads retry storms out so a
   * thundering herd of failures does not re-arrive in lockstep.
   */
  jitter?: number;
}

export interface WorkerOptions {
  /** Max jobs this worker processes concurrently. Default 1. */
  concurrency?: number;
  /** Sleep between empty polls, milliseconds. Default 500. */
  pollIntervalMs?: number;
  /**
   * Lease duration (visibility timeout). A claimed job is invisible to other
   * workers until locked_until; if this worker dies, the job becomes
   * claimable again after the lease lapses. Default 30000.
   */
  leaseMs?: number;
  /** How often the heartbeat extends leases for in-flight jobs. Default leaseMs / 3. */
  heartbeatMs?: number;
  /** Retry backoff configuration. */
  backoff?: BackoffOptions;
  /** Stable identifier for this worker; defaults to host:pid:random. */
  workerId?: string;
}

/** Context passed to a job handler alongside the job. */
export interface JobContext {
  workerId: string;
  /**
   * Run handler work and job completion in ONE database transaction.
   * If the function throws, nothing is committed and the job retries.
   * If the worker lost its lease (another worker took the job over), the
   * transaction rolls back and LeaseLostError is thrown, so a stale worker
   * can never commit a duplicate effect through this API.
   */
  withJobTransaction<T>(fn: (client: DbClient) => Promise<T>): Promise<T>;
  /** True once the heartbeat discovers this job's lease was taken over. */
  leaseLost(): boolean;
  /** Manually extend the lease (the heartbeat normally does this for you). */
  touch(): Promise<void>;
}

export type JobHandler<P = unknown> = (job: Job<P>, ctx: JobContext) => Promise<void>;

/** Thrown when a worker tries to complete a job whose lease it no longer holds. */
export class LeaseLostError extends Error {
  constructor(jobId: string) {
    super(`lease lost for job ${jobId}: another worker has claimed it`);
    this.name = "LeaseLostError";
  }
}

export interface WorkerEvents {
  "job:start": (job: Job) => void;
  "job:complete": (job: Job, durationMs: number) => void;
  "job:retry": (job: Job, error: Error, nextRunInMs: number) => void;
  "job:dead": (job: Job, error: Error) => void;
  "job:lease-lost": (job: Job) => void;
  "worker:poll": (claimed: number) => void;
  "worker:stopped": () => void;
  error: (error: Error) => void;
}
