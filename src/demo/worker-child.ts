/**
 * Demo worker process. Spawned by run-demo.ts; identical Worker code to
 * production, with the database transport chosen by environment:
 *   - DATABASE_URL set: connect straight to Postgres with the pg driver
 *   - otherwise: proxy SQL to the parent's PGlite over the IPC channel
 */
import { Worker } from "../worker.js";
import { markProcessedOnce } from "../ledger.js";
import { createPgDriver } from "../db/pg.js";
import { createIpcDriver } from "./ipc.js";
import type { Db } from "../db/types.js";

interface DemoPayload {
  n: number;
  failFirst: number; // number of leading deliveries that synthetically fail
  slowMs?: number;
}

const name = process.env.JOBQ_WORKER_NAME ?? `worker-${process.pid}`;
const log = (msg: string) => console.log(`  [${name}] ${msg}`);

const db: Db = process.env.DATABASE_URL
  ? createPgDriver(process.env.DATABASE_URL, 8)
  : createIpcDriver();

const worker = new Worker(
  db,
  "demo",
  async (job, ctx) => {
    const p = job.payload as DemoPayload;
    // Simulate work. Some jobs are slow enough that a killed worker will
    // still be "holding" them, which is what lease takeover is for.
    await new Promise((r) => setTimeout(r, p.slowMs ?? 15 + Math.floor(Math.random() * 50)));

    // Deterministic synthetic failures: the first `failFirst` deliveries of
    // this job throw, later deliveries succeed. Exercises retry + backoff.
    if (job.attempts <= p.failFirst) {
      throw new Error(`synthetic failure (delivery ${job.attempts}/${p.failFirst} planned failures)`);
    }

    // Exactly-once effect: the ledger guard and the effect insert commit in
    // the same transaction that marks the job completed. A duplicate
    // delivery either fails the completion guard (lease lost) or sees the
    // ledger key and skips the insert.
    await ctx.withJobTransaction(async (tx) => {
      const first = await markProcessedOnce(tx, `demo-effect:${p.n}`);
      if (!first) {
        log(`duplicate delivery of job n=${p.n} detected via ledger, effect skipped`);
        return;
      }
      await tx.query(`INSERT INTO demo_effects (job_n, worker_id) VALUES ($1, $2)`, [p.n, name]);
    });
  },
  {
    workerId: name,
    concurrency: 4,
    pollIntervalMs: 100,
    leaseMs: 3000,
    heartbeatMs: 1000,
    backoff: { baseMs: 300, maxMs: 1500, jitter: 0.5 },
  },
);

let completed = 0;
worker.on("job:complete", () => {
  completed += 1;
});
worker.on("job:retry", (job, err, delayMs) => {
  const p = job.payload as DemoPayload;
  log(`job n=${p.n} failed (attempt ${job.attempts}/${job.max_attempts}), retry in ${delayMs}ms: ${err.message.split("\n")[0]}`);
});
worker.on("job:dead", (job) => {
  const p = job.payload as DemoPayload;
  log(`job n=${p.n} dead-lettered after ${job.attempts} attempts`);
});
worker.on("job:lease-lost", (job) => {
  const p = job.payload as DemoPayload;
  log(`lease lost on job n=${p.n}, refusing to commit (another worker owns it)`);
});
worker.on("error", (err) => log(`worker error: ${err.message}`));

worker.start();
log(`started (pid ${process.pid}, concurrency 4, lease 3000ms)`);
process.send?.({ demoReady: true });

process.on("message", (msg: unknown) => {
  if ((msg as { demoShutdown?: boolean })?.demoShutdown) {
    void worker.stop().then(async () => {
      log(`graceful shutdown complete (${completed} jobs completed)`);
      await db.close();
      process.exit(0);
    });
  }
});
