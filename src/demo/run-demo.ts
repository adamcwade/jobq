/**
 * jobq demo: proves the exactly-once-effect story end to end.
 *
 *   1. Migrate the schema and create a demo_effects table. demo_effects has
 *      NO unique constraint: nothing in the schema prevents duplicates, so
 *      a duplicate row would be visible proof of a double-processed job.
 *   2. Start 3 worker processes (child_process.fork).
 *   3. Enqueue 200 jobs (220 enqueue calls: 20 are idempotency-key
 *      duplicates that must dedupe). ~30% of jobs synthetically fail on
 *      their first deliveries to exercise retries.
 *   4. SIGKILL one worker mid-run while it holds leases, and watch the
 *      survivors take its jobs over after lease expiry.
 *   5. Report: every one of the 200 jobs produced exactly one effect row.
 *
 * Backend: DATABASE_URL if set (real Postgres, e.g. via docker-compose);
 * otherwise embedded PGlite served to the worker processes over IPC.
 */
import { fork, type ChildProcess } from "node:child_process";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { migrate } from "../migrate.js";
import { enqueue } from "../enqueue.js";
import { getStats } from "../stats.js";
import { createPgDriver } from "../db/pg.js";
import { createPgliteDriver } from "../db/pglite.js";
import { hostDbForChild } from "./ipc.js";
import type { Db } from "../db/types.js";

const here = dirname(fileURLToPath(import.meta.url));
const CHILD_MODULE = join(here, "worker-child.js");
const TOTAL_JOBS = 200;
const DUPLICATE_ENQUEUES = 20;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function main(): Promise<void> {
  const usingPg = Boolean(process.env.DATABASE_URL);
  const db: Db = usingPg
    ? createPgDriver(process.env.DATABASE_URL!, 10)
    : createPgliteDriver(); // in-memory

  console.log("jobq demo");
  console.log(`backend: ${usingPg ? "postgres (DATABASE_URL)" : "embedded pglite, shared with worker processes over IPC"}`);
  console.log("");

  console.log("== setup ==");
  const applied = await migrate(db);
  console.log(`migrations applied: ${applied.length > 0 ? applied.join(", ") : "(already up to date)"}`);
  await db.exec(`
    DROP TABLE IF EXISTS demo_effects;
    CREATE TABLE demo_effects (
      job_n int NOT NULL,
      worker_id text NOT NULL,
      processed_at timestamptz NOT NULL DEFAULT now()
    );
    DELETE FROM jobq_jobs WHERE queue = 'demo';
    DELETE FROM jobq_dead_jobs WHERE queue = 'demo';
    DELETE FROM jobq_processed WHERE key LIKE 'demo-effect:%';
  `);
  console.log("demo_effects table created (note: NO unique constraint, duplicates would show)");
  console.log("");

  console.log("== starting 3 worker processes ==");
  const children = new Map<string, ChildProcess>();
  const startWorker = async (name: string): Promise<ChildProcess> => {
    const child = fork(CHILD_MODULE, [], {
      env: { ...process.env, JOBQ_WORKER_NAME: name },
    });
    if (!usingPg) hostDbForChild(db, child);
    children.set(name, child);
    await new Promise<void>((resolve) => {
      child.on("message", (msg: unknown) => {
        if ((msg as { demoReady?: boolean })?.demoReady) resolve();
      });
    });
    return child;
  };
  await startWorker("worker-1");
  await startWorker("worker-2");
  await startWorker("worker-3");
  console.log("");

  console.log(`== producing ${TOTAL_JOBS} jobs (${TOTAL_JOBS + DUPLICATE_ENQUEUES} enqueue calls, ${DUPLICATE_ENQUEUES} are idempotency-key duplicates) ==`);
  let inserted = 0;
  let deduped = 0;
  for (let n = 0; n < TOTAL_JOBS; n++) {
    // ~20% fail once, ~10% fail twice, the rest succeed first time.
    const failFirst = n % 10 === 7 ? 2 : n % 5 === 3 ? 1 : 0;
    // A few slow jobs so the killed worker dies holding leases.
    const slowMs = n % 25 === 0 ? 1200 : undefined;
    const res = await enqueue(
      db,
      "demo",
      { n, failFirst, ...(slowMs ? { slowMs } : {}) },
      { idempotencyKey: `demo:${n}`, maxAttempts: 8, priority: n % 3 },
    );
    if (res.inserted) inserted += 1;
  }
  // Producer "retries": the same idempotency keys again. Must all dedupe.
  for (let n = 0; n < DUPLICATE_ENQUEUES; n++) {
    const res = await enqueue(db, "demo", { n, failFirst: 0 }, { idempotencyKey: `demo:${n}` });
    if (!res.inserted) deduped += 1;
  }
  console.log(`enqueue calls: ${TOTAL_JOBS + DUPLICATE_ENQUEUES}, jobs created: ${inserted}, deduplicated no-ops: ${deduped}`);
  console.log("");

  // Wait until the run is well underway, then kill a worker without warning.
  const effectsCount = async (): Promise<number> => {
    const r = await db.query<{ c: number | string }>(`SELECT count(*)::int AS c FROM demo_effects`);
    return Number(r.rows[0]?.c ?? 0);
  };
  while ((await effectsCount()) < 60) await sleep(100);

  const held = await db.query<{ c: number | string }>(
    `SELECT count(*)::int AS c FROM jobq_jobs WHERE status = 'running' AND locked_by = 'worker-2'`,
  );
  const heldCount = Number(held.rows[0]?.c ?? 0);
  console.log(`== chaos: SIGKILL worker-2 while it holds ${heldCount} leased job(s) ==`);
  children.get("worker-2")!.kill("SIGKILL");
  console.log("worker-2 killed. its leases expire in <= 3000ms, survivors will take the jobs over");
  console.log("");

  // Wait for the queue to drain (no pending or running jobs left).
  for (;;) {
    const stats = await getStats(db);
    const demo = stats.find((s) => s.queue === "demo");
    if (demo && demo.pending === 0 && demo.running === 0) break;
    await sleep(200);
  }
  // Give any final commits a moment to land, then snapshot.
  await sleep(300);

  console.log("== final report ==");
  const stats = (await getStats(db)).find((s) => s.queue === "demo")!;
  const effects = await db.query<{ total: number | string; distinct: number | string }>(
    `SELECT count(*)::int AS total, count(DISTINCT job_n)::int AS distinct FROM demo_effects`,
  );
  const deliveries = await db.query<{ d: number | string }>(
    `SELECT COALESCE(sum(attempts), 0)::int AS d FROM jobq_jobs WHERE queue = 'demo' AND status = 'completed'`,
  );
  const takenOver = await db.query<{ c: number | string }>(
    `SELECT count(*)::int AS c
     FROM jobq_jobs
     WHERE queue = 'demo' AND status = 'completed' AND locked_by <> 'worker-2' AND attempts > 1`,
  );
  const byWorker = await db.query<{ worker_id: string; c: number | string }>(
    `SELECT worker_id, count(*)::int AS c FROM demo_effects GROUP BY worker_id ORDER BY worker_id`,
  );

  const total = Number(effects.rows[0]!.total);
  const distinct = Number(effects.rows[0]!.distinct);
  console.log(`jobs enqueued (unique):        ${inserted}`);
  console.log(`duplicate enqueues deduped:    ${deduped}`);
  console.log(`jobs completed:                ${stats.completed}`);
  console.log(`jobs dead-lettered:            ${stats.dead}`);
  console.log(`total deliveries (attempts):   ${Number(deliveries.rows[0]!.d)}  <- at-least-once: retries + takeovers redeliver`);
  console.log(`jobs redelivered at least once: ${Number(takenOver.rows[0]!.c)} (includes worker-2 takeovers and synthetic-failure retries)`);
  console.log(`effect rows written:           ${total}`);
  console.log(`distinct jobs with an effect:  ${distinct}`);
  for (const row of byWorker.rows) {
    console.log(`  effects by ${row.worker_id}: ${Number(row.c)}`);
  }
  const pass = total === TOTAL_JOBS && distinct === TOTAL_JOBS && stats.completed === TOTAL_JOBS && stats.dead === 0;
  console.log("");
  if (pass) {
    console.log(`VERDICT: PASS. ${TOTAL_JOBS} jobs -> ${total} effect rows, ${distinct} distinct, 0 duplicates, 0 lost.`);
    console.log("delivery was at-least-once (see deliveries > jobs), but every job's EFFECT happened exactly once.");
  } else {
    console.log("VERDICT: FAIL. effect rows do not match jobs:");
    console.log(JSON.stringify({ total, distinct, stats }, null, 2));
  }

  console.log("");
  console.log("== graceful shutdown of remaining workers ==");
  for (const [name, child] of children) {
    if (name === "worker-2") continue;
    child.send({ demoShutdown: true });
    await new Promise<void>((resolve) => child.once("exit", () => resolve()));
  }
  await db.close();
  process.exit(pass ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
