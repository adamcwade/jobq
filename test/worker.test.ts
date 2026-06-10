import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { createTestDb, waitFor } from "./helpers.js";
import { enqueue } from "../src/enqueue.js";
import { Worker } from "../src/worker.js";
import { markProcessedOnce } from "../src/ledger.js";
import { getStats, retryDeadJob } from "../src/stats.js";
import type { Db } from "../src/db/types.js";
import type { Job } from "../src/types.js";

let db: Db;
const workers: Worker[] = [];

beforeEach(async () => {
  db = await createTestDb();
});
afterEach(async () => {
  await Promise.all(workers.map((w) => w.stop()));
  workers.length = 0;
  await db.close();
});

function makeWorker(
  queue: string,
  handler: ConstructorParameters<typeof Worker>[2],
  opts: ConstructorParameters<typeof Worker>[3] = {},
): Worker {
  const w = new Worker(db, queue, handler, {
    pollIntervalMs: 20,
    leaseMs: 5000,
    backoff: { baseMs: 20, maxMs: 100, jitter: 0 },
    ...opts,
  });
  workers.push(w);
  return w;
}

describe("Worker", () => {
  it("two competing workers process every job exactly once", async () => {
    for (let i = 0; i < 40; i++) await enqueue(db, "q", { i });

    const seen: Array<{ worker: string; i: number }> = [];
    const handler = (worker: string) => async (job: Job) => {
      seen.push({ worker, i: (job.payload as { i: number }).i });
      await new Promise((r) => setTimeout(r, 3));
    };
    const a = makeWorker("q", handler("a") as never, { workerId: "a", concurrency: 3 });
    const b = makeWorker("q", handler("b") as never, { workerId: "b", concurrency: 3 });
    a.start();
    b.start();

    await waitFor(async () => {
      const s = (await getStats(db)).find((x) => x.queue === "q");
      return s?.completed === 40;
    });

    expect(seen.length).toBe(40);
    expect(new Set(seen.map((s) => s.i)).size).toBe(40); // no double-processing
    expect(seen.some((s) => s.worker === "a")).toBe(true);
    expect(seen.some((s) => s.worker === "b")).toBe(true);
  });

  it("failed jobs retry with exponential backoff scheduling", async () => {
    const { id } = await enqueue(db, "q", {}, { maxAttempts: 5 });
    const retryDelays: number[] = [];
    let succeedAfter = 3;

    const w = makeWorker(
      "q",
      (async (job: Job) => {
        if (job.attempts <= succeedAfter) throw new Error("boom");
      }) as never,
      { backoff: { baseMs: 40, maxMs: 10_000, jitter: 0 } },
    );
    w.on("job:retry", (_job, _err, nextRunInMs) => retryDelays.push(nextRunInMs));
    w.start();

    await waitFor(async () => {
      const r = await db.query(`SELECT status FROM jobq_jobs WHERE id = $1`, [id]);
      return r.rows[0]?.status === "completed";
    });

    // attempts 1, 2, 3 failed; deterministic (jitter 0) doubling: 40, 80, 160.
    expect(retryDelays).toEqual([40, 80, 160]);
    const final = await db.query(`SELECT attempts FROM jobq_jobs WHERE id = $1`, [id]);
    expect(final.rows[0]!.attempts).toBe(4);
  });

  it("a failed job is rescheduled in the future, not immediately claimable", async () => {
    await enqueue(db, "q", {});
    let failures = 0;
    const w = makeWorker(
      "q",
      (async () => {
        failures += 1;
        throw new Error("always fails for this test");
      }) as never,
      { backoff: { baseMs: 5000, maxMs: 5000, jitter: 0 } },
    );
    w.start();
    await waitFor(() => failures >= 1);
    await w.stop();

    const row = await db.query<{ status: string; due: boolean }>(
      `SELECT status, run_at <= now() AS due FROM jobq_jobs`,
    );
    expect(row.rows[0]!.status).toBe("pending");
    expect(row.rows[0]!.due).toBe(false); // scheduled ~5s out
    expect(failures).toBe(1);
  });

  it("dead-letters after max attempts, and retry-dead resurrects", async () => {
    const { id } = await enqueue(db, "q", { doomed: true }, { maxAttempts: 2 });
    const w = makeWorker("q", (async () => {
      throw new Error("permanent failure");
    }) as never);
    const deadEvents: Job[] = [];
    w.on("job:dead", (job) => deadEvents.push(job));
    w.start();

    await waitFor(async () => {
      const r = await db.query(`SELECT 1 FROM jobq_dead_jobs WHERE id = $1`, [id]);
      return r.rows.length > 0;
    });
    await w.stop();

    expect(deadEvents.length).toBe(1);
    const dead = await db.query(`SELECT * FROM jobq_dead_jobs WHERE id = $1`, [id]);
    expect(dead.rows[0]).toMatchObject({ queue: "q", attempts: 2, max_attempts: 2 });
    expect(String(dead.rows[0]!.last_error)).toContain("permanent failure");
    const live = await db.query(`SELECT 1 FROM jobq_jobs WHERE id = $1`, [id]);
    expect(live.rows.length).toBe(0);

    // Resurrect it.
    expect(await retryDeadJob(db, id!)).toBe(true);
    const back = await db.query(`SELECT status, attempts FROM jobq_jobs WHERE id = $1`, [id]);
    expect(back.rows[0]).toMatchObject({ status: "pending", attempts: 0 });
    expect((await db.query(`SELECT 1 FROM jobq_dead_jobs WHERE id = $1`, [id])).rows.length).toBe(0);
  });

  it("withJobTransaction commits handler writes and completion atomically", async () => {
    const { id } = await enqueue(db, "q", { v: 42 });
    const w = makeWorker("q", (async (job: Job, ctx) => {
      await ctx.withJobTransaction(async (tx) => {
        await tx.query(`INSERT INTO test_effects (key) VALUES ($1)`, [`effect:${job.id}`]);
      });
    }) as never);
    w.start();

    await waitFor(async () => {
      const r = await db.query(`SELECT status FROM jobq_jobs WHERE id = $1`, [id]);
      return r.rows[0]?.status === "completed";
    });
    const effects = await db.query(`SELECT * FROM test_effects`);
    expect(effects.rows.length).toBe(1);
    expect(effects.rows[0]!.key).toBe(`effect:${id}`);
  });

  it("withJobTransaction rolls back handler writes when the handler throws", async () => {
    const { id } = await enqueue(db, "q", {}, { maxAttempts: 5 });
    const w = makeWorker("q", (async (job: Job, ctx) => {
      await ctx.withJobTransaction(async (tx) => {
        await tx.query(`INSERT INTO test_effects (key) VALUES ($1)`, [`half-done:${job.id}`]);
        if (job.attempts === 1) throw new Error("crash mid-transaction");
        // Second delivery succeeds and commits.
      });
    }) as never);
    w.start();

    await waitFor(async () => {
      const r = await db.query(`SELECT status FROM jobq_jobs WHERE id = $1`, [id]);
      return r.rows[0]?.status === "completed";
    });

    // First delivery's insert was rolled back: exactly one effect row total.
    const effects = await db.query(`SELECT * FROM test_effects`);
    expect(effects.rows.length).toBe(1);
    const job = await db.query(`SELECT attempts FROM jobq_jobs WHERE id = $1`, [id]);
    expect(job.rows[0]!.attempts).toBe(2);
  });

  it("graceful stop waits for in-flight jobs", async () => {
    await enqueue(db, "q", {});
    let finished = false;
    const w = makeWorker("q", (async () => {
      await new Promise((r) => setTimeout(r, 300));
      finished = true;
    }) as never);
    w.start();
    await waitFor(async () => {
      const s = (await getStats(db)).find((x) => x.queue === "q");
      return (s?.running ?? 0) > 0;
    });
    await w.stop(); // must block until the handler finishes
    expect(finished).toBe(true);
    const s = (await getStats(db)).find((x) => x.queue === "q");
    expect(s?.completed).toBe(1);
  });
});

describe("processed-jobs ledger", () => {
  it("markProcessedOnce admits a key exactly once", async () => {
    expect(await markProcessedOnce(db, "k1")).toBe(true);
    expect(await markProcessedOnce(db, "k1")).toBe(false);
    expect(await markProcessedOnce(db, "k2")).toBe(true);
  });

  it("guards duplicate deliveries inside withJobTransaction", async () => {
    // Simulate the redelivery pattern: two sequential deliveries of the same
    // logical job both run the guarded effect block.
    const deliver = async (key: string) => {
      const client = await db.connect();
      try {
        await client.query("BEGIN");
        const first = await markProcessedOnce(client, key);
        if (first) await client.query(`INSERT INTO test_effects (key) VALUES ($1)`, [key]);
        await client.query("COMMIT");
      } finally {
        client.release();
      }
    };
    await deliver("job-9");
    await deliver("job-9"); // duplicate delivery
    const effects = await db.query(`SELECT * FROM test_effects WHERE key = 'job-9'`);
    expect(effects.rows.length).toBe(1);
  });
});
