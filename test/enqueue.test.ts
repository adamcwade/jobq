import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { createTestDb } from "./helpers.js";
import { enqueue } from "../src/enqueue.js";
import { claimJobs } from "../src/worker.js";
import type { Db } from "../src/db/types.js";

let db: Db;
beforeEach(async () => {
  db = await createTestDb();
});
afterEach(async () => {
  await db.close();
});

describe("enqueue", () => {
  it("inserts a job with defaults", async () => {
    const res = await enqueue(db, "q", { a: 1 });
    expect(res.inserted).toBe(true);
    expect(res.id).toBeTruthy();
    const row = await db.query(`SELECT * FROM jobq_jobs WHERE id = $1`, [res.id]);
    expect(row.rows[0]).toMatchObject({
      queue: "q",
      status: "pending",
      attempts: 0,
      max_attempts: 5,
      priority: 0,
    });
  });

  it("is idempotent per (queue, idempotency_key): second enqueue is a no-op", async () => {
    const first = await enqueue(db, "q", { n: 1 }, { idempotencyKey: "k1" });
    const second = await enqueue(db, "q", { n: 2, different: true }, { idempotencyKey: "k1" });
    expect(first.inserted).toBe(true);
    expect(second.inserted).toBe(false);
    expect(second.id).toBeNull();

    const rows = await db.query(`SELECT payload FROM jobq_jobs WHERE queue = 'q'`);
    expect(rows.rows.length).toBe(1);
    // The original payload wins; the duplicate did not overwrite it.
    expect(rows.rows[0]!.payload).toMatchObject({ n: 1 });
  });

  it("allows the same idempotency key on different queues", async () => {
    const a = await enqueue(db, "q1", {}, { idempotencyKey: "k" });
    const b = await enqueue(db, "q2", {}, { idempotencyKey: "k" });
    expect(a.inserted).toBe(true);
    expect(b.inserted).toBe(true);
  });

  it("delayMs makes a job invisible to claimers until it is due", async () => {
    await enqueue(db, "q", { n: 1 }, { delayMs: 60_000 });
    const claimed = await claimJobs(db, "q", "w1", 10, 5000);
    expect(claimed.length).toBe(0);

    await enqueue(db, "q", { n: 2 });
    const claimed2 = await claimJobs(db, "q", "w1", 10, 5000);
    expect(claimed2.length).toBe(1);
    expect((claimed2[0]!.payload as { n: number }).n).toBe(2);
  });

  it("claims respect priority then FIFO order", async () => {
    await enqueue(db, "q", { n: "low" }, { priority: 0 });
    await enqueue(db, "q", { n: "high" }, { priority: 10 });
    await enqueue(db, "q", { n: "low2" }, { priority: 0 });
    const claimed = await claimJobs(db, "q", "w1", 3, 5000);
    expect(claimed.map((j) => (j.payload as { n: string }).n)).toEqual(["high", "low", "low2"]);
  });
});
