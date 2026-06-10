import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { createTestDb, sleep } from "./helpers.js";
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

describe("claiming (FOR UPDATE SKIP LOCKED + lease)", () => {
  it("two claimers get disjoint jobs, every job claimed exactly once", async () => {
    for (let i = 0; i < 20; i++) await enqueue(db, "q", { i });

    // Interleave claim batches from two competing worker identities.
    const a1 = await claimJobs(db, "q", "worker-a", 5, 60_000);
    const b1 = await claimJobs(db, "q", "worker-b", 5, 60_000);
    const a2 = await claimJobs(db, "q", "worker-a", 50, 60_000);
    const b2 = await claimJobs(db, "q", "worker-b", 50, 60_000);

    const all = [...a1, ...b1, ...a2, ...b2].map((j) => j.id);
    expect(all.length).toBe(20);
    expect(new Set(all).size).toBe(20); // no job claimed twice
    expect(a1.length).toBe(5);
    expect(b1.length).toBe(5);
  });

  it("a leased (running) job is invisible to other claimers", async () => {
    await enqueue(db, "q", {});
    const a = await claimJobs(db, "q", "worker-a", 1, 60_000);
    expect(a.length).toBe(1);
    const b = await claimJobs(db, "q", "worker-b", 1, 60_000);
    expect(b.length).toBe(0);
  });

  it("an expired lease is claimable again (takeover), and the stale worker cannot complete", async () => {
    await enqueue(db, "q", { n: 1 });

    // worker-a claims with a 50ms lease and then "crashes" (does nothing).
    const a = await claimJobs(db, "q", "worker-a", 1, 50);
    expect(a.length).toBe(1);
    expect(a[0]!.attempts).toBe(1);

    // Before expiry: invisible.
    expect((await claimJobs(db, "q", "worker-b", 1, 60_000)).length).toBe(0);

    await sleep(120);

    // After expiry: worker-b takes the job over; delivery count goes up.
    const b = await claimJobs(db, "q", "worker-b", 1, 60_000);
    expect(b.length).toBe(1);
    expect(b[0]!.id).toBe(a[0]!.id);
    expect(b[0]!.attempts).toBe(2);

    // The stale worker's completion is refused by the locked_by guard.
    const staleComplete = await db.query(
      `UPDATE jobq_jobs SET status = 'completed'
       WHERE id = $1 AND locked_by = $2 AND status = 'running'`,
      [a[0]!.id, "worker-a"],
    );
    expect(staleComplete.rowCount).toBe(0);

    // The rightful owner's completion succeeds.
    const ownerComplete = await db.query(
      `UPDATE jobq_jobs SET status = 'completed'
       WHERE id = $1 AND locked_by = $2 AND status = 'running'`,
      [b[0]!.id, "worker-b"],
    );
    expect(ownerComplete.rowCount).toBe(1);
  });
});
