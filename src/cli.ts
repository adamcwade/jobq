/**
 * jobq CLI.
 *
 *   jobq migrate            apply schema migrations
 *   jobq stats              print per-queue depth, age, and dead-letter counts
 *   jobq retry-dead <id>    move a dead-lettered job back to its queue
 *   jobq demo               run the multi-process exactly-once demo
 *
 * Database selection:
 *   DATABASE_URL=postgres://...   use real Postgres (production)
 *   JOBQ_PGLITE_DIR=./data        use an embedded PGlite directory (local dev)
 */
import { migrate } from "./migrate.js";
import { getStats, retryDeadJob } from "./stats.js";
import { createPgDriver } from "./db/pg.js";
import { createPgliteDriver } from "./db/pglite.js";
import type { Db } from "./db/types.js";

function resolveDb(): Db {
  if (process.env.DATABASE_URL) return createPgDriver(process.env.DATABASE_URL);
  if (process.env.JOBQ_PGLITE_DIR) return createPgliteDriver(process.env.JOBQ_PGLITE_DIR);
  console.error(
    "error: set DATABASE_URL (Postgres) or JOBQ_PGLITE_DIR (embedded PGlite directory)",
  );
  process.exit(2);
}

function usage(): void {
  console.log("usage: jobq <migrate | stats | retry-dead <id> | demo>");
}

async function main(): Promise<void> {
  const [cmd, ...args] = process.argv.slice(2);

  if (cmd === "demo") {
    // The demo manages its own database (PGlite by default).
    await import("./demo/run-demo.js");
    return;
  }

  if (cmd === "migrate") {
    const db = resolveDb();
    const applied = await migrate(db);
    if (applied.length === 0) console.log("already up to date");
    else for (const name of applied) console.log(`applied ${name}`);
    await db.close();
    return;
  }

  if (cmd === "stats") {
    const db = resolveDb();
    const stats = await getStats(db);
    if (stats.length === 0) {
      console.log("no queues found");
    } else {
      const header = ["queue", "pending", "running", "completed", "dead", "oldest_pending_s"];
      const rows = stats.map((s) => [
        s.queue,
        String(s.pending),
        String(s.running),
        String(s.completed),
        String(s.dead),
        s.oldestPendingAgeSeconds === null ? "-" : s.oldestPendingAgeSeconds.toFixed(1),
      ]);
      const widths = header.map((h, i) => Math.max(h.length, ...rows.map((r) => r[i]!.length)));
      const fmt = (cols: string[]) => cols.map((c, i) => c.padEnd(widths[i]!)).join("  ");
      console.log(fmt(header));
      for (const r of rows) console.log(fmt(r));
    }
    await db.close();
    return;
  }

  if (cmd === "retry-dead") {
    const id = args[0];
    if (!id) {
      console.error("usage: jobq retry-dead <job-id>");
      process.exit(2);
    }
    const db = resolveDb();
    const ok = await retryDeadJob(db, id);
    console.log(ok ? `job ${id} re-enqueued` : `job ${id} not found in dead letter table`);
    await db.close();
    if (!ok) process.exit(1);
    return;
  }

  usage();
  process.exit(cmd ? 2 : 0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
