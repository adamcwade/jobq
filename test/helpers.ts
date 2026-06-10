import { createPgliteDriver } from "../src/db/pglite.js";
import { migrate } from "../src/migrate.js";
import type { Db } from "../src/db/types.js";

/** Fresh in-memory Postgres (PGlite) with the jobq schema applied. */
export async function createTestDb(): Promise<Db> {
  const db = createPgliteDriver();
  await migrate(db);
  await db.exec(`
    CREATE TABLE IF NOT EXISTS test_effects (
      key text NOT NULL,
      note text
    );
  `);
  return db;
}

export async function waitFor(
  cond: () => boolean | Promise<boolean>,
  timeoutMs = 15_000,
  intervalMs = 20,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await cond()) return;
    if (Date.now() > deadline) throw new Error("waitFor: condition not met in time");
    await new Promise((r) => setTimeout(r, intervalMs));
  }
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
