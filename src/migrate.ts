import { readdir, readFile } from "node:fs/promises";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import type { Db } from "./db/types.js";

const PACKAGE_MIGRATIONS_DIR = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "migrations",
);

/**
 * Tiny forward-only migration runner. Plain .sql files applied in filename
 * order; applied names recorded in jobq_migrations so re-running is a no-op.
 */
export async function migrate(db: Db, dir: string = PACKAGE_MIGRATIONS_DIR): Promise<string[]> {
  await db.exec(
    `CREATE TABLE IF NOT EXISTS jobq_migrations (
       name text PRIMARY KEY,
       applied_at timestamptz NOT NULL DEFAULT now()
     )`,
  );
  const files = (await readdir(dir)).filter((f) => f.endsWith(".sql")).sort();
  const appliedRes = await db.query<{ name: string }>(`SELECT name FROM jobq_migrations`);
  const applied = new Set(appliedRes.rows.map((r) => r.name));

  const newlyApplied: string[] = [];
  for (const file of files) {
    if (applied.has(file)) continue;
    const sql = await readFile(join(dir, file), "utf8");
    await db.exec(sql);
    await db.query(`INSERT INTO jobq_migrations (name) VALUES ($1)`, [file]);
    newlyApplied.push(file);
  }
  return newlyApplied;
}
