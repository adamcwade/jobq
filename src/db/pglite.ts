import { PGlite } from "@electric-sql/pglite";
import type { Db, DbClient, QueryResult } from "./types.js";

/**
 * Embedded driver: PGlite (Postgres compiled to WASM, runs in-process).
 *
 * PGlite is a single-connection database, so this adapter serializes access
 * with an async mutex. connect() hands out a "client" that holds the mutex
 * until release(), which is exactly the exclusivity a transaction needs:
 * nothing can interleave between its BEGIN and COMMIT.
 *
 * Concurrency caveat, stated honestly: because all statements serialize on
 * one connection, two in-process workers never truly race here. The claim
 * query is still correct under real concurrency (see worker.ts), and the
 * test suite exercises the same SQL that real Postgres runs with multiple
 * connections. Use the pg driver to observe true multi-connection races.
 */
export function createPgliteDriver(dataDir?: string): Db {
  const db = new PGlite(dataDir);

  // Simple FIFO async mutex.
  let tail: Promise<void> = Promise.resolve();
  function acquire(): Promise<() => void> {
    let releaseFn!: () => void;
    const next = new Promise<void>((resolve) => {
      releaseFn = resolve;
    });
    const prev = tail;
    tail = tail.then(() => next);
    return prev.then(() => releaseFn);
  }

  async function rawQuery<T>(sql: string, params?: unknown[]): Promise<QueryResult<T>> {
    const res = await db.query(sql, params as unknown[]);
    return { rows: res.rows as T[], rowCount: res.affectedRows ?? res.rows.length };
  }

  return {
    async query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>> {
      const release = await acquire();
      try {
        return await rawQuery<T>(sql, params);
      } finally {
        release();
      }
    },
    async connect(): Promise<DbClient> {
      const release = await acquire();
      let released = false;
      return {
        query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>> {
          return rawQuery<T>(sql, params);
        },
        release() {
          if (!released) {
            released = true;
            release();
          }
        },
      };
    },
    async exec(sql: string): Promise<void> {
      const release = await acquire();
      try {
        await db.exec(sql);
      } finally {
        release();
      }
    },
    async close(): Promise<void> {
      const release = await acquire();
      try {
        await db.close();
      } finally {
        release();
      }
    },
  };
}
