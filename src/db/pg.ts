import pg from "pg";
import type { Db, DbClient, QueryResult } from "./types.js";

/**
 * Production driver: a node-postgres pool. Each worker process opens its own
 * pool; Postgres row locks are what make concurrent claimers safe, not
 * anything in this file.
 */
export function createPgDriver(connectionString: string, poolSize = 10): Db {
  const pool = new pg.Pool({ connectionString, max: poolSize });

  return {
    async query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>> {
      const res = await pool.query(sql, params as unknown[]);
      return { rows: res.rows as T[], rowCount: res.rowCount ?? res.rows.length };
    },
    async connect(): Promise<DbClient> {
      const client = await pool.connect();
      return {
        async query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>> {
          const res = await client.query(sql, params as unknown[]);
          return { rows: res.rows as T[], rowCount: res.rowCount ?? res.rows.length };
        },
        release() {
          client.release();
        },
      };
    },
    async exec(sql: string): Promise<void> {
      // No parameters: pg uses the simple query protocol, which allows
      // multiple statements in one call.
      await pool.query(sql);
    },
    async close(): Promise<void> {
      await pool.end();
    },
  };
}
