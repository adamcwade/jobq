/**
 * Minimal database driver interface.
 *
 * jobq talks to Postgres through this tiny surface so it can run against:
 *  - node-postgres (pg) for real Postgres in production
 *  - @electric-sql/pglite for embedded, in-process Postgres (tests, demo)
 *  - an IPC bridge that proxies queries from child processes to a PGlite
 *    instance in the parent (used by the multi-process demo when Docker is
 *    not available)
 */

export interface QueryResult<T = Record<string, unknown>> {
  rows: T[];
  rowCount: number;
}

export interface DbClient {
  /** Run a single parameterized statement on this dedicated connection. */
  query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>>;
  /** Return the connection to the pool (or release the exclusivity lock). */
  release(): void;
}

export interface Db {
  /** Run a single parameterized statement on any available connection. */
  query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>>;
  /**
   * Acquire a dedicated connection. Required for transactions: BEGIN and
   * COMMIT must observe the same connection, and no other statement may
   * interleave on it.
   */
  connect(): Promise<DbClient>;
  /** Run a multi-statement SQL script (used by the migration runner). */
  exec(sql: string): Promise<void>;
  close(): Promise<void>;
}
