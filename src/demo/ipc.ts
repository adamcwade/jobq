import type { ChildProcess } from "node:child_process";
import type { Db, DbClient, QueryResult } from "../db/types.js";

/**
 * IPC bridge: lets multiple OS processes share one PGlite database.
 *
 * Real deployments point every worker process at the same Postgres server,
 * and that is what the pg driver does. PGlite, however, is embedded and
 * single-process. So the demo runs PGlite in the parent process and proxies
 * SQL from child worker processes over the child_process IPC channel. The
 * children run the exact same Worker code against the same Db interface;
 * only the transport differs. This keeps the demo runnable with zero
 * external dependencies while still exercising true multi-process
 * competition for jobs (including killing a worker and watching its leases
 * get taken over).
 */

interface IpcRequest {
  jobqIpc: true;
  id: number;
  op: "query" | "exec" | "connect" | "clientQuery" | "release";
  sql?: string;
  params?: unknown[];
  clientId?: number;
}

interface IpcResponse {
  jobqIpcReply: true;
  id: number;
  ok: boolean;
  rows?: unknown[];
  rowCount?: number;
  clientId?: number;
  error?: string;
}

function jsonSafe(value: unknown): unknown {
  if (typeof value === "bigint") return Number(value);
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map(jsonSafe);
  if (value && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) out[k] = jsonSafe(v);
    return out;
  }
  return value;
}

/** Parent side: serve a Db to a forked child over its IPC channel. */
export function hostDbForChild(db: Db, child: ChildProcess): void {
  let nextClientId = 1;
  const clients = new Map<number, DbClient>();

  child.on("message", (msg: unknown) => {
    const req = msg as IpcRequest;
    if (!req || (req as { jobqIpc?: boolean }).jobqIpc !== true) return;
    void (async () => {
      const reply = (partial: Omit<IpcResponse, "jobqIpcReply" | "id">) => {
        if (child.connected) {
          child.send({ jobqIpcReply: true, id: req.id, ...partial } satisfies IpcResponse);
        }
      };
      try {
        if (req.op === "query") {
          const res = await db.query(req.sql ?? "", req.params);
          reply({ ok: true, rows: jsonSafe(res.rows) as unknown[], rowCount: res.rowCount });
        } else if (req.op === "exec") {
          await db.exec(req.sql ?? "");
          reply({ ok: true });
        } else if (req.op === "connect") {
          const client = await db.connect();
          const clientId = nextClientId++;
          clients.set(clientId, client);
          reply({ ok: true, clientId });
        } else if (req.op === "clientQuery") {
          const client = clients.get(req.clientId ?? -1);
          if (!client) throw new Error(`unknown clientId ${req.clientId}`);
          const res = await client.query(req.sql ?? "", req.params);
          reply({ ok: true, rows: jsonSafe(res.rows) as unknown[], rowCount: res.rowCount });
        } else if (req.op === "release") {
          const client = clients.get(req.clientId ?? -1);
          if (client) {
            clients.delete(req.clientId!);
            client.release();
          }
          reply({ ok: true });
        }
      } catch (err) {
        reply({ ok: false, error: err instanceof Error ? err.message : String(err) });
      }
    })();
  });

  // If the child dies (e.g. the demo SIGKILLs a worker), roll back and
  // release any connections it held, otherwise an open transaction would
  // wedge the single PGlite connection forever. This mirrors what a real
  // Postgres server does when a client socket drops.
  child.on("exit", () => {
    for (const [, client] of clients) {
      void (async () => {
        try {
          await client.query("ROLLBACK");
        } catch {
          /* no transaction open */
        }
        client.release();
      })();
    }
    clients.clear();
  });
}

/** Child side: a Db implementation that proxies to the parent process. */
export function createIpcDriver(): Db {
  let nextId = 1;
  const pending = new Map<number, { resolve: (r: IpcResponse) => void; reject: (e: Error) => void }>();

  process.on("message", (msg: unknown) => {
    const res = msg as IpcResponse;
    if (!res || (res as { jobqIpcReply?: boolean }).jobqIpcReply !== true) return;
    const entry = pending.get(res.id);
    if (!entry) return;
    pending.delete(res.id);
    entry.resolve(res);
  });

  function call(req: Omit<IpcRequest, "jobqIpc" | "id">): Promise<IpcResponse> {
    return new Promise((resolve, reject) => {
      const id = nextId++;
      pending.set(id, { resolve, reject });
      if (!process.send) {
        reject(new Error("createIpcDriver requires a child_process IPC channel"));
        return;
      }
      process.send({ jobqIpc: true, id, ...req } satisfies IpcRequest);
    }).then((res) => {
      const r = res as IpcResponse;
      if (!r.ok) throw new Error(r.error ?? "ipc query failed");
      return r;
    });
  }

  function toResult<T>(res: IpcResponse): QueryResult<T> {
    return { rows: (res.rows ?? []) as T[], rowCount: res.rowCount ?? 0 };
  }

  return {
    async query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>> {
      return toResult<T>(await call({ op: "query", sql, params }));
    },
    async connect(): Promise<DbClient> {
      const { clientId } = await call({ op: "connect" });
      return {
        async query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<QueryResult<T>> {
          return toResult<T>(await call({ op: "clientQuery", sql, params, clientId }));
        },
        release() {
          void call({ op: "release", clientId }).catch(() => {});
        },
      };
    },
    async exec(sql: string): Promise<void> {
      await call({ op: "exec", sql });
    },
    async close(): Promise<void> {
      /* the parent owns the database */
    },
  };
}
