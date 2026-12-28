import { DatabaseSync } from "node:sqlite";

export interface ReadPoolOptions {
  /** Number of dedicated read-only handles to open. Default: 4. */
  poolSize?: number;
  /** SQLite busy_timeout in milliseconds. Default: 5000. */
  busyTimeoutMs?: number;
}

export type ReadPoolStats = {
  readPoolSize: number;
  totalReads: number;
  busyErrors: number;
};

const DEFAULT_READ_POOL_SIZE = 4;
const DEFAULT_BUSY_TIMEOUT_MS = 5000;

export function isSqliteBusyError(error: unknown): boolean {
  if (typeof error !== "object" || error === null) {
    return false;
  }
  const candidate = error as { errcode?: unknown; message?: unknown; errstr?: unknown };
  if (typeof candidate.errcode === "number") {
    const primaryCode = candidate.errcode & 0xff;
    if (primaryCode === 5 || primaryCode === 6) {
      return true;
    }
  }
  const msg = typeof candidate.message === "string" ? candidate.message : "";
  const errstr = typeof candidate.errstr === "string" ? candidate.errstr : "";
  const combined = `${msg} ${errstr}`.toLowerCase();
  return (
    combined.includes("sqlite_busy") ||
    combined.includes("sqlite_locked") ||
    combined.includes("database is locked") ||
    combined.includes("database table is locked")
  );
}

/**
 * Pool of dedicated read-only SQLite WAL handles (query_only = ON, readOnly: true).
 * Allows concurrent snapshot reads without serializing behind the single writer actor.
 */
export class ReadPool {
  readonly #handles: DatabaseSync[] = [];
  readonly #inUse: boolean[] = [];
  readonly #ownsHandles: boolean;
  #cursor = 0;
  #totalReads = 0;
  #busyErrors = 0;
  #closed = false;

  constructor(
    dbPath: string,
    options: ReadPoolOptions = {},
    fallbackHandle?: DatabaseSync,
  ) {
    const requestedSize = options.poolSize ?? DEFAULT_READ_POOL_SIZE;
    const poolSize = Math.max(1, Math.floor(requestedSize));
    const busyTimeoutMs = Math.max(
      0,
      Math.floor(options.busyTimeoutMs ?? DEFAULT_BUSY_TIMEOUT_MS),
    );

    if (fallbackHandle !== undefined) {
      this.#handles.push(fallbackHandle);
      this.#inUse.push(false);
      this.#ownsHandles = false;
      return;
    }

    this.#ownsHandles = true;
    try {
      for (let i = 0; i < poolSize; i++) {
        const conn = new DatabaseSync(dbPath, {
          readOnly: true,
          timeout: busyTimeoutMs,
        });
        this.#handles.push(conn);
        this.#inUse.push(false);
        conn.exec("PRAGMA query_only = ON;");
        conn.exec(`PRAGMA busy_timeout = ${busyTimeoutMs};`);
        conn.exec("PRAGMA temp_store = MEMORY;");
      }
    } catch (err) {
      for (const conn of this.#handles) {
        try {
          if (conn.isOpen) conn.close();
        } catch {
          // Best-effort cleanup on partial construction failure.
        }
      }
      this.#handles.length = 0;
      this.#inUse.length = 0;
      this.#closed = true;
      throw err;
    }
  }

  get size(): number {
    return this.#handles.length;
  }

  get totalReads(): number {
    return this.#totalReads;
  }

  get busyErrors(): number {
    return this.#busyErrors;
  }

  get isClosed(): boolean {
    return this.#closed;
  }

  read<T>(fn: (db: DatabaseSync) => T): T {
    if (this.#closed || this.#handles.length === 0) {
      throw new Error("ReadPool is closed");
    }

    const len = this.#handles.length;
    const start = this.#cursor % len;
    this.#cursor = (start + 1) % len;

    let slot = start;
    for (let offset = 0; offset < len; offset++) {
      const candidate = (start + offset) % len;
      if (!this.#inUse[candidate]) {
        slot = candidate;
        break;
      }
    }

    const conn = this.#handles[slot]!;
    const prevInUse = this.#inUse[slot]!;
    this.#inUse[slot] = true;
    this.#totalReads += 1;

    const hadOuterTx = this.#ownsHandles ? conn.isTransaction : false;
    try {
      return fn(conn);
    } catch (err) {
      if (isSqliteBusyError(err)) {
        this.#busyErrors += 1;
      }
      throw err;
    } finally {
      if (this.#ownsHandles && !hadOuterTx && conn.isOpen && conn.isTransaction) {
        try {
          conn.exec("ROLLBACK;");
        } catch {
          // Best-effort cleanup of leaked read transaction.
        }
      }
      this.#inUse[slot] = prevInUse;
    }
  }

  stats(): ReadPoolStats {
    return {
      readPoolSize: this.#handles.length,
      totalReads: this.#totalReads,
      busyErrors: this.#busyErrors,
    };
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;

    if (!this.#ownsHandles) {
      this.#handles.length = 0;
      this.#inUse.length = 0;
      return;
    }

    let firstError: unknown = null;
    for (const conn of this.#handles) {
      try {
        if (conn.isOpen) {
          conn.close();
        }
      } catch (err) {
        if (firstError === null) firstError = err;
      }
    }
    this.#handles.length = 0;
    this.#inUse.length = 0;

    if (firstError !== null) {
      throw firstError;
    }
  }
}
