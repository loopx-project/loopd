import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync, type StatementSync } from "node:sqlite";
import { ReadPool, isSqliteBusyError } from "./read_pool.ts";
import { assertSupportedSchemaVersion, initSchema } from "./schema.ts";

export type WalSyncMode = "normal" | "full";
export type SyncWriteResult<T> = T extends PromiseLike<unknown> ? never : T;

export interface WalEngineOptions {
  /** Maximum operations committed per SQLite WAL group-commit batch. Default: 64. */
  maxBatchSize?: number;
  /** Coalescing delay in milliseconds before flushing a partial batch. Default: 2. */
  flushDelayMs?: number;
  /** Number of dedicated read-only SQLite handles in the read pool. Default: 4. */
  readPoolSize?: number;
  /** SQLite busy_timeout in milliseconds. Default: 5000. */
  busyTimeoutMs?: number;
  /** SQLite journal_size_limit in bytes. Default: 67108864 (64 MiB). */
  journalSizeLimitBytes?: number;
  /** SQLite PRAGMA synchronous mode: "normal" (crash-safe) or "full" (power-loss-safe). Default: "normal". */
  synchronous?: WalSyncMode;
  /** Initialize the 6-primitive schema automatically on open. Default: true. */
  initSchema?: boolean;
}

export type WalStats = {
  batchesCommitted: number;
  opsCommitted: number;
  opsFailed: number;
  avgBatchSize: number;
  maxBatchSize: number;
  queueDepth: number;
  busyErrors: number;
  walMode: string;
  synchronous: string;
  readPoolSize: number;
  totalReads: number;
};

export type WalCheckpointMode = "PASSIVE" | "FULL" | "RESTART" | "TRUNCATE";

export type WalCheckpointResult = {
  busy: number;
  log: number;
  checkpointed: number;
};

export type WalCommitListener = (maxSeq: number, notices?: readonly unknown[]) => void;
export interface WalCommitSubscribeOptions {
  shouldNotify?: (notices: readonly unknown[]) => boolean;
  needsLedgerSeq?: () => boolean;
}
interface CommitSubscriber extends WalCommitSubscribeOptions { listener: WalCommitListener; }
const EMPTY_NOTICES: readonly unknown[] = Object.freeze([]);

interface QueuedWrite {
  fn: (db: DatabaseSync) => unknown;
  resolve: (value: unknown) => void;
  reject: (reason: unknown) => void;
}

type OpOutcome =
  | { ok: true; value: unknown }
  | { ok: false; error: unknown };

const DEFAULT_MAX_BATCH_SIZE = 64;
const DEFAULT_FLUSH_DELAY_MS = 2;
const DEFAULT_READ_POOL_SIZE = 4;
const DEFAULT_BUSY_TIMEOUT_MS = 5000;
const DEFAULT_JOURNAL_SIZE_LIMIT_BYTES = 67_108_864;

function isMemoryPath(dbPath: string): boolean {
  return dbPath === ":memory:" || dbPath.startsWith("file::memory:");
}

function synchronousName(code: unknown): string {
  switch (Number(code)) {
    case 0:
      return "OFF";
    case 1:
      return "NORMAL";
    case 2:
      return "FULL";
    case 3:
      return "EXTRA";
    default:
      return String(code ?? "UNKNOWN");
  }
}

/**
 * Single-Writer Actor + SQLite WAL Group Commit Engine paired with a dedicated
 * read-only connection pool. Zero external lock files; pure Node 24 node:sqlite.
 */
export class WalEngine {
  readonly dbPath: string;
  readonly #writer: DatabaseSync;
  readonly #readPool: ReadPool;
  readonly #isMemory: boolean;
  readonly #maxBatchCap: number;
  readonly #flushDelayMs: number;
  readonly #walMode: string;
  readonly #synchronous: string;

  readonly #queue: QueuedWrite[] = [];
  readonly #commitListeners = new Set<CommitSubscriber>();
  readonly #closeListeners = new Set<() => void>();
  #commitSeqStmt: StatementSync | null = null;
  #inOp = false;
  #activeOpNotices: unknown[] | null = null;
  #timer: ReturnType<typeof setTimeout> | null = null;
  #immediate: ReturnType<typeof setImmediate> | null = null;
  #draining = false;
  #closing = false;
  #closed = false;
  #poisoned = false;
  #poisonError: Error | null = null;
  #closePromise: Promise<void> | null = null;

  #batchesCommitted = 0;
  #opsCommitted = 0;
  #opsFailed = 0;
  #maxObservedBatchSize = 0;
  #writerBusyErrors = 0;

  constructor(dbPath: string, options: WalEngineOptions = {}) {
    this.dbPath = dbPath;
    this.#isMemory = isMemoryPath(dbPath);
    this.#maxBatchCap = Math.max(
      1,
      Math.floor(options.maxBatchSize ?? DEFAULT_MAX_BATCH_SIZE),
    );
    this.#flushDelayMs = Math.max(
      0,
      options.flushDelayMs ?? DEFAULT_FLUSH_DELAY_MS,
    );
    const busyTimeoutMs = Math.max(
      0,
      Math.floor(options.busyTimeoutMs ?? DEFAULT_BUSY_TIMEOUT_MS),
    );
    const journalSizeLimit = Math.max(
      0,
      Math.floor(
        options.journalSizeLimitBytes ?? DEFAULT_JOURNAL_SIZE_LIMIT_BYTES,
      ),
    );
    const readPoolSize = Math.max(
      1,
      Math.floor(options.readPoolSize ?? DEFAULT_READ_POOL_SIZE),
    );
    const shouldInitSchema = options.initSchema ?? true;
    const requestedSync = options.synchronous ?? "normal";
    if (requestedSync !== "normal" && requestedSync !== "full") {
      throw new Error(`Invalid WalEngine synchronous mode: '${String(requestedSync)}' (expected 'normal' or 'full')`);
    }

    if (!this.#isMemory) {
      const parentDir = dirname(dbPath);
      if (parentDir && parentDir !== ".") {
        mkdirSync(parentDir, { recursive: true });
      }
    }

    const writer = new DatabaseSync(dbPath, { timeout: busyTimeoutMs });
    this.#writer = writer;

    try {
      // Sec 5.9: Preflight user_version BEFORE modifying journal_mode/synchronous.
      if (shouldInitSchema) {
        assertSupportedSchemaVersion(writer);
      }
      const modeRow = writer
        .prepare("PRAGMA journal_mode = WAL;")
        .get() as { journal_mode?: unknown } | undefined;
      writer.exec(
        requestedSync === "full"
          ? "PRAGMA synchronous = FULL;"
          : "PRAGMA synchronous = NORMAL;",
      );
      writer.exec(`PRAGMA journal_size_limit = ${journalSizeLimit};`);
      writer.exec("PRAGMA temp_store = MEMORY;");
      writer.exec(`PRAGMA busy_timeout = ${busyTimeoutMs};`);
      writer.exec("PRAGMA foreign_keys = ON;");

      const syncRow = writer
        .prepare("PRAGMA synchronous;")
        .get() as { synchronous?: unknown } | undefined;

      this.#walMode = String(modeRow?.journal_mode ?? "unknown").toLowerCase();
      this.#synchronous = synchronousName(syncRow?.synchronous);

      if (shouldInitSchema) {
        initSchema(writer);
      }

      if (this.#isMemory) {
        this.#readPool = new ReadPool(
          dbPath,
          { poolSize: 1, busyTimeoutMs },
          writer,
        );
      } else {
        this.#readPool = new ReadPool(dbPath, {
          poolSize: readPoolSize,
          busyTimeoutMs,
        });
      }
    } catch (err) {
      try {
        if (writer.isOpen) writer.close();
      } catch {
        // Best-effort cleanup on failed constructor.
      }
      this.#closed = true;
      throw err;
    }
  }

  get isClosed(): boolean {
    return this.#closed;
  }

  get isPoisoned(): boolean {
    return this.#poisoned;
  }

  /** Records a post-COMMIT notice for the active write callback (discarded on rollback). */
  recordCommitNotice(notice: unknown): void {
    if (!this.#inOp) return;
    if (this.#activeOpNotices === null) this.#activeOpNotices = [notice];
    else this.#activeOpNotices.push(notice);
  }

  /** Registers a post-COMMIT listener; optional gating skips MAX(seq) when no watchers exist. */
  subscribeCommit(
    listener: WalCommitListener,
    onClose?: () => void,
    options?: (() => boolean) | WalCommitSubscribeOptions,
  ): () => void {
    if (this.#closing || this.#closed) {
      if (onClose) { try { onClose(); } catch { /* isolate close errors */ } }
      return () => {};
    }
    const sub: CommitSubscriber = typeof options === "function"
      ? { listener, shouldNotify: options }
      : { listener, shouldNotify: options?.shouldNotify, needsLedgerSeq: options?.needsLedgerSeq };
    this.#commitListeners.add(sub);
    if (onClose) this.#closeListeners.add(onClose);
    return () => {
      this.#commitListeners.delete(sub);
      if (onClose) this.#closeListeners.delete(onClose);
    };
  }

  /**
   * Enqueues a synchronous SQLite write callback onto the single-writer actor.
   * Concurrent calls are coalesced into a single BEGIN IMMEDIATE ... COMMIT batch,
   * with SAVEPOINT isolation per callback so one business error never aborts siblings.
   */
  enqueueWrite<T>(fn: (db: DatabaseSync) => SyncWriteResult<T>): Promise<T> {
    if (this.#poisoned) {
      return Promise.reject(
        this.#poisonError ?? new Error("WalEngine writer is poisoned"),
      );
    }
    if (this.#closing || this.#closed) {
      return Promise.reject(new Error("WalEngine is closed"));
    }

    return new Promise<T>((resolve, reject) => {
      this.#queue.push({
        fn: fn as (db: DatabaseSync) => unknown,
        resolve: resolve as (value: unknown) => void,
        reject,
      });
      this.#scheduleDrain();
    });
  }

  /**
   * Executes a synchronous read callback against the dedicated read-only SQLite pool.
   * Never serializes behind the single-writer queue.
   */
  read<T>(fn: (db: DatabaseSync) => T): T {
    if (this.#closed) {
      throw new Error("WalEngine is closed");
    }
    return this.#readPool.read(fn);
  }

  /**
   * Deterministically flushes all currently queued write callbacks immediately.
   */
  flush(): Promise<void> {
    if (this.#closed) {
      return Promise.resolve();
    }
    this.#clearScheduledTimers();
    this.#drainAll();
    return Promise.resolve();
  }

  /**
   * Runs a WAL checkpoint against the writer connection.
   */
  checkpoint(mode: WalCheckpointMode = "PASSIVE"): WalCheckpointResult {
    if (this.#closed) {
      throw new Error("WalEngine is closed");
    }
    if (this.#isMemory) {
      return { busy: 0, log: 0, checkpointed: 0 };
    }
    const row = this.#writer
      .prepare(`PRAGMA wal_checkpoint(${mode});`)
      .get() as
      | { busy?: unknown; log?: unknown; checkpointed?: unknown }
      | undefined;
    return {
      busy: Number(row?.busy ?? 0),
      log: Number(row?.log ?? 0),
      checkpointed: Number(row?.checkpointed ?? 0),
    };
  }

  /**
   * Returns live WAL group-commit and read-pool metrics.
   */
  stats(): WalStats {
    const readStats = this.#readPool.stats();
    return {
      batchesCommitted: this.#batchesCommitted,
      opsCommitted: this.#opsCommitted,
      opsFailed: this.#opsFailed,
      avgBatchSize:
        this.#batchesCommitted > 0
          ? this.#opsCommitted / this.#batchesCommitted
          : 0,
      maxBatchSize: this.#maxObservedBatchSize,
      queueDepth: this.#queue.length,
      busyErrors: this.#writerBusyErrors + readStats.busyErrors,
      walMode: this.#walMode,
      synchronous: this.#synchronous,
      readPoolSize: readStats.readPoolSize,
      totalReads: readStats.totalReads,
    };
  }

  /**
   * Gracefully drains all pending writes, closes read-only handles, checkpoints
   * the WAL with PASSIVE mode, and closes the writer connection. Idempotent.
   */
  close(): Promise<void> {
    if (this.#closePromise !== null) {
      return this.#closePromise;
    }

    this.#closing = true;
    this.#closePromise = Promise.resolve().then(() => {
      this.#clearScheduledTimers();
      this.#drainAll();
      this.#cleanupListenersOnClose();

      let firstError: unknown = null;
      try {
        this.#readPool.close();
      } catch (err) {
        firstError = err;
      }

      if (!this.#isMemory && this.#writer.isOpen) {
        try {
          this.#writer.exec("PRAGMA wal_checkpoint(PASSIVE);");
        } catch (err) {
          if (isSqliteBusyError(err)) {
            this.#writerBusyErrors += 1;
          }
          if (firstError === null) firstError = err;
        }
      }

      try {
        if (this.#writer.isOpen) {
          this.#writer.close();
        }
      } catch (err) {
        if (firstError === null) firstError = err;
      }

      this.#closed = true;
      if (firstError !== null) {
        throw firstError;
      }
    });

    return this.#closePromise;
  }

  #clearScheduledTimers(): void {
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
    if (this.#immediate !== null) {
      clearImmediate(this.#immediate);
      this.#immediate = null;
    }
  }

  #scheduleDrain(): void {
    if (this.#draining) {
      return;
    }

    if (this.#queue.length >= this.#maxBatchCap) {
      if (this.#timer !== null) {
        clearTimeout(this.#timer);
        this.#timer = null;
      }
      if (this.#immediate === null) {
        this.#immediate = setImmediate(() => {
          this.#immediate = null;
          this.#drainAll();
        });
      }
      return;
    }

    if (this.#immediate !== null || this.#timer !== null) {
      return;
    }

    if (this.#flushDelayMs <= 0) {
      this.#immediate = setImmediate(() => {
        this.#immediate = null;
        this.#drainAll();
      });
    } else {
      this.#timer = setTimeout(() => {
        this.#timer = null;
        this.#drainAll();
      }, this.#flushDelayMs);
    }
  }

  #drainAll(): void {
    if (this.#draining || this.#closed || this.#poisoned) {
      return;
    }
    this.#draining = true;
    try {
      while (this.#queue.length > 0 && !this.#poisoned) {
        const batch = this.#queue.splice(0, this.#maxBatchCap);
        this.#commitBatch(batch);
      }
    } finally {
      this.#draining = false;
      if (this.#queue.length > 0 && !this.#closed && !this.#poisoned) {
        this.#scheduleDrain();
      }
    }
  }

  #makeTypedError(code: string, message: string, cause?: unknown): Error {
    const err = new Error(message, cause !== undefined ? { cause } : undefined) as Error & { code: string };
    err.code = code;
    return err;
  }

  #poisonWriter(reason: unknown): Error {
    const msg = reason instanceof Error ? reason.message : String(reason);
    const err = this.#makeTypedError("UNAVAILABLE", `WalEngine writer poisoned: ${msg}`, reason);
    this.#poisoned = true;
    this.#poisonError = err;
    this.#clearScheduledTimers();
    this.#commitSeqStmt = null;
    try {
      if (this.#writer.isOpen) {
        this.#writer.close();
      }
    } catch {
      // Best-effort close of corrupted writer connection.
    }
    while (this.#queue.length > 0) {
      this.#opsFailed += 1;
      this.#queue.shift()!.reject(err);
    }
    return err;
  }

  #inspectTxState(): "open_tx" | "idle" | "indeterminate" {
    try {
      if (!this.#writer.isOpen) return "indeterminate";
      return this.#writer.isTransaction ? "open_tx" : "idle";
    } catch {
      return "indeterminate";
    }
  }

  #rollbackOuterOrPoison(primaryErr: unknown): unknown {
    const before = this.#inspectTxState();
    if (before === "indeterminate") {
      return this.#poisonWriter(primaryErr);
    }
    if (before === "idle") {
      return primaryErr;
    }
    let rollbackErr: unknown = null;
    try {
      this.#writer.exec("ROLLBACK;");
    } catch (err) {
      rollbackErr = err;
    }
    const after = this.#inspectTxState();
    if (after !== "idle") {
      const primaryMsg = primaryErr instanceof Error ? primaryErr.message : String(primaryErr);
      const rbMsg =
        rollbackErr !== null
          ? rollbackErr instanceof Error
            ? rollbackErr.message
            : String(rollbackErr)
          : after === "open_tx"
            ? "writer connection remains inside an open transaction"
            : "writer connection state is closed or indeterminate";
      const combined = new Error(
        `WalEngine outer ROLLBACK failed (${rbMsg}); original error: ${primaryMsg}`,
        { cause: { primary: primaryErr, rollback: rollbackErr } },
      );
      return this.#poisonWriter(combined);
    }
    return primaryErr;
  }

  #commitBatch(batch: QueuedWrite[]): void {
    if (batch.length === 0) return;

    try {
      this.#writer.exec("BEGIN IMMEDIATE;");
    } catch (beginErr) {
      if (isSqliteBusyError(beginErr)) {
        this.#writerBusyErrors += 1;
      }
      this.#opsFailed += batch.length;
      for (let i = 0; i < batch.length; i++) {
        batch[i]!.reject(beginErr);
      }
      return;
    }

    const outcomes: OpOutcome[] = new Array(batch.length);
    let batchNotices: unknown[] | null = null;
    let succeededCount = 0;
    let failedCount = 0;
    let outerAbortError: unknown = null;
    let outerAborted = false;

    for (let i = 0; i < batch.length; i++) {
      const entry = batch[i]!;
      const sp = `sp_${i}`;

      if (outerAborted) {
        outcomes[i] = { ok: false, error: outerAbortError };
        failedCount += 1;
        continue;
      }

      this.#inOp = true;
      this.#activeOpNotices = null;
      try {
        this.#writer.exec(`SAVEPOINT ${sp};`);
        const value = entry.fn(this.#writer);
        if (
          value !== null &&
          (typeof value === "object" || typeof value === "function") &&
          typeof (value as { then?: unknown }).then === "function"
        ) {
          try {
            (value as PromiseLike<unknown>).then(undefined, () => {});
          } catch {
            // Ignore rejection handler attachment errors on foreign thenables.
          }
          throw this.#makeTypedError(
            "INTERNAL_ERROR",
            "WalEngine.enqueueWrite callback must be synchronous (returned a Promise/thenable)",
          );
        }
        if (this.#inspectTxState() !== "open_tx") {
          throw new Error(
            "Write callback unexpectedly closed the active batch transaction",
          );
        }
        this.#writer.exec(`RELEASE ${sp};`);
        const opNotices = this.#activeOpNotices as unknown[] | null;
        if (opNotices !== null) {
          if (batchNotices === null) batchNotices = opNotices;
          else batchNotices.push(...opNotices);
        }
        outcomes[i] = { ok: true, value };
        succeededCount += 1;
      } catch (opErr) {
        if (isSqliteBusyError(opErr)) {
          this.#writerBusyErrors += 1;
        }
        outcomes[i] = { ok: false, error: opErr };
        failedCount += 1;

        if (this.#inspectTxState() === "open_tx") {
          try {
            this.#writer.exec(`ROLLBACK TO ${sp};`);
            this.#writer.exec(`RELEASE ${sp};`);
          } catch (rollbackErr) {
            if (isSqliteBusyError(rollbackErr)) {
              this.#writerBusyErrors += 1;
            }
            outerAborted = true;
            outerAbortError = rollbackErr;
          }
        } else {
          outerAborted = true;
          outerAbortError = opErr;
        }
      } finally {
        this.#inOp = false;
        this.#activeOpNotices = null;
      }
    }

    if (outerAborted) {
      const abortErr = this.#rollbackOuterOrPoison(outerAbortError);
      this.#opsFailed += batch.length;
      for (let i = 0; i < batch.length; i++) {
        const outcome = outcomes[i]!;
        batch[i]!.reject(outcome.ok ? abortErr : outcome.error);
      }
      return;
    }

    if (succeededCount === 0) {
      const fallbackErr = this.#rollbackOuterOrPoison(new Error("Batch rolled back"));
      this.#opsFailed += failedCount;
      for (let i = 0; i < batch.length; i++) {
        const outcome = outcomes[i]!;
        batch[i]!.reject(outcome.ok ? fallbackErr : outcome.error);
      }
      return;
    }

    const notices = batchNotices ?? EMPTY_NOTICES;
    const activeSubscribers = this.#selectCommitSubscribers(notices);
    const needsLedgerSeq = activeSubscribers !== null && activeSubscribers.some((sub) => {
      try { return !sub.needsLedgerSeq || sub.needsLedgerSeq(); } catch { return true; }
    });
    let commitMaxSeq = 0;

    try {
      if (needsLedgerSeq) {
        commitMaxSeq = this.#readCommitMaxSeqInTx();
      }
      this.#writer.exec("COMMIT;");
    } catch (commitErr) {
      if (isSqliteBusyError(commitErr)) {
        this.#writerBusyErrors += 1;
      }
      const effectiveErr = this.#rollbackOuterOrPoison(commitErr);
      this.#opsFailed += batch.length;
      for (let i = 0; i < batch.length; i++) {
        const outcome = outcomes[i]!;
        batch[i]!.reject(outcome.ok ? effectiveErr : outcome.error);
      }
      return;
    }

    this.#batchesCommitted += 1;
    this.#opsCommitted += succeededCount;
    this.#opsFailed += failedCount;
    if (succeededCount > this.#maxObservedBatchSize) {
      this.#maxObservedBatchSize = succeededCount;
    }

    this.#notifyCommitListeners(activeSubscribers, commitMaxSeq, notices);

    for (let i = 0; i < batch.length; i++) {
      const outcome = outcomes[i]!;
      if (outcome.ok) {
        batch[i]!.resolve(outcome.value);
      } else {
        batch[i]!.reject(outcome.error);
      }
    }
  }

  #selectCommitSubscribers(notices: readonly unknown[]): CommitSubscriber[] | null {
    if (this.#commitListeners.size === 0) return null;
    let active: CommitSubscriber[] | null = null;
    for (const sub of this.#commitListeners) {
      try { if (!sub.shouldNotify || sub.shouldNotify(notices)) (active ??= []).push(sub); } catch { /* isolate */ }
    }
    return active;
  }

  #readCommitMaxSeqInTx(): number {
    try {
      if (this.#commitSeqStmt === null) {
        this.#commitSeqStmt = this.#writer.prepare(
          "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM ledger_events",
        );
      }
      const row = this.#commitSeqStmt.get() as { max_seq?: unknown } | undefined;
      const seq = Number(row?.max_seq ?? Number.NaN);
      if (!Number.isSafeInteger(seq) || seq < 0) {
        throw new Error(`Invalid ledger_events MAX(seq): ${String(row?.max_seq)}`);
      }
      return seq;
    } catch (err) {
      this.#commitSeqStmt = null;
      throw err;
    }
  }

  #notifyCommitListeners(subscribers: CommitSubscriber[] | null, commitMaxSeq: number, notices: readonly unknown[]): void {
    if (subscribers === null) return;
    for (const sub of subscribers) {
      try {
        const seq = !sub.needsLedgerSeq || sub.needsLedgerSeq() ? commitMaxSeq : 0;
        sub.listener(seq, notices);
      } catch { /* isolate subscriber errors */ }
    }
  }

  #cleanupListenersOnClose(): void {
    const closeCallbacks = [...this.#closeListeners];
    this.#commitListeners.clear();
    this.#closeListeners.clear();
    this.#commitSeqStmt = null;
    for (const fn of closeCallbacks) {
      try {
        fn();
      } catch {
        // Isolate close callback errors.
      }
    }
  }
}
