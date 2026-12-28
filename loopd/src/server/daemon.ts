import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  LedgerWatchHub, bindWatchHubToStorage, createPrimitivesRouter, parseStoredWaitSpec,
} from "../primitives/index.ts";
import { SCHEMA_VERSION, WalEngine, type WalSyncMode } from "../storage/index.ts";
import { defaultSocketPath } from "./cli_fallback.ts";
import { UdsServer, type RpcDispatcher } from "./uds_server.ts";

export const DEFAULT_SWEEP_INTERVAL_MS = 5000;

export interface DaemonConfig {
  socketPath: string;
  dbPath: string;
  flushDelayMs: number;
  maxBatchSize: number;
  readPoolSize: number;
  sweepIntervalMs?: number;
  syncMode?: WalSyncMode;
  pidPath: string | undefined;
  help: boolean;
}

export function defaultDbPath(env: NodeJS.ProcessEnv = process.env): string {
  const fromEnv = env["LOOPD_DB"];
  if (fromEnv && fromEnv.trim().length > 0) {
    const trimmed = fromEnv.trim();
    return trimmed === ":memory:" ? trimmed : path.resolve(trimmed);
  }
  return path.join(os.homedir(), ".loopd", "loopd.sqlite");
}

function parseNonNegativeNumber(name: string, raw: string): number {
  const val = Number(raw);
  if (!Number.isFinite(val) || val < 0) {
    throw new Error(`${name} must be a non-negative number (got '${raw}')`);
  }
  return val;
}

function parsePositiveInt(name: string, raw: string): number {
  const val = Number(raw);
  if (!Number.isInteger(val) || val <= 0) {
    throw new Error(`${name} must be a positive integer (got '${raw}')`);
  }
  return val;
}

function parseNonNegativeInt(name: string, raw: string): number {
  const val = Number(raw);
  if (!Number.isInteger(val) || val < 0) {
    throw new Error(`${name} must be a non-negative integer (got '${raw}')`);
  }
  return val;
}

function parseSyncMode(name: string, raw: string): WalSyncMode {
  const norm = raw.trim().toLowerCase();
  if (norm === "normal" || norm === "full") return norm;
  throw new Error(`${name} must be 'normal' or 'full' (got '${raw}')`);
}

export function parseDaemonArgs(
  argv: string[] = process.argv.slice(2),
  env: NodeJS.ProcessEnv = process.env,
): DaemonConfig {
  let socketPath = defaultSocketPath(env);
  let dbPath = defaultDbPath(env);
  let flushDelayMs = env["LOOPD_FLUSH_MS"]
    ? parseNonNegativeNumber("LOOPD_FLUSH_MS", env["LOOPD_FLUSH_MS"])
    : 2;
  let maxBatchSize = env["LOOPD_MAX_BATCH"]
    ? parsePositiveInt("LOOPD_MAX_BATCH", env["LOOPD_MAX_BATCH"])
    : 64;
  let readPoolSize = env["LOOPD_READ_POOL"]
    ? parsePositiveInt("LOOPD_READ_POOL", env["LOOPD_READ_POOL"])
    : 4;
  let sweepIntervalMs = env["LOOPD_SWEEP_INTERVAL_MS"]
    ? parseNonNegativeInt("LOOPD_SWEEP_INTERVAL_MS", env["LOOPD_SWEEP_INTERVAL_MS"])
    : DEFAULT_SWEEP_INTERVAL_MS;
  let syncMode: WalSyncMode = env["LOOPD_SYNC"]
    ? parseSyncMode("LOOPD_SYNC", env["LOOPD_SYNC"])
    : "normal";
  let pidPathExplicit: string | undefined;
  let disablePidFile = false;
  let help = false;

  const takeValue = (flag: string, idx: number): [string, number] => {
    const eq = flag.indexOf("=");
    if (eq !== -1) {
      const val = flag.slice(eq + 1);
      if (!val) throw new Error(`${flag.slice(0, eq)} requires a value`);
      return [val, idx];
    }
    const next = argv[idx + 1];
    if (!next) throw new Error(`${flag} requires a value`);
    return [next, idx + 1];
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i]!;
    if (arg === "-h" || arg === "--help") {
      help = true;
      continue;
    }
    if (arg === "--socket" || arg.startsWith("--socket=")) {
      const [val, nextIdx] = takeValue(arg, i);
      socketPath = path.resolve(val);
      i = nextIdx;
      continue;
    }
    if (arg === "--db" || arg.startsWith("--db=")) {
      const [val, nextIdx] = takeValue(arg, i);
      dbPath = val === ":memory:" ? val : path.resolve(val);
      i = nextIdx;
      continue;
    }
    if (arg === "--flush-ms" || arg.startsWith("--flush-ms=")) {
      const [val, nextIdx] = takeValue(arg, i);
      flushDelayMs = parseNonNegativeNumber("--flush-ms", val);
      i = nextIdx;
      continue;
    }
    if (arg === "--max-batch" || arg.startsWith("--max-batch=")) {
      const [val, nextIdx] = takeValue(arg, i);
      maxBatchSize = parsePositiveInt("--max-batch", val);
      i = nextIdx;
      continue;
    }
    if (arg === "--read-pool" || arg.startsWith("--read-pool=")) {
      const [val, nextIdx] = takeValue(arg, i);
      readPoolSize = parsePositiveInt("--read-pool", val);
      i = nextIdx;
      continue;
    }
    if (arg === "--sweep-interval-ms" || arg.startsWith("--sweep-interval-ms=")) {
      const [val, nextIdx] = takeValue(arg, i);
      sweepIntervalMs = parseNonNegativeInt("--sweep-interval-ms", val);
      i = nextIdx;
      continue;
    }
    if (arg === "--sync" || arg.startsWith("--sync=")) {
      const [val, nextIdx] = takeValue(arg, i);
      syncMode = parseSyncMode("--sync", val);
      i = nextIdx;
      continue;
    }
    if (arg === "--pid-file" || arg.startsWith("--pid-file=")) {
      const [val, nextIdx] = takeValue(arg, i);
      pidPathExplicit = path.resolve(val);
      disablePidFile = false;
      i = nextIdx;
      continue;
    }
    if (arg === "--no-pid-file") {
      disablePidFile = true;
      pidPathExplicit = undefined;
      continue;
    }
    throw new Error(`Unknown argument: ${arg}`);
  }

  return {
    socketPath,
    dbPath,
    flushDelayMs,
    maxBatchSize,
    readPoolSize,
    sweepIntervalMs,
    syncMode,
    pidPath: disablePidFile ? undefined : (pidPathExplicit ?? `${socketPath}.pid`),
    help,
  };
}

export function daemonUsage(): string {
  return [
    "Usage: loopd [options]",
    "",
    "Options:",
    "  --socket <path>             Unix domain socket path (env: LOOPD_SOCKET, default: $HOME/.loopd/loopd.sock)",
    "  --db <path>                 SQLite WAL database path (env: LOOPD_DB, default: $HOME/.loopd/loopd.sqlite)",
    "  --flush-ms <n>              Group-commit flush delay in ms (default: 2)",
    "  --max-batch <n>             Max writes per group-commit batch (default: 64)",
    "  --read-pool <n>             Read-only SQLite connection pool size (default: 4)",
    "  --sweep-interval-ms <n>     Periodic lease.sweep_expired interval in ms, 0 disables (env: LOOPD_SWEEP_INTERVAL_MS, default: 5000)",
    "  --sync <normal|full>        SQLite PRAGMA synchronous mode (env: LOOPD_SYNC, default: normal)",
    "  --pid-file <path>           PID file path (default: <socket>.pid)",
    "  --no-pid-file               Disable writing PID file",
    "  -h, --help                  Show this help message",
  ].join("\n");
}

function adaptRouterDispatcher(router: unknown): RpcDispatcher {
  if (typeof router === "function") {
    return router as RpcDispatcher;
  }
  if (typeof router === "object" && router !== null) {
    const obj = router as Record<string, unknown>;
    if (typeof obj["dispatch"] === "function") {
      const dispatchFn = obj["dispatch"] as RpcDispatcher;
      return (method, params) => dispatchFn.call(router, method, params);
    }
    if (typeof obj["handle"] === "function") {
      const handleFn = obj["handle"] as RpcDispatcher;
      return (method, params) => handleFn.call(router, method, params);
    }
  }
  throw new Error("createPrimitivesRouter did not return a callable dispatcher");
}

export interface RunningDaemon {
  config: DaemonConfig;
  wal: WalEngine;
  watchHub: LedgerWatchHub;
  server: UdsServer;
  close: () => Promise<void>;
}

function hasDueSweepWork(wal: WalEngine, now: number): boolean {
  return wal.read((db) => {
    if (
      db
        .prepare("SELECT 1 FROM leases WHERE owner IS NOT NULL AND expires_at_ms <= ? LIMIT 1")
        .get(now) !== undefined
    ) {
      return true;
    }
    const hasTimerDue = (table: "tasks" | "goals"): boolean => {
      const rows = db
        .prepare(`SELECT wait_spec_json FROM ${table} WHERE status = 'waiting_external' AND wait_spec_json IS NOT NULL`)
        .all() as unknown as Array<{ wait_spec_json: string | null }>;
      for (const r of rows) {
        const spec = parseStoredWaitSpec(r.wait_spec_json);
        if (spec && spec.resume_at_ms !== undefined && spec.resume_at_ms <= now && !spec.condition) {
          return true;
        }
      }
      return false;
    };
    return hasTimerDue("tasks") || hasTimerDue("goals");
  });
}

export async function startDaemon(config: DaemonConfig): Promise<RunningDaemon> {
  const sweepIntervalMs = config.sweepIntervalMs ?? DEFAULT_SWEEP_INTERVAL_MS;
  if (!Number.isInteger(sweepIntervalMs) || sweepIntervalMs < 0) {
    throw new Error(`sweepIntervalMs must be a non-negative integer (got '${sweepIntervalMs}')`);
  }
  const syncMode: WalSyncMode = config.syncMode ?? "normal";
  if (syncMode !== "normal" && syncMode !== "full") {
    throw new Error(`syncMode must be 'normal' or 'full' (got '${String(syncMode)}')`);
  }
  const effectiveConfig: DaemonConfig = { ...config, sweepIntervalMs, syncMode };

  if (effectiveConfig.dbPath !== ":memory:") {
    fs.mkdirSync(path.dirname(effectiveConfig.dbPath), { recursive: true, mode: 0o700 });
  }

  const wal = new WalEngine(effectiveConfig.dbPath, {
    flushDelayMs: effectiveConfig.flushDelayMs,
    maxBatchSize: effectiveConfig.maxBatchSize,
    readPoolSize: effectiveConfig.readPoolSize,
    synchronous: effectiveConfig.syncMode,
  });

  const watchHub = new LedgerWatchHub();
  const unsubscribeCommit = bindWatchHubToStorage(wal, watchHub);

  const router = createPrimitivesRouter(wal, Date.now, { watchHub });
  const dispatch = adaptRouterDispatcher(router);

  let sweepTimer: ReturnType<typeof setInterval> | null = null;
  let sweepInFlight: Promise<void> | null = null;
  let sweepStopped = false;
  let sweepErrors = 0;
  let lastSweepSuccessMs: number | null = null;
  let lastSweepError: string | null = null;

  const stopSweepTimer = (): void => {
    sweepStopped = true;
    if (sweepTimer !== null) {
      clearInterval(sweepTimer);
      sweepTimer = null;
    }
  };

  const drainInFlightSweep = async (): Promise<void> => {
    if (sweepInFlight !== null) {
      try {
        await sweepInFlight;
      } catch {
        // Isolate sweep errors on shutdown.
      }
    }
  };

  const server = new UdsServer({
    socketPath: effectiveConfig.socketPath,
    dbPath: effectiveConfig.dbPath,
    pidPath: effectiveConfig.pidPath,
    schemaVersion: SCHEMA_VERSION,
    sweepIntervalMs,
    dispatch,
    getStorageStats: () => ({
      ...wal.stats(),
      sweep_errors: sweepErrors,
      last_sweep_success_ms: lastSweepSuccessMs,
      last_sweep_error: lastSweepError,
    }),
    onShuttingDown: () => {
      stopSweepTimer();
      watchHub.abortAll("Daemon is shutting down");
    },
    onFlush: async () => {
      stopSweepTimer();
      await drainInFlightSweep();
      await wal.flush();
    },
    onShutdown: async () => {
      stopSweepTimer();
      await drainInFlightSweep();
      unsubscribeCommit();
      watchHub.abortAll("Daemon is shutting down");
      await wal.close();
    },
  });

  try {
    await server.start();
  } catch (err) {
    stopSweepTimer();
    unsubscribeCommit();
    watchHub.abortAll("Daemon failed to start");
    await wal.close();
    throw err;
  }

  if (sweepIntervalMs > 0) {
    sweepTimer = setInterval(() => {
      if (sweepStopped || sweepInFlight !== null || wal.isClosed) return;
      let due = false;
      try {
        due = hasDueSweepWork(wal, Date.now());
      } catch (err) {
        sweepErrors += 1;
        lastSweepError = err instanceof Error ? err.message : String(err);
        return;
      }
      if (!due) {
        lastSweepSuccessMs = Date.now();
        lastSweepError = null;
        return;
      }
      if (sweepStopped || wal.isClosed) return;
      const run: Promise<void> = Promise.resolve()
        .then(() => dispatch("lease.sweep_expired", {}))
        .then(
          () => {
            lastSweepSuccessMs = Date.now();
            lastSweepError = null;
          },
          (err) => {
            sweepErrors += 1;
            lastSweepError = err instanceof Error ? err.message : String(err);
          },
        )
        .finally(() => {
          if (sweepInFlight === run) sweepInFlight = null;
        });
      sweepInFlight = run;
    }, sweepIntervalMs);
    sweepTimer.unref();
  }

  return {
    config: effectiveConfig,
    wal,
    watchHub,
    server,
    close: () => server.close(),
  };
}

async function main(): Promise<void> {
  let config: DaemonConfig;
  try {
    config = parseDaemonArgs(process.argv.slice(2), process.env);
  } catch (err) {
    process.stderr.write(`loopd: ${err instanceof Error ? err.message : String(err)}\n`);
    process.exitCode = 2;
    return;
  }

  if (config.help) {
    process.stdout.write(`${daemonUsage()}\n`);
    return;
  }

  let daemon: RunningDaemon;
  try {
    daemon = await startDaemon(config);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    const msg = err instanceof Error ? err.message : String(err);
    process.stderr.write(`loopd: failed to start${code ? ` (${code})` : ""}: ${msg}\n`);
    process.exitCode = 1;
    return;
  }

  const uninstallSignals = daemon.server.installSignalHandlers();
  await daemon.server.waitUntilClosed();
  uninstallSignals();
}

function isMainModule(): boolean {
  const entry = process.argv[1];
  if (!entry) return false;
  try {
    const current = fileURLToPath(import.meta.url);
    return fs.realpathSync(entry) === fs.realpathSync(current);
  } catch {
    return path.resolve(entry) === path.resolve(fileURLToPath(import.meta.url));
  }
}

if (isMainModule()) {
  void main();
}
