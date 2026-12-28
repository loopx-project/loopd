import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  LedgerWatchHub, bindWatchHubToStorage, createPrimitivesRouter, isValidAdminToken,
  parseStoredWaitSpec, sha256Hex, type AuthMode,
} from "../primitives/index.ts";
import { SCHEMA_VERSION, WalEngine, type WalSyncMode } from "../storage/index.ts";
import { defaultSocketPath } from "./cli_fallback.ts";
import { UdsServer, type RpcDispatcher, type SystemRpcAuthorizer } from "./uds_server.ts";

export const DEFAULT_SWEEP_INTERVAL_MS = 5000;

export interface DaemonConfig {
  socketPath: string; dbPath: string; flushDelayMs: number; maxBatchSize: number; readPoolSize: number;
  sweepIntervalMs?: number; syncMode?: WalSyncMode; authMode?: AuthMode; adminToken?: string;
  pidPath: string | undefined; help: boolean;
}

export function defaultDbPath(env: NodeJS.ProcessEnv = process.env): string {
  const fromEnv = env["LOOPD_DB"]?.trim();
  if (fromEnv) return fromEnv === ":memory:" ? fromEnv : path.resolve(fromEnv);
  return path.join(os.homedir(), ".loopd", "loopd.sqlite");
}

const parseNum = (name: string, raw: string, kind: "num" | "pos" | "nonneg"): number => {
  const trimmed = raw.trim();
  const val = trimmed.length > 0 ? Number(trimmed) : Number.NaN;
  const ok = kind === "num" ? Number.isFinite(val) && val >= 0
    : kind === "pos" ? Number.isInteger(val) && val > 0 : Number.isInteger(val) && val >= 0;
  if (!ok) {
    const label = kind === "num" ? "a non-negative number" : kind === "pos" ? "a positive integer" : "a non-negative integer";
    throw new Error(`${name} must be ${label} (got '${raw}')`);
  }
  return val;
};

const parseEnumArg = <T extends string>(name: string, raw: string, allowed: readonly T[]): T => {
  const norm = raw.trim().toLowerCase() as T;
  if (allowed.includes(norm)) return norm;
  throw new Error(`${name} must be ${allowed.map((v) => `'${v}'`).join(" or ")} (got '${raw}')`);
};

const VALID_CLI_FLAGS = new Set([
  "--socket", "--db", "--flush-ms", "--max-batch", "--read-pool",
  "--sweep-interval-ms", "--sync", "--auth-mode", "--admin-token", "--pid-file",
]);

export function parseDaemonArgs(argv: string[] = process.argv.slice(2), env: NodeJS.ProcessEnv = process.env): DaemonConfig {
  const cli: Record<string, string> = {};
  let disablePidFile = false, help = false;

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
    if (arg === "-h" || arg === "--help") { help = true; continue; }
    if (arg === "--no-pid-file") { disablePidFile = true; delete cli["--pid-file"]; continue; }
    const flagName = arg.includes("=") ? arg.slice(0, arg.indexOf("=")) : arg;
    if (!VALID_CLI_FLAGS.has(flagName)) throw new Error(`Unknown argument: ${arg}`);
    const [val, nextIdx] = takeValue(arg, i);
    if (flagName === "--pid-file") disablePidFile = false;
    cli[flagName] = val;
    i = nextIdx;
  }

  const pick = (flag: string, envKey: string): { src: string; raw: string } | null =>
    cli[flag] !== undefined ? { src: flag, raw: cli[flag]! } : env[envKey] !== undefined ? { src: envKey, raw: env[envKey]! } : null;
  const numOpt = (flag: string, envKey: string, kind: "num" | "pos" | "nonneg", fallback: number): number => {
    const chosen = pick(flag, envKey);
    return chosen ? parseNum(chosen.src, chosen.raw, kind) : fallback;
  };
  const enumOpt = <T extends string>(flag: string, envKey: string, allowed: readonly T[], fallback: T): T => {
    const chosen = pick(flag, envKey);
    return chosen ? parseEnumArg(chosen.src, chosen.raw, allowed) : fallback;
  };

  const socketPath = cli["--socket"] !== undefined ? path.resolve(cli["--socket"]) : defaultSocketPath(env);
  const dbPath = cli["--db"] !== undefined ? (cli["--db"] === ":memory:" ? ":memory:" : path.resolve(cli["--db"])) : defaultDbPath(env);
  const flushDelayMs = numOpt("--flush-ms", "LOOPD_FLUSH_MS", "num", 2);
  const maxBatchSize = numOpt("--max-batch", "LOOPD_MAX_BATCH", "pos", 64);
  const readPoolSize = numOpt("--read-pool", "LOOPD_READ_POOL", "pos", 4);
  const sweepIntervalMs = numOpt("--sweep-interval-ms", "LOOPD_SWEEP_INTERVAL_MS", "nonneg", DEFAULT_SWEEP_INTERVAL_MS);
  const syncMode = enumOpt<WalSyncMode>("--sync", "LOOPD_SYNC", ["normal", "full"], "normal");
  const authMode = enumOpt<AuthMode>("--auth-mode", "LOOPD_AUTH_MODE", ["trusted_local", "enforce"], "trusted_local");
  const adminToken = cli["--admin-token"] !== undefined ? cli["--admin-token"] : env["LOOPD_ADMIN_TOKEN"];
  const pidPathExplicit = cli["--pid-file"] !== undefined ? path.resolve(cli["--pid-file"]) : undefined;

  if (!help && authMode === "enforce" && (!adminToken || !isValidAdminToken(adminToken))) {
    throw new Error("--admin-token (or LOOPD_ADMIN_TOKEN) must be 64 non-zero lowercase hex chars when --auth-mode enforce");
  }

  return {
    socketPath, dbPath, flushDelayMs, maxBatchSize, readPoolSize, sweepIntervalMs, syncMode, authMode,
    ...(adminToken !== undefined ? { adminToken } : {}),
    pidPath: disablePidFile ? undefined : (pidPathExplicit ?? `${socketPath}.pid`), help,
  };
}

export function daemonUsage(): string {
  return [
    "Usage: loopd [options]", "", "Options:",
    "  --socket <path>             Unix domain socket path (env: LOOPD_SOCKET, default: $HOME/.loopd/loopd.sock)",
    "  --db <path>                 SQLite WAL database path (env: LOOPD_DB, default: $HOME/.loopd/loopd.sqlite)",
    "  --flush-ms <n>              Group-commit flush delay in ms (default: 2)",
    "  --max-batch <n>             Max writes per group-commit batch (default: 64)",
    "  --read-pool <n>             Read-only SQLite connection pool size (default: 4)",
    "  --sweep-interval-ms <n>     Periodic lease.sweep_expired interval in ms, 0 disables (env: LOOPD_SWEEP_INTERVAL_MS, default: 5000)",
    "  --sync <normal|full>        SQLite PRAGMA synchronous mode (env: LOOPD_SYNC, default: normal)",
    "  --auth-mode <mode>          Auth mode: trusted_local|enforce (env: LOOPD_AUTH_MODE, default: trusted_local)",
    "  --admin-token <64hex>       Bootstrap admin token required under --auth-mode enforce (env: LOOPD_ADMIN_TOKEN)",
    "  --pid-file <path>           PID file path (default: <socket>.pid)",
    "  --no-pid-file               Disable writing PID file",
    "  -h, --help                  Show this help message",
  ].join("\n");
}

function adaptRouterDispatcher(router: unknown): RpcDispatcher {
  if (typeof router === "function") return router as RpcDispatcher;
  if (typeof router === "object" && router !== null) {
    const obj = router as Record<string, unknown>;
    const fn = typeof obj["dispatch"] === "function" ? obj["dispatch"] : typeof obj["handle"] === "function" ? obj["handle"] : null;
    if (fn) return (method, params, authToken) => (fn as RpcDispatcher).call(router, method, params, authToken);
  }
  throw new Error("createPrimitivesRouter did not return a callable dispatcher");
}

export interface RunningDaemon {
  config: DaemonConfig; wal: WalEngine; watchHub: LedgerWatchHub; server: UdsServer; close: () => Promise<void>;
}

function hasDueSweepWork(wal: WalEngine, now: number): boolean {
  return wal.read((db) => {
    if (db.prepare("SELECT 1 FROM leases WHERE owner IS NOT NULL AND expires_at_ms <= ? LIMIT 1").get(now) !== undefined) return true;
    const hasTimerDue = (table: "tasks" | "goals"): boolean => {
      const rows = db.prepare(`SELECT wait_spec_json FROM ${table} WHERE status = 'waiting_external' AND wait_spec_json IS NOT NULL`).all() as unknown as Array<{ wait_spec_json: string | null }>;
      for (const r of rows) {
        const spec = parseStoredWaitSpec(r.wait_spec_json);
        if (spec && spec.resume_at_ms !== undefined && spec.resume_at_ms <= now && !spec.condition) return true;
      }
      return false;
    };
    return hasTimerDue("tasks") || hasTimerDue("goals");
  });
}

export async function startDaemon(config: DaemonConfig): Promise<RunningDaemon> {
  const sweepIntervalMs = config.sweepIntervalMs ?? DEFAULT_SWEEP_INTERVAL_MS;
  if (!Number.isInteger(sweepIntervalMs) || sweepIntervalMs < 0) throw new Error(`sweepIntervalMs must be a non-negative integer (got '${sweepIntervalMs}')`);
  const syncMode: WalSyncMode = config.syncMode ?? "normal";
  if (syncMode !== "normal" && syncMode !== "full") throw new Error(`syncMode must be 'normal' or 'full' (got '${String(syncMode)}')`);
  const authMode: AuthMode = config.authMode ?? "trusted_local";
  if (authMode !== "trusted_local" && authMode !== "enforce") throw new Error(`authMode must be 'trusted_local' or 'enforce' (got '${String(authMode)}')`);
  let adminTokenSha256: string | undefined;
  if (authMode === "enforce") {
    if (!config.adminToken || !isValidAdminToken(config.adminToken)) {
      const err = new Error("authMode 'enforce' requires a valid 64-hex non-zero adminToken") as NodeJS.ErrnoException;
      err.code = "EINVAL_CONFIG";
      throw err;
    }
    adminTokenSha256 = sha256Hex(config.adminToken);
  }
  const { adminToken: _discardedAdminToken, ...safeConfig } = config;
  const effectiveConfig: DaemonConfig = { ...safeConfig, sweepIntervalMs, syncMode, authMode };

  if (effectiveConfig.dbPath !== ":memory:") fs.mkdirSync(path.dirname(effectiveConfig.dbPath), { recursive: true, mode: 0o700 });
  const wal = new WalEngine(effectiveConfig.dbPath, {
    flushDelayMs: effectiveConfig.flushDelayMs, maxBatchSize: effectiveConfig.maxBatchSize,
    readPoolSize: effectiveConfig.readPoolSize, synchronous: effectiveConfig.syncMode,
  });
  const watchHub = new LedgerWatchHub();
  const unsubscribeCommit = bindWatchHubToStorage(wal, watchHub);
  const router = createPrimitivesRouter(wal, Date.now, { watchHub, authMode, ...(adminTokenSha256 !== undefined ? { adminTokenSha256 } : {}) });
  const dispatch = adaptRouterDispatcher(router);
  const authorizeSystemRpc: SystemRpcAuthorizer = (method, authToken) => router.authorizeSystemRpc(method, authToken);

  let sweepTimer: ReturnType<typeof setInterval> | null = null;
  let sweepInFlight: Promise<void> | null = null;
  let sweepStopped = false, sweepErrors = 0;
  let lastSweepSuccessMs: number | null = null, lastSweepError: string | null = null;

  const stopSweepTimer = (): void => { sweepStopped = true; if (sweepTimer !== null) { clearInterval(sweepTimer); sweepTimer = null; } };
  const drainInFlightSweep = async (): Promise<void> => { if (sweepInFlight !== null) { try { await sweepInFlight; } catch { /* isolate */ } } };

  const server = new UdsServer({
    socketPath: effectiveConfig.socketPath, dbPath: effectiveConfig.dbPath, pidPath: effectiveConfig.pidPath,
    schemaVersion: SCHEMA_VERSION, sweepIntervalMs, authMode, synchronous: wal.stats().synchronous,
    dispatch, authorizeSystemRpc,
    getStorageStats: () => ({ ...wal.stats(), sweep_errors: sweepErrors, last_sweep_success_ms: lastSweepSuccessMs, last_sweep_error: lastSweepError }),
    onShuttingDown: () => { stopSweepTimer(); watchHub.abortAll("Daemon is shutting down"); },
    onFlush: async () => { stopSweepTimer(); await drainInFlightSweep(); await wal.flush(); },
    onShutdown: async () => { stopSweepTimer(); await drainInFlightSweep(); unsubscribeCommit(); watchHub.abortAll("Daemon is shutting down"); await wal.close(); },
  });

  try {
    await server.start();
  } catch (err) {
    stopSweepTimer(); unsubscribeCommit(); watchHub.abortAll("Daemon failed to start"); await wal.close();
    throw err;
  }

  if (sweepIntervalMs > 0) {
    sweepTimer = setInterval(() => {
      if (sweepStopped || sweepInFlight !== null || wal.isClosed) return;
      let due = false;
      try { due = hasDueSweepWork(wal, Date.now()); } catch (err) {
        sweepErrors += 1; lastSweepError = err instanceof Error ? err.message : String(err); return;
      }
      if (!due) { lastSweepSuccessMs = Date.now(); lastSweepError = null; return; }
      if (sweepStopped || wal.isClosed) return;
      const run: Promise<void> = Promise.resolve()
        .then(() => router.runInternalSweep())
        .then(
          () => { lastSweepSuccessMs = Date.now(); lastSweepError = null; },
          (err) => { sweepErrors += 1; lastSweepError = err instanceof Error ? err.message : String(err); },
        )
        .finally(() => { if (sweepInFlight === run) sweepInFlight = null; });
      sweepInFlight = run;
    }, sweepIntervalMs);
    sweepTimer.unref();
  }

  return { config: effectiveConfig, wal, watchHub, server, close: () => server.close() };
}

async function main(): Promise<void> {
  let config: DaemonConfig;
  try { config = parseDaemonArgs(process.argv.slice(2), process.env); } catch (err) {
    process.stderr.write(`loopd: ${err instanceof Error ? err.message : String(err)}\n`);
    process.exitCode = 2;
    return;
  }
  if (config.help) { process.stdout.write(`${daemonUsage()}\n`); return; }
  let daemon: RunningDaemon;
  try { daemon = await startDaemon(config); } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    process.stderr.write(`loopd: failed to start${code ? ` (${code})` : ""}: ${err instanceof Error ? err.message : String(err)}\n`);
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
  try { return fs.realpathSync(entry) === fs.realpathSync(fileURLToPath(import.meta.url)); } catch { return path.resolve(entry) === path.resolve(fileURLToPath(import.meta.url)); }
}

if (isMainModule()) void main();
