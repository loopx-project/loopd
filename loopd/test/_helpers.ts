import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

import {
  LoopdError,
  codePointCompare,
  createPrimitivesRouter,
  sha256Hex,
  type AuthLeaseResult,
  type GoalRecord,
  type PrimitivesRouterOptions,
  type StorageBackend,
  type TaskRecord,
} from "../src/primitives/index.ts";

type PrimitivesRouter = ReturnType<typeof createPrimitivesRouter>;
import { NdjsonLineParser, parseRpcResponse, type RpcResponse } from "../src/server/index.ts";
import { SCHEMA_TABLES, WalEngine, initSchema, migrateSchema } from "../src/storage/index.ts";

export const V2_SCHEMA_DDL = `
CREATE TABLE goals (id TEXT PRIMARY KEY, title TEXT NOT NULL, spec_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'draft', version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, wait_spec_json TEXT, max_no_progress_turns INTEGER NOT NULL DEFAULT 0, no_progress_streak INTEGER NOT NULL DEFAULT 0);
CREATE TABLE tasks (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, title TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'pending', owner TEXT, lease_fencing_token INTEGER, superseded_by TEXT, version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, wait_spec_json TEXT, attempt_count INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3, not_before_ms INTEGER NOT NULL DEFAULT 0, last_failure_class TEXT);
CREATE TABLE task_deps (task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, depends_on_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, PRIMARY KEY (task_id, depends_on_id));
CREATE TABLE leases (resource_key TEXT PRIMARY KEY, owner TEXT, fencing_token INTEGER NOT NULL DEFAULT 0, expires_at_ms INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL);
CREATE TABLE turns (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, task_id TEXT, agent_id TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'running', effect_id TEXT UNIQUE, result_json TEXT, started_at_ms INTEGER NOT NULL, settled_at_ms INTEGER, failure_class TEXT, progress_made INTEGER NOT NULL DEFAULT 1);
CREATE TABLE ledger_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, turn_id TEXT, kind TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}', digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
CREATE TABLE budgets (goal_id TEXT PRIMARY KEY, limit_units INTEGER NOT NULL, spent_units INTEGER NOT NULL DEFAULT 0, reserved_units INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL);
CREATE TABLE budget_entries (effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE, turn_id TEXT, todo_id TEXT, replan_id TEXT, effect_ref TEXT, units INTEGER NOT NULL, kind TEXT NOT NULL, request_digest TEXT NOT NULL, voided INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL);
CREATE TABLE budget_reservations (effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE, turn_id TEXT, units INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'active', request_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, resolved_at_ms INTEGER);
CREATE TABLE verifier_gates (id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, name TEXT NOT NULL, required INTEGER NOT NULL DEFAULT 1, spec_json TEXT NOT NULL DEFAULT '{}', created_at_ms INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'automated', task_id TEXT);
CREATE TABLE verifier_results (id TEXT PRIMARY KEY, gate_id TEXT NOT NULL REFERENCES verifier_gates(id) ON DELETE CASCADE, goal_id TEXT NOT NULL, turn_id TEXT, passed INTEGER NOT NULL, evidence_json TEXT NOT NULL DEFAULT '{}', created_at_ms INTEGER NOT NULL, decision TEXT, actor TEXT, note TEXT, effect_id TEXT);
CREATE TABLE idempotency_receipts (effect_id TEXT PRIMARY KEY, request_digest TEXT NOT NULL, response_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL);
`;

export const V3_SCHEMA_DDL = `${V2_SCHEMA_DDL}
CREATE TABLE board_members (goal_id TEXT NOT NULL, agent_id TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'worker', state TEXT NOT NULL DEFAULT 'working', channels_json TEXT NOT NULL DEFAULT '["main"]', parked_since_seq INTEGER, mentions_only INTEGER NOT NULL DEFAULT 1, last_read_seq INTEGER NOT NULL DEFAULT 0, last_post_seq INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL, PRIMARY KEY (goal_id, agent_id));
CREATE TABLE board_messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, channel TEXT NOT NULL DEFAULT 'main', sender TEXT NOT NULL, mentions_json TEXT NOT NULL DEFAULT '[]', kind TEXT NOT NULL DEFAULT 'update', refs_json TEXT NOT NULL DEFAULT '[]', artifacts_json TEXT NOT NULL DEFAULT '[]', visibility TEXT NOT NULL DEFAULT 'public', body TEXT NOT NULL, effect_id TEXT, created_at_ms INTEGER NOT NULL);
`;

export async function assertSchemaMigrationParity(wal: WalEngine): Promise<void> {
  await wal.enqueueWrite((db) => {
    initSchema(db);
    migrateSchema(db);
  });
  const tables = wal.read((db) =>
    (db.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name").all() as Array<{ name: string }>).map((r) => r.name),
  );
  assert.deepEqual(tables, [...SCHEMA_TABLES].sort(codePointCompare));

  const fresh = new DatabaseSync(":memory:");
  try {
    initSchema(fresh);
    for (const t of SCHEMA_TABLES) {
      const freshCols = (fresh.prepare(`PRAGMA table_info(${t})`).all() as Array<{ name: string }>).map((r) => r.name);
      const migCols = wal.read((db) => (db.prepare(`PRAGMA table_info(${t})`).all() as Array<{ name: string }>).map((r) => r.name));
      assert.deepEqual(migCols, freshCols, `column parity mismatch on ${t}`);
    }
  } finally {
    fresh.close();
  }
}

export function makeTempDir(prefix = "loopd-test-"): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

export function cleanupTempDir(dir: string): void {
  fs.rmSync(dir, { recursive: true, force: true });
}

export async function expectLoopdError(
  promise: Promise<unknown>,
  expectedCode: string,
  expectedReason?: string,
): Promise<LoopdError> {
  try {
    await promise;
    assert.fail(`Expected LoopdError(${expectedCode}), but succeeded`);
  } catch (err) {
    assert.ok(err instanceof LoopdError, `Expected LoopdError, got ${String(err)}`);
    assert.equal(err.code, expectedCode, `Expected ${expectedCode}, got ${err.code}: ${err.message}`);
    if (expectedReason !== undefined) {
      assert.equal(err.details?.["reason"], expectedReason, `Expected reason ${expectedReason}, got ${String(err.details?.["reason"])}`);
    }
    return err;
  }
}
export const expectErr = expectLoopdError;

export function latestGoalSeq(db: DatabaseSync, goalId: string): number {
  const row = db.prepare("SELECT COALESCE(MAX(seq), 0) AS seq FROM ledger_events WHERE goal_id = ?").get(goalId) as { seq: number };
  return row.seq;
}

export interface RouterHelpers {
  call<T = Record<string, unknown>>(method: string, params?: Record<string, unknown>, authToken?: string): Promise<T>;
  err(method: string, params: Record<string, unknown>, code: string, reason?: string, authToken?: string): Promise<LoopdError>;
  getGoal(id: string, authToken?: string): Promise<GoalRecord>;
  getTask(id: string, authToken?: string): Promise<TaskRecord>;
  getBudget(goalId: string, authToken?: string): Promise<{ limit_units: number; spent_units: number; reserved_units: number; remaining_units: number }>;
  acquireAndClaim(
    taskId: string,
    owner: string | undefined,
    ttlMs?: number,
    authToken?: string,
  ): Promise<{ fencingToken: number; lease: { fencing_token: number; owner: string | null }; task: TaskRecord }>;
  startLeasedTurn(opts: {
    goalId: string;
    taskId: string;
    turnId: string;
    owner: string;
    ttlMs?: number;
    reserveUnits?: number;
    reserveEffectId?: string;
  }): Promise<number>;
}

function attachRouterHelpers(router: PrimitivesRouter): RouterHelpers {
  const call = <T = Record<string, unknown>>(method: string, params: Record<string, unknown> = {}, authToken?: string): Promise<T> =>
    router.dispatch(method, params, authToken) as Promise<T>;
  const err = (method: string, params: Record<string, unknown>, code: string, reason?: string, authToken?: string): Promise<LoopdError> =>
    expectLoopdError(router.dispatch(method, params, authToken), code, reason);
  const getGoal = async (id: string, authToken?: string) => (await call<{ goal: GoalRecord }>("goal.get", { id }, authToken)).goal;
  const getTask = async (id: string, authToken?: string) => (await call<{ task: TaskRecord }>("task.get", { id }, authToken)).task;
  const getBudget = async (goalId: string, authToken?: string) =>
    (await call<{ budget: { limit_units: number; spent_units: number; reserved_units: number; remaining_units: number } }>("budget.status", { goal_id: goalId }, authToken)).budget;

  const acquireAndClaim = async (taskId: string, owner: string | undefined, ttlMs = 10_000, authToken?: string) => {
    const lParams: Record<string, unknown> = { resource_key: `task:${taskId}`, ttl_ms: ttlMs };
    if (owner !== undefined) lParams["owner"] = owner;
    const { lease } = await call<{ lease: { fencing_token: number; owner: string | null } }>("lease.acquire", lParams, authToken);
    const cParams: Record<string, unknown> = { id: taskId, fencing_token: lease.fencing_token };
    if (owner !== undefined) cParams["owner"] = owner;
    const { task } = await call<{ task: TaskRecord }>("task.claim", cParams, authToken);
    return { fencingToken: lease.fencing_token, lease, task };
  };

  const startLeasedTurn = async (opts: {
    goalId: string;
    taskId: string;
    turnId: string;
    owner: string;
    ttlMs?: number;
    reserveUnits?: number;
    reserveEffectId?: string;
  }): Promise<number> => {
    const { fencingToken } = await acquireAndClaim(opts.taskId, opts.owner, opts.ttlMs ?? 10_000);
    await call("turn.begin", { id: opts.turnId, goal_id: opts.goalId, task_id: opts.taskId, agent_id: opts.owner });
    if (opts.reserveUnits !== undefined) {
      await call("budget.admit", {
        goal_id: opts.goalId,
        turn_id: opts.turnId,
        units: opts.reserveUnits,
        reserve: true,
        effect_id: opts.reserveEffectId ?? `res-${opts.turnId}`,
      });
    }
    return fencingToken;
  };

  return { call, err, getGoal, getTask, getBudget, acquireAndClaim, startLeasedTurn };
}

export function createTestEnv(initialTimeMs = 1_000_000) {
  const db = new DatabaseSync(":memory:");
  db.exec("PRAGMA foreign_keys = ON;");
  initSchema(db);
  let nowMs = initialTimeMs, writes = 0, reads = 0;

  const storage: StorageBackend = {
    async enqueueWrite<T>(fn: (d: DatabaseSync) => T): Promise<T> {
      db.exec("SAVEPOINT sp_test");
      try {
        const res = fn(db);
        db.exec("RELEASE sp_test");
        writes += 1;
        return res;
      } catch (e) {
        db.exec("ROLLBACK TO sp_test");
        db.exec("RELEASE sp_test");
        throw e;
      }
    },
    read<T>(fn: (d: DatabaseSync) => T): T {
      reads += 1;
      return fn(db);
    },
    stats() {
      return { opsCommitted: writes, totalReads: reads };
    },
  };

  const clock = () => nowMs;
  const setClock = (t: number) => { nowMs = t; };
  const advanceClock = (ms: number) => { nowMs += ms; };
  const router = createPrimitivesRouter(storage, clock);
  return { db, storage, router, clock, setClock, advanceClock, ...attachRouterHelpers(router) };
}

export function createWalEnv(
  initialTimeMs = 100_000,
  flushDelayMs = 0,
  opts?: { dbPath?: string; adminToken?: string; routerOpts?: PrimitivesRouterOptions },
) {
  const wal = new WalEngine(opts?.dbPath ?? ":memory:", { flushDelayMs, maxBatchSize: 64 });
  let now = initialTimeMs;
  const clock = () => now;
  const setClock = (t: number) => { now = t; };
  const advanceClock = (ms: number) => { now += ms; };
  const routerOpts: PrimitivesRouterOptions | undefined = opts?.adminToken
    ? { authMode: "enforce", adminTokenSha256: sha256Hex(opts.adminToken), ...opts.routerOpts }
    : opts?.routerOpts;
  const router = createPrimitivesRouter(wal, clock, routerOpts);
  const helpers = attachRouterHelpers(router);
  const mint = (principal: string, scopes: string[], ttlMs?: number) => {
    const p: Record<string, unknown> = { principal, scopes };
    if (ttlMs !== undefined) p["ttl_ms"] = ttlMs;
    return helpers.call<AuthLeaseResult>("auth.lease", p, opts?.adminToken);
  };
  return { wal, router, clock, setClock, advanceClock, mint, ...helpers };
}

export function sendUdsRaw(
  socketPath: string,
  payload: string,
  opts?: { pauseMs?: number; halfClose?: boolean },
): Promise<RpcResponse[]> {
  return new Promise((resolve, reject) => {
    const sock = net.createConnection({ path: socketPath });
    const parser = new NdjsonLineParser();
    const out: RpcResponse[] = [];
    sock.once("connect", () => {
      if (opts?.pauseMs) sock.pause();
      if (opts?.halfClose ?? true) sock.end(payload);
      else sock.write(payload);
      if (opts?.pauseMs) setTimeout(() => sock.resume(), opts.pauseMs);
    });
    sock.on("data", (chunk: Buffer) => {
      for (const item of parser.push(chunk)) {
        if (item.kind === "line") out.push(parseRpcResponse(item.line));
      }
    });
    sock.once("end", () => resolve(out));
    sock.once("error", reject);
  });
}
