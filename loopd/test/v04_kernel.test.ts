import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  LoopdError,
  PRIMITIVE_METHODS,
  codePointCompare,
  createPrimitivesRouter,
  sha256Hex,
  type AuthLeaseResult,
  type AuthRevokeResult,
  type AuthStatusResult,
  type BoardMessageRecord,
  type GoalRecord,
  type RunawaySignal,
  type TaskRecord,
  type VerifierEvaluationRecord,
  type VerifierGateRecord,
  type VerifierResultRecord,
} from "../src/primitives/index.ts";
import {
  DEFAULT_SWEEP_INTERVAL_MS,
  daemonUsage,
  parseDaemonArgs,
  startDaemon,
} from "../src/server/daemon.ts";
import { UdsClient, callUdsRpc } from "../src/server/index.ts";
import {
  SCHEMA_TABLES,
  SCHEMA_VERSION,
  WalEngine,
  initSchema,
  migrateSchema,
} from "../src/storage/index.ts";

const DAEMON_TS = fileURLToPath(new URL("../src/server/daemon.ts", import.meta.url));
const VALID_SHA = "0123456789abcdef".repeat(4);
const VALID_ARTIFACT_URI = `artifact://sha256/${VALID_SHA}/manifest.json`;
const VALID_ARTIFACT_BARE = `artifact://sha256/${VALID_SHA}`;

function makeTempDir(prefix = "ld-v04-"): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function createWalEnv(initialTimeMs = 100_000, flushDelayMs = 0) {
  const wal = new WalEngine(":memory:", { flushDelayMs, maxBatchSize: 64 });
  let now = initialTimeMs;
  const clock = () => now;
  const advanceClock = (ms: number) => { now += ms; };
  const router = createPrimitivesRouter(wal, clock);
  return { wal, router, clock, advanceClock };
}

async function expectErr(promise: Promise<unknown>, code: string): Promise<LoopdError> {
  try {
    await promise;
    assert.fail(`Expected LoopdError(${code}), but succeeded`);
  } catch (err) {
    assert.ok(err instanceof LoopdError, `Expected LoopdError, got ${String(err)}`);
    assert.equal(err.code, code, `Expected ${code}, got ${err.code}: ${err.message}`);
    return err;
  }
}

const V3_SCHEMA_DDL = `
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
CREATE TABLE board_members (goal_id TEXT NOT NULL, agent_id TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'worker', state TEXT NOT NULL DEFAULT 'working', channels_json TEXT NOT NULL DEFAULT '["main"]', parked_since_seq INTEGER, mentions_only INTEGER NOT NULL DEFAULT 1, last_read_seq INTEGER NOT NULL DEFAULT 0, last_post_seq INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL, PRIMARY KEY (goal_id, agent_id));
CREATE TABLE board_messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, channel TEXT NOT NULL DEFAULT 'main', sender TEXT NOT NULL, mentions_json TEXT NOT NULL DEFAULT '[]', kind TEXT NOT NULL DEFAULT 'update', refs_json TEXT NOT NULL DEFAULT '[]', artifacts_json TEXT NOT NULL DEFAULT '[]', visibility TEXT NOT NULL DEFAULT 'public', body TEXT NOT NULL, effect_id TEXT, created_at_ms INTEGER NOT NULL);
`;

test("v0.4 schema: lossless v3->v5 migration, 15 tables, 42 primitive RPCs, column parity", async () => {
  assert.equal(SCHEMA_VERSION, 5);
  assert.equal(SCHEMA_TABLES.length, 15);
  assert.equal(PRIMITIVE_METHODS.length, 42);
  for (const method of ["verify.list_results", "auth.status", "auth.lease", "auth.revoke"]) {
    assert.ok((PRIMITIVE_METHODS as readonly string[]).includes(method), `missing ${method}`);
  }

  const dir = makeTempDir();
  const dbPath = path.join(dir, "v3_to_v4.sqlite");
  try {
    const v3 = new DatabaseSync(dbPath);
    v3.exec(V3_SCHEMA_DDL);
    v3.prepare("INSERT INTO goals (id, title, status, created_at_ms, updated_at_ms) VALUES ('g-v3', 'Preserved V3', 'active', 100, 100)").run();
    v3.prepare("INSERT INTO tasks (id, goal_id, title, status, created_at_ms, updated_at_ms) VALUES ('t-v3', 'g-v3', 'Legacy Task', 'pending', 100, 100)").run();
    v3.prepare("INSERT INTO verifier_gates (id, goal_id, name, kind, task_id, created_at_ms) VALUES ('gate-v3', 'g-v3', 'Human', 'human', 't-v3', 100)").run();
    v3.prepare("INSERT INTO verifier_results (id, gate_id, goal_id, passed, evidence_json, created_at_ms, actor) VALUES ('vr-v3', 'gate-v3', 'g-v3', 1, '{}', 100, 'alice')").run();
    v3.close();

    const wal = new WalEngine(dbPath);
    try {
      await wal.enqueueWrite((db) => { initSchema(db); migrateSchema(db); });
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
      } finally { fresh.close(); }

      const migratedTask = wal.read((db) => db.prepare("SELECT role, tags_json FROM tasks WHERE id = 't-v3'").get() as { role: string; tags_json: string });
      assert.equal(migratedTask.role, "");
      assert.equal(migratedTask.tags_json, "[]");
      const migratedRes = wal.read((db) => db.prepare("SELECT actor, subject_sha, artifact_refs_json FROM verifier_results WHERE id = 'vr-v3'").get() as { actor: string; subject_sha: string | null; artifact_refs_json: string });
      assert.equal(migratedRes.actor, "alice");
      assert.equal(migratedRes.subject_sha, null);
      assert.equal(migratedRes.artifact_refs_json, "[]");
    } finally { await wal.close(); }
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test("v0.4 daemon: --sweep-interval-ms parsing, automatic lease reclaim, disable=0, and clean SIGTERM teardown", async () => {
  assert.equal(DEFAULT_SWEEP_INTERVAL_MS, 5000);
  assert.equal(parseDaemonArgs([], {}).sweepIntervalMs, 5000);
  assert.equal(parseDaemonArgs(["--sweep-interval-ms", "150"], {}).sweepIntervalMs, 150);
  assert.equal(parseDaemonArgs(["--sweep-interval-ms=0"], {}).sweepIntervalMs, 0);
  assert.equal(parseDaemonArgs([], { LOOPD_SWEEP_INTERVAL_MS: "250" }).sweepIntervalMs, 250);
  assert.throws(() => parseDaemonArgs(["--sweep-interval-ms", "-1"], {}), /non-negative integer/);
  assert.throws(() => parseDaemonArgs(["--sweep-interval-ms", "1.5"], {}), /non-negative integer/);
  assert.throws(() => parseDaemonArgs(["--sweep-interval-ms", "abc"], {}), /non-negative integer/);
  assert.ok(daemonUsage().includes("--sweep-interval-ms"));

  const dir = makeTempDir();
  try {
    // 1. Enabled periodic sweep (60ms): automatically reclaims expired lease + orphans turn + releases reservation + wakes timer-only wait
    const sock1 = path.join(dir, "d1.sock");
    const db1 = path.join(dir, "d1.sqlite");
    const d1 = await startDaemon({
      socketPath: sock1, dbPath: db1, flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2,
      sweepIntervalMs: 60, pidPath: `${sock1}.pid`, help: false,
    });
    const c1 = await UdsClient.connect(sock1, 5000);
    try {
      const health = await c1.call("system.health");
      assert.equal(health.ok, true);
      if (health.ok) {
        const res = health.result as Record<string, unknown>;
        assert.equal(res["schema_version"], 5);
        assert.equal(res["sweep_interval_ms"], 60);
      }
      await c1.call("goal.create", { id: "g1", title: "AutoSweep", status: "active" });
      await c1.call("budget.configure", { goal_id: "g1", limit_units: 100 });
      await c1.call("task.add", { id: "t1", goal_id: "g1", title: "Lease Task" });
      await c1.call("task.add", { id: "t-timer", goal_id: "g1", title: "Timer Wait" });
      await c1.call("task.add", { id: "t-cond", goal_id: "g1", title: "Cond Wait" });

      const leaseResp = await c1.call("lease.acquire", { resource_key: "task:t1", owner: "dead-worker", ttl_ms: 80 });
      assert.equal(leaseResp.ok, true);
      const token = ((leaseResp.ok ? leaseResp.result : {}) as { lease: { fencing_token: number } }).lease.fencing_token;
      await c1.call("task.claim", { id: "t1", owner: "dead-worker", fencing_token: token });
      await c1.call("turn.begin", { id: "turn-1", goal_id: "g1", task_id: "t1", agent_id: "dead-worker" });
      await c1.call("budget.admit", { goal_id: "g1", turn_id: "turn-1", units: 40, reserve: true, effect_id: "res-1" });
      await c1.call("task.wait", { id: "t-timer", status: "waiting_external", wait_spec: { resume_at_ms: Date.now() + 80, reason: "cooldown" } });
      await c1.call("task.wait", { id: "t-cond", status: "waiting_external", wait_spec: { condition: "ci_green" } });

      // Wait up to 1.5s WITHOUT calling lease.sweep_expired manually!
      let reclaimed = false;
      for (const deadline = Date.now() + 1500; Date.now() < deadline; ) {
        const tg = await c1.call("task.get", { id: "t1" });
        const tw = await c1.call("task.get", { id: "t-timer" });
        if (tg.ok && tw.ok) {
          const t1Rec = (tg.result as { task: TaskRecord }).task;
          const twRec = (tw.result as { task: TaskRecord }).task;
          if (t1Rec.status === "pending" && t1Rec.last_failure_class === "outcome_unknown" && twRec.status === "pending") {
            reclaimed = true;
            break;
          }
        }
        await new Promise((r) => setTimeout(r, 30));
      }
      assert.equal(reclaimed, true, "periodic daemon sweep did not reclaim expired lease and resume timer wait");

      const budgetResp = await c1.call("budget.status", { goal_id: "g1" });
      assert.equal(budgetResp.ok, true);
      if (budgetResp.ok) assert.equal((budgetResp.result as { budget: { reserved_units: number } }).budget.reserved_units, 0);

      const condResp = await c1.call("task.get", { id: "t-cond" });
      assert.equal(condResp.ok, true);
      if (condResp.ok) assert.equal((condResp.result as { task: TaskRecord }).task.status, "waiting_external");

      // Shutdown cleanly without timer leak
      const sd = await callUdsRpc({ socketPath: sock1, method: "system.shutdown" });
      assert.equal(sd.ok, true);
      await d1.server.waitUntilClosed();
    } finally {
      c1.close();
      await d1.close();
    }

    // 2. Disabled sweep (--sweep-interval-ms 0): expired lease stays claimed until manual sweep
    const sock2 = path.join(dir, "d2.sock");
    const db2 = path.join(dir, "d2.sqlite");
    const d2 = await startDaemon({
      socketPath: sock2, dbPath: db2, flushDelayMs: 1, maxBatchSize: 32, readPoolSize: 2,
      sweepIntervalMs: 0, pidPath: `${sock2}.pid`, help: false,
    });
    try {
      const h2 = await callUdsRpc({ socketPath: sock2, method: "system.health" });
      assert.equal(h2.ok, true);
      if (h2.ok) assert.equal((h2.result as Record<string, unknown>)["sweep_interval_ms"], 0);
      await callUdsRpc({ socketPath: sock2, method: "goal.create", params: { id: "g2", title: "NoSweep", status: "active" } });
      await callUdsRpc({ socketPath: sock2, method: "task.add", params: { id: "t2", goal_id: "g2", title: "Stay Claimed" } });
      const l2 = await callUdsRpc({ socketPath: sock2, method: "lease.acquire", params: { resource_key: "task:t2", owner: "w1", ttl_ms: 40 } });
      assert.equal(l2.ok, true);
      const tok2 = ((l2.ok ? l2.result : {}) as { lease: { fencing_token: number } }).lease.fencing_token;
      await callUdsRpc({ socketPath: sock2, method: "task.claim", params: { id: "t2", owner: "w1", fencing_token: tok2 } });
      await new Promise((r) => setTimeout(r, 150));
      const t2Resp = await callUdsRpc({ socketPath: sock2, method: "task.get", params: { id: "t2" } });
      assert.equal(t2Resp.ok, true);
      if (t2Resp.ok) assert.equal((t2Resp.result as { task: TaskRecord }).task.status, "claimed");
    } finally {
      await d2.close();
    }

    // 3. Subprocess SIGTERM exits cleanly with code 0 when periodic sweep timer is active (no timer leak)
    const sock3 = path.join(dir, "d3.sock");
    const db3 = path.join(dir, "d3.sqlite");
    const child = spawn(
      process.execPath,
      ["--no-warnings", "--experimental-sqlite", "--experimental-strip-types", DAEMON_TS, "--socket", sock3, "--db", db3, "--sweep-interval-ms", "50", "--no-pid-file"],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    try {
      let ready = false;
      for (const deadline = Date.now() + 5000; Date.now() < deadline; ) {
        try {
          const h = await callUdsRpc({ socketPath: sock3, method: "system.health", timeoutMs: 500 });
          if (h.ok) { ready = true; break; }
        } catch { await new Promise((r) => setTimeout(r, 25)); }
      }
      assert.equal(ready, true);
      const t0 = Date.now();
      child.kill("SIGTERM");
      const code = await new Promise<number | null>((resolve) => child.once("exit", (c) => resolve(c)));
      assert.equal(code, 0);
      assert.ok(Date.now() - t0 < 2000, "daemon SIGTERM teardown stalled on sweep timer");
      assert.equal(fs.existsSync(sock3), false);
    } finally {
      if (child.exitCode === null) child.kill("SIGKILL");
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("v0.4 task routing: role/tags normalization, task.list filters + ready_only, and task.claim role enforcement", async () => {
  const { wal, router } = createWalEnv();
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Routing Goal", status: "active" });

    // Validation errors
    await expectErr(router.dispatch("task.add", { goal_id: "g1", title: "BadRole", role: 123 }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("task.add", { goal_id: "g1", title: "BadTags", tags: "go" }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("task.add", { goal_id: "g1", title: "BadTagItem", tags: ["ok", 42] }), "INVALID_ARGUMENT");

    const b1 = (await router.dispatch("task.add", {
      id: "t-build", goal_id: "g1", title: "Build API", role: "  builder  ", tags: [" go ", "backend", "go", "  ", ""],
    })) as { task: TaskRecord };
    assert.equal(b1.task.role, "builder");
    assert.deepEqual(b1.task.tags, ["go", "backend"]);

    await router.dispatch("task.add", {
      id: "t-rev-blocked", goal_id: "g1", title: "Review API", role: "reviewer", tags: ["review", "go"], depends_on: ["t-build"],
    });
    await router.dispatch("task.add", {
      id: "t-rev-ready", goal_id: "g1", title: "Review Docs", role: "reviewer", tags: ["review", "docs"],
    });
    await router.dispatch("task.add", {
      id: "t-any", goal_id: "g1", title: "General Task", tags: ["ops"],
    });

    // Role filter
    const listBuilder = (await router.dispatch("task.list", { goal_id: "g1", role: "builder" })) as { tasks: TaskRecord[] };
    assert.deepEqual(listBuilder.tasks.map((t) => t.id), ["t-build"]);

    // Tag filter
    const listGo = (await router.dispatch("task.list", { goal_id: "g1", tag: "go" })) as { tasks: TaskRecord[] };
    assert.deepEqual(listGo.tasks.map((t) => t.id), ["t-build", "t-rev-blocked"]);

    // Composable role + tag + ready_only
    const readyReview = (await router.dispatch("task.list", {
      goal_id: "g1", role: "reviewer", tag: "review", ready_only: true,
    })) as { tasks: TaskRecord[] };
    assert.deepEqual(readyReview.tasks.map((t) => t.id), ["t-rev-ready"]);

    // task.claim role enforcement
    const errMismatch = await expectErr(
      router.dispatch("task.claim", { id: "t-rev-ready", owner: "worker-1", role: "builder" }),
      "CONFLICT",
    );
    assert.equal(errMismatch.details?.required_role, "reviewer");
    assert.equal(errMismatch.details?.caller_role, "builder");

    // Matching role succeeds
    const claimedRev = (await router.dispatch("task.claim", { id: "t-rev-ready", owner: "rev-1", role: "reviewer" })) as { task: TaskRecord };
    assert.equal(claimedRev.task.status, "claimed");

    // Unrestricted task (role === '') accepts any caller role
    const claimedAny = (await router.dispatch("task.claim", { id: "t-any", owner: "worker-1", role: "builder" })) as { task: TaskRecord };
    assert.equal(claimedAny.task.status, "claimed");

    // Omitting role on restricted task remains backward-compatible
    const claimedCompat = (await router.dispatch("task.claim", { id: "t-build", owner: "worker-1" })) as { task: TaskRecord };
    assert.equal(claimedCompat.task.status, "claimed");

    // Supersede preserves role and tags
    const sup = (await router.dispatch("task.supersede", { id: "t-build", title: "Build API v2" })) as { replacement: TaskRecord };
    assert.equal(sup.replacement.role, "builder");
    assert.deepEqual(sup.replacement.tags, ["go", "backend"]);
  } finally { await wal.close(); }
});

test("v0.4 verify: anti-self-review, artifact URI validation, verify.list_results, and stale expected_subject_sha", async () => {
  const { wal, router, advanceClock } = createWalEnv();
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Verify Integrity", status: "active" });
    await router.dispatch("task.add", { id: "t1", goal_id: "g1", title: "Implement feature" });
    await router.dispatch("task.claim", { id: "t1", owner: "builder-1" });
    await router.dispatch("turn.begin", { id: "turn-1", goal_id: "g1", task_id: "t1", agent_id: "turn-author-1" });

    // Gate defaults: human -> require_independent_reviewer=true; automated -> false unless set true
    const gAutoDefault = (await router.dispatch("verify.register_gate", {
      id: "g-auto", goal_id: "g1", name: "Unit Tests", kind: "automated", task_id: "t1",
    })) as { gate: VerifierGateRecord };
    assert.equal(gAutoDefault.gate.require_independent_reviewer, false);

    const gAutoInd = (await router.dispatch("verify.register_gate", {
      id: "g-ind", goal_id: "g1", name: "Independent Code Review", kind: "automated", task_id: "t1",
      require_independent_reviewer: true,
    })) as { gate: VerifierGateRecord };
    assert.equal(gAutoInd.gate.require_independent_reviewer, true);

    const gHuman = (await router.dispatch("verify.register_gate", {
      id: "g-human", goal_id: "g1", name: "Human Signoff", kind: "human", task_id: "t1",
    })) as { gate: VerifierGateRecord };
    assert.equal(gHuman.gate.require_independent_reviewer, true);

    // Invalid artifact:// URIs rejected with INVALID_ARGUMENT
    await expectErr(
      router.dispatch("verify.record_result", { gate_id: "g-auto", passed: true, artifact_refs: ["artifact://sha256/short"] }),
      "INVALID_ARGUMENT",
    );
    await expectErr(
      router.dispatch("verify.record_result", { gate_id: "g-auto", passed: true, artifact_refs: [`artifact://sha256/${"A".repeat(64)}`] }),
      "INVALID_ARGUMENT",
    );
    await expectErr(
      router.dispatch("verify.record_result", { gate_id: "g-auto", passed: true, artifact_refs: [`artifact://sha256/${VALID_SHA}/../escape`] }),
      "INVALID_ARGUMENT",
    );

    // Anti-self-review on verify.record_result: omitted actor, owner match, whitespace spoof, turn author match ALL rejected with GATE_FAILED!
    const errOmitted = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "g-ind", passed: true, subject_sha: "sha-v1" }),
      "GATE_FAILED",
    );
    assert.ok(errOmitted.message.includes("SELF_REVIEW_FORBIDDEN"));

    const errOwner = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "g-ind", passed: true, actor: "builder-1", subject_sha: "sha-v1" }),
      "GATE_FAILED",
    );
    assert.ok(errOwner.message.includes("SELF_REVIEW_FORBIDDEN"));

    const errTrimSpoof = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "g-ind", passed: true, actor: "  builder-1  ", subject_sha: "sha-v1" }),
      "GATE_FAILED",
    );
    assert.ok(errTrimSpoof.message.includes("SELF_REVIEW_FORBIDDEN"));

    const errTurnAuthor = await expectErr(
      router.dispatch("verify.record_result", { gate_id: "g-ind", passed: true, actor: "turn-author-1", subject_sha: "sha-v1" }),
      "GATE_FAILED",
    );
    assert.ok(errTurnAuthor.message.includes("SELF_REVIEW_FORBIDDEN"));

    // v0.5 Sec 2.5: allow_self_review=true CANNOT override an explicitly independent gate!
    const errAllowBypass = await expectErr(
      router.dispatch("verify.record_result", {
        gate_id: "g-ind", passed: false, actor: "builder-1", allow_self_review: true, subject_sha: "sha-v0",
      }),
      "GATE_FAILED",
    );
    assert.ok(errAllowBypass.message.includes("SELF_REVIEW_FORBIDDEN"));

    // Independent reviewer succeeds with valid artifact_refs
    advanceClock(100);
    const revPass = (await router.dispatch("verify.record_result", {
      gate_id: "g-ind", passed: true, actor: "reviewer-1", subject_sha: "sha-v1",
      artifact_refs: [VALID_ARTIFACT_URI, VALID_ARTIFACT_BARE, "reports/summary.txt"],
      evidence: { notes: "looks good" },
    })) as { result: VerifierResultRecord };
    assert.equal(revPass.result.actor, "reviewer-1");
    assert.equal(revPass.result.subject_sha, "sha-v1");
    assert.deepEqual(revPass.result.artifact_refs, [VALID_ARTIFACT_URI, VALID_ARTIFACT_BARE, "reports/summary.txt"]);

    // Anti-self-review on verify.decide_human
    const errHumanSelf = await expectErr(
      router.dispatch("verify.decide_human", {
        gate_id: "g-human", decision: "approve", actor: "builder-1", effect_id: "eff-self", subject_sha: "sha-v1",
      }),
      "GATE_FAILED",
    );
    assert.ok(errHumanSelf.message.includes("SELF_REVIEW_FORBIDDEN"));

    const errHumanTurnAuthor = await expectErr(
      router.dispatch("verify.decide_human", {
        gate_id: "g-human", decision: "approve", actor: "turn-author-1", effect_id: "eff-self-turn", subject_sha: "sha-v1",
      }),
      "GATE_FAILED",
    );
    assert.ok(errHumanTurnAuthor.message.includes("SELF_REVIEW_FORBIDDEN"));

    advanceClock(100);
    const humanOk = (await router.dispatch("verify.decide_human", {
      gate_id: "g-human", decision: "approve", actor: "human-lead", effect_id: "eff-human-1", subject_sha: "sha-v1",
    })) as { result: VerifierResultRecord };
    assert.equal(humanOk.result.subject_sha, "sha-v1");
    assert.equal(humanOk.result.actor, "human-lead");

    // Automated gate without subject_sha -> stale when expected_subject_sha is supplied!
    advanceClock(100);
    await router.dispatch("verify.record_result", { gate_id: "g-auto", passed: true });

    const evalNoSha = (await router.dispatch("verify.evaluate", { goal_id: "g1" })) as VerifierEvaluationRecord;
    assert.equal(evalNoSha.passed, true);

    const evalStaleMissingSha = (await router.dispatch("verify.evaluate", {
      goal_id: "g1", expected_subject_sha: "sha-v1",
    })) as VerifierEvaluationRecord;
    assert.equal(evalStaleMissingSha.passed, false);
    assert.deepEqual(evalStaleMissingSha.stale_gates, ["g-auto"]);
    assert.equal(evalStaleMissingSha.gates.find((g) => g.gate_id === "g-auto")!.stale, true);
    await expectErr(
      router.dispatch("verify.evaluate", { goal_id: "g1", expected_subject_sha: "sha-v1", strict: true }),
      "GATE_FAILED",
    );

    // Record matching subject_sha on g-auto -> now all 3 pass for sha-v1!
    advanceClock(100);
    await router.dispatch("verify.record_result", { gate_id: "g-auto", passed: true, subject_sha: "sha-v1" });
    const evalFresh = (await router.dispatch("verify.evaluate", {
      goal_id: "g1", expected_subject_sha: "sha-v1", strict: true,
    })) as VerifierEvaluationRecord;
    assert.equal(evalFresh.passed, true);
    assert.deepEqual(evalFresh.stale_gates, []);

    // New commit sha-v2 makes all 3 gates stale -> fail-closed GATE_FAILED
    const evalStaleV2 = (await router.dispatch("verify.evaluate", {
      goal_id: "g1", expected_subject_sha: "sha-v2",
    })) as VerifierEvaluationRecord;
    assert.equal(evalStaleV2.passed, false);
    assert.deepEqual(evalStaleV2.stale_gates, ["g-auto", "g-human", "g-ind"]);
    await expectErr(
      router.dispatch("verify.evaluate", { goal_id: "g1", expected_subject_sha: "sha-v2", strict: true }),
      "GATE_FAILED",
    );

    // verify.list_results returns append-only history newest first with filters
    const listAll = (await router.dispatch("verify.list_results", { goal_id: "g1" })) as { results: VerifierResultRecord[] };
    assert.equal(listAll.results.length, 4);
    assert.equal(listAll.results[0]!.gate_id, "g-auto");
    assert.equal(listAll.results[0]!.subject_sha, "sha-v1");
    assert.equal(listAll.results[3]!.gate_id, "g-ind");
    assert.equal(listAll.results[3]!.subject_sha, "sha-v1");

    const listInd = (await router.dispatch("verify.list_results", { goal_id: "g1", gate_id: "g-ind", limit: 1 })) as { results: VerifierResultRecord[] };
    assert.equal(listInd.results.length, 1);
    assert.equal(listInd.results[0]!.actor, "reviewer-1");

    const listByTask = (await router.dispatch("verify.list_results", { goal_id: "g1", task_id: "t1" })) as { results: VerifierResultRecord[] };
    assert.equal(listByTask.results.length, 4);
    await expectErr(router.dispatch("verify.list_results", { goal_id: "no-such-goal" }), "NOT_FOUND");
  } finally { await wal.close(); }
});

test("v0.4 board: server-side visibility_filter (read/watch/snapshot) and artifact:// URI validation", async () => {
  const { wal, router } = createWalEnv(10_000, 2);
  try {
    await router.dispatch("goal.create", { id: "g1", title: "Board Vis", status: "active" });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "human-ui", role: "human", channels: ["main"] });
    await router.dispatch("board.register", { goal_id: "g1", agent_id: "agent-1", role: "worker", channels: ["main"] });

    // Artifact URI validation on board.post
    await expectErr(
      router.dispatch("board.post", { goal_id: "g1", sender: "agent-1", artifacts: ["artifact://sha256/not64hex"], body: "bad" }),
      "INVALID_ARGUMENT",
    );
    await expectErr(
      router.dispatch("board.post", { goal_id: "g1", sender: "agent-1", artifacts: ["artifact://md5/0123456789abcdef"], body: "bad2" }),
      "INVALID_ARGUMENT",
    );
    await router.dispatch("board.post", {
      goal_id: "g1", sender: "agent-1", visibility: "public",
      artifacts: [VALID_ARTIFACT_URI, VALID_ARTIFACT_BARE, "docs/note.md"], body: "public-1",
    });
    await router.dispatch("board.post", {
      goal_id: "g1", sender: "agent-1", mentions: ["@all"], visibility: "agent_only", body: "internal-agent",
    });
    await router.dispatch("board.post", {
      goal_id: "g1", sender: "agent-1", mentions: ["@human-ui"], visibility: "quiet_for_people", body: "quiet-msg",
    });
    await router.dispatch("board.post", {
      goal_id: "g1", sender: "agent-1", visibility: "public", body: "public-2",
    });

    // board.read visibility_filter
    await expectErr(router.dispatch("board.read", { goal_id: "g1", visibility_filter: "invalid" }), "INVALID_ARGUMENT");
    const readHuman = (await router.dispatch("board.read", {
      goal_id: "g1", agent_id: "human-ui", visibility_filter: "human", advance_cursor: true,
    })) as { messages: BoardMessageRecord[]; cursor_seq: number };
    assert.deepEqual(readHuman.messages.map((m) => m.body), ["public-1", "public-2"]);
    // Cursor advances cleanly to seq=4 despite hidden @all agent_only at seq=2 and @human-ui quiet_for_people at seq=3!
    assert.equal(readHuman.cursor_seq, 4);

    // Point-citation seqs mode also respects visibility_filter="human"
    const readSeqsHuman = (await router.dispatch("board.read", {
      goal_id: "g1", seqs: [1, 2, 3, 4], visibility_filter: "human",
    })) as { messages: BoardMessageRecord[] };
    assert.deepEqual(readSeqsHuman.messages.map((m) => m.seq), [1, 4]);

    const readAll = (await router.dispatch("board.read", { goal_id: "g1", visibility_filter: "all" })) as { messages: BoardMessageRecord[] };
    assert.equal(readAll.messages.length, 4);
    const readAgent = (await router.dispatch("board.read", { goal_id: "g1", visibility_filter: "agent" })) as { messages: BoardMessageRecord[] };
    assert.equal(readAgent.messages.length, 4);

    // board.snapshot visibility_filter
    const snapHuman = (await router.dispatch("board.snapshot", {
      goal_id: "g1", since_seq: 0, visibility_filter: "human",
    })) as { unread_messages: BoardMessageRecord[] };
    assert.deepEqual(snapHuman.unread_messages.map((m) => m.body), ["public-1", "public-2"]);

    // board.watch with visibility_filter="human" NEVER wakes on agent_only or quiet_for_people (even when @mentioned!)
    let humanWoken = false;
    const humanWatch = router.dispatch("board.watch", {
      goal_id: "g1", agent_id: "human-ui", after_seq: 4, mentions_only: false,
      visibility_filter: "human", timeout_ms: 5000,
    }).then((r) => {
      humanWoken = true;
      return r as { messages: BoardMessageRecord[]; timed_out: boolean };
    });
    await wal.flush();
    await new Promise((r) => setTimeout(r, 15));

    const readsBefore = wal.stats().totalReads;
    await router.dispatch("board.post", {
      goal_id: "g1", sender: "agent-1", mentions: ["@human-ui", "@all"], visibility: "agent_only", body: "hidden-agent-only",
    });
    await router.dispatch("board.post", {
      goal_id: "g1", sender: "agent-1", mentions: ["@human-ui", "@all"], visibility: "quiet_for_people", body: "hidden-quiet",
    });
    await wal.flush();
    await new Promise((r) => setTimeout(r, 25));
    assert.equal(humanWoken, false, "human watcher woke on hidden agent_only/quiet_for_people posts!");
    assert.equal(wal.stats().totalReads, readsBefore, "human watcher executed DB reads on hidden posts!");

    // Now post a public message -> wakes immediately with ONLY the public message!
    await router.dispatch("board.post", {
      goal_id: "g1", sender: "agent-1", visibility: "public", body: "visible-public",
    });
    const wakeRes = await humanWatch;
    assert.equal(wakeRes.timed_out, false);
    assert.deepEqual(wakeRes.messages.map((m) => m.body), ["visible-public"]);
  } finally { await wal.close(); }
});

test("v0.4 auth: status/lease/revoke generation fencing, bounds validation, and zero plaintext storage", async () => {
  const { wal, router, clock, advanceClock } = createWalEnv(50_000);
  try {
    // Unknown principal status
    const init = (await router.dispatch("auth.status", { principal: "worker-1" })) as AuthStatusResult;
    assert.deepEqual(init, { principal: "worker-1", status: "none", generation: 0, expires_at_ms: null, scopes: [] });

    // Bounds enforcement
    await expectErr(router.dispatch("auth.lease", { principal: "worker-1", min_validity_ms: 300_001 }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("auth.lease", { principal: "worker-1", ttl_ms: 3_600_001 }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("auth.lease", { principal: "worker-1", ttl_ms: 60_000, min_validity_ms: 120_000 }), "INVALID_ARGUMENT");
    await expectErr(router.dispatch("auth.lease", { principal: "" }), "INVALID_ARGUMENT");

    // Mint lease #1 (default ttl=300_000)
    const l1 = (await router.dispatch("auth.lease", {
      principal: "worker-1", scopes: [" repo:read ", "ci:run", "repo:read"],
    })) as AuthLeaseResult;
    assert.equal(l1.principal, "worker-1");
    assert.equal(l1.generation, 1);
    assert.equal(l1.expires_at_ms, clock() + 300_000);
    assert.deepEqual(l1.scopes, ["repo:read", "ci:run"]);
    assert.match(l1.lease_token, /^loopd_lease_[0-9a-f]{48}$/);

    // Verify SQLite stores ONLY SHA-256 hash and NEVER plaintext token!
    const dbRow = wal.read((db) =>
      db.prepare("SELECT generation, status, lease_token_sha256, expires_at_ms FROM auth_leases WHERE principal = 'worker-1'").get() as {
        generation: number; status: string; lease_token_sha256: string | null; expires_at_ms: number | null;
      },
    );
    assert.equal(dbRow.generation, 1);
    assert.equal(dbRow.status, "active");
    assert.equal(dbRow.lease_token_sha256, sha256Hex(l1.lease_token));
    assert.notEqual(dbRow.lease_token_sha256, l1.lease_token);

    // auth.status NEVER echoes lease_token or hash
    const st1 = (await router.dispatch("auth.status", { principal: "worker-1" })) as Record<string, unknown>;
    assert.equal(st1["status"], "active");
    assert.equal(st1["generation"], 1);
    assert.equal("lease_token" in st1, false);
    assert.equal("lease_token_sha256" in st1, false);

    // Expiry reflected dynamically in auth.status
    advanceClock(300_001);
    const stExpired = (await router.dispatch("auth.status", { principal: "worker-1" })) as AuthStatusResult;
    assert.equal(stExpired.status, "expired");

    // Re-lease increments generation monotonically (1 -> 2)
    const l2 = (await router.dispatch("auth.lease", {
      principal: "worker-1", ttl_ms: 600_000, min_validity_ms: 60_000, scopes: ["repo:write"],
    })) as AuthLeaseResult;
    assert.equal(l2.generation, 2);
    assert.notEqual(l2.lease_token, l1.lease_token);

    // auth.revoke with stale generation fails with CONFLICT
    await expectErr(router.dispatch("auth.revoke", { principal: "worker-1", generation: 1 }), "CONFLICT");

    // auth.revoke with matching generation increments generation (2 -> 3) and clears hash
    const rev = (await router.dispatch("auth.revoke", { principal: "worker-1", generation: 2 })) as AuthRevokeResult;
    assert.deepEqual(rev, { principal: "worker-1", revoked: true, generation: 3 });

    const stRev = (await router.dispatch("auth.status", { principal: "worker-1" })) as AuthStatusResult;
    assert.equal(stRev.status, "revoked");
    assert.equal(stRev.generation, 3);
    assert.equal(stRev.expires_at_ms, null);

    const dbRev = wal.read((db) =>
      db.prepare("SELECT lease_token_sha256, expires_at_ms FROM auth_leases WHERE principal = 'worker-1'").get() as {
        lease_token_sha256: string | null; expires_at_ms: number | null;
      },
    );
    assert.equal(dbRev.lease_token_sha256, null);
    assert.equal(dbRev.expires_at_ms, null);

    // Re-lease after revoke -> generation 4
    const l3 = (await router.dispatch("auth.lease", { principal: "worker-1" })) as AuthLeaseResult;
    assert.equal(l3.generation, 4);
  } finally { await wal.close(); }
});

test("v0.4 RunawayGuard: all 6 deterministic signals + turn.settle circuit breaker integration", async () => {
  const { wal, router } = createWalEnv();
  try {
    await router.dispatch("goal.create", {
      id: "g1", title: "Runaway Goal", status: "active", max_no_progress_turns: 2,
    });

    const probeEvent = async (turnId: string, progress_probe: Record<string, unknown>) =>
      (await router.dispatch("turn.record_event", {
        turn_id: turnId, kind: "step", payload: {}, progress_probe,
      })) as { event: { seq: number }; runaway_signal: RunawaySignal };

    // Signal 1: exact_action_repeat (>=3)
    await router.dispatch("turn.begin", { id: "t-act", goal_id: "g1", agent_id: "w1" });
    assert.equal((await probeEvent("t-act", { action_key: "cmd:ls" })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-act", { action_key: "cmd:ls" })).runaway_signal.triggered, false);
    const s1 = (await probeEvent("t-act", { action_key: "cmd:ls" })).runaway_signal;
    assert.deepEqual(s1, { triggered: true, kind: "exact_action_repeat", streak: 3 });

    // Signal 2: exact_result_repeat (>=3)
    await router.dispatch("turn.begin", { id: "t-res", goal_id: "g1", agent_id: "w1" });
    assert.equal((await probeEvent("t-res", { action_key: "a1", result_key: "same-out" })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-res", { action_key: "a2", result_key: "same-out" })).runaway_signal.triggered, false);
    const s2 = (await probeEvent("t-res", { action_key: "a3", result_key: "same-out" })).runaway_signal;
    assert.deepEqual(s2, { triggered: true, kind: "exact_result_repeat", streak: 3 });

    // Signal 3: same_error_family (>=3), resets on clean step
    await router.dispatch("turn.begin", { id: "t-err", goal_id: "g1", agent_id: "w1" });
    assert.equal((await probeEvent("t-err", { error_family: "ECONNREFUSED" })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-err", { error_family: "ECONNREFUSED" })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-err", { action_key: "ok-step", state_changed: true })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-err", { error_family: "ECONNREFUSED" })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-err", { error_family: "ECONNREFUSED" })).runaway_signal.triggered, false);
    const s3 = (await probeEvent("t-err", { error_family: "ECONNREFUSED" })).runaway_signal;
    assert.deepEqual(s3, { triggered: true, kind: "same_error_family", streak: 3 });

    // Signal 4: abab_action_cycle (A-B-A-B)
    await router.dispatch("turn.begin", { id: "t-abab", goal_id: "g1", agent_id: "w1" });
    assert.equal((await probeEvent("t-abab", { action_key: "edit-a" })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-abab", { action_key: "revert-b" })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-abab", { action_key: "edit-a" })).runaway_signal.triggered, false);
    const s4 = (await probeEvent("t-abab", { action_key: "revert-b" })).runaway_signal;
    assert.deepEqual(s4, { triggered: true, kind: "abab_action_cycle", streak: 4 });

    // Signal 5: polling_repeat (>=4 without cursor advance; cursor advance resets!)
    await router.dispatch("turn.begin", { id: "t-poll", goal_id: "g1", agent_id: "w1" });
    assert.equal((await probeEvent("t-poll", { polling: true, cursor: 10 })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-poll", { polling: true, cursor: 10 })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-poll", { polling: true, cursor: 10 })).runaway_signal.triggered, false);
    // Advance cursor -> resets streak to 1!
    assert.equal((await probeEvent("t-poll", { polling: true, cursor: 11 })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-poll", { polling: true, cursor: 11 })).runaway_signal.triggered, false);
    assert.equal((await probeEvent("t-poll", { polling: true, cursor: 11 })).runaway_signal.triggered, false);
    const s5 = (await probeEvent("t-poll", { polling: true, cursor: 11 })).runaway_signal;
    assert.deepEqual(s5, { triggered: true, kind: "polling_repeat", streak: 4 });

    // Signal 6: unchanged_progress_repeat (>=4 with state_changed===false && artifact_changed===false)
    await router.dispatch("turn.begin", { id: "t-unch", goal_id: "g1", agent_id: "w1" });
    for (let i = 1; i <= 3; i++) {
      assert.equal((await probeEvent("t-unch", { action_key: `u-${i}`, state_changed: false, artifact_changed: false })).runaway_signal.triggered, false);
    }
    // Real state change resets streak
    assert.equal((await probeEvent("t-unch", { action_key: "u-ok", state_changed: true, artifact_changed: false })).runaway_signal.triggered, false);
    for (let i = 1; i <= 3; i++) {
      assert.equal((await probeEvent("t-unch", { action_key: `v-${i}`, state_changed: false, artifact_changed: false })).runaway_signal.triggered, false);
    }
    const s6 = (await probeEvent("t-unch", { action_key: "v-4", state_changed: false, artifact_changed: false })).runaway_signal;
    assert.deepEqual(s6, { triggered: true, kind: "unchanged_progress_repeat", streak: 4 });

    // Appending a plain event afterward does NOT clear persisted runaway trigger on t-act!
    await router.dispatch("turn.record_event", { turn_id: "t-act", kind: "note", payload: { info: "tail" } });

    // turn.settle with status="completed" (omitting progress) treats progress=false when runaway triggered!
    const settle1 = (await router.dispatch("turn.settle", {
      turn_id: "t-act", effect_id: "eff-run-1", status: "completed",
    })) as { turn: { progress_made: boolean }; circuit_breaker: { streak: number; tripped: boolean } };
    assert.equal(settle1.turn.progress_made, false);
    assert.equal(settle1.circuit_breaker.streak, 1);
    assert.equal(settle1.circuit_breaker.tripped, false);

    // Explicit progress: true overrides runaway trigger and resets streak to 0!
    const settleOverride = (await router.dispatch("turn.settle", {
      turn_id: "t-res", effect_id: "eff-run-override", status: "completed", progress: true,
    })) as { turn: { progress_made: boolean }; circuit_breaker: { streak: number; tripped: boolean } };
    assert.equal(settleOverride.turn.progress_made, true);
    assert.equal(settleOverride.circuit_breaker.streak, 0);

    // Two runaway-triggered turns in a row trip max_no_progress_turns=2 -> goal transitions to waiting_human!
    const settleA = (await router.dispatch("turn.settle", {
      turn_id: "t-abab", effect_id: "eff-run-a", status: "completed",
    })) as { turn: { progress_made: boolean }; circuit_breaker: { streak: number; tripped: boolean } };
    assert.equal(settleA.turn.progress_made, false);
    assert.equal(settleA.circuit_breaker.streak, 1);

    const settleB = (await router.dispatch("turn.settle", {
      turn_id: "t-poll", effect_id: "eff-run-b", status: "completed",
    })) as { turn: { progress_made: boolean }; circuit_breaker: { streak: number; tripped: boolean; action: string } };
    assert.equal(settleB.turn.progress_made, false);
    assert.equal(settleB.circuit_breaker.streak, 2);
    assert.equal(settleB.circuit_breaker.tripped, true);
    assert.equal(settleB.circuit_breaker.action, "waiting_human");

    const goalAfter = (await router.dispatch("goal.get", { id: "g1" })) as { goal: GoalRecord };
    assert.equal(goalAfter.goal.status, "waiting_human");
  } finally { await wal.close(); }
});
