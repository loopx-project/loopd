import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import { assertPersistedOwnership, assertScopeAuthorized, resolveBoundPrincipal } from "./auth.ts";
import {
  LoopdError, optionalBoolean, optionalEnum, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, optionalStringArray,
  requireBoolean, requireEnum, requireNonEmptyString, requireObject, validateArtifactRefs,
} from "./errors.ts";
import {
  assertFreshLedger, assertLegalGoalTransition, assertNoCycleInTx,
  closeActiveTaskTurnsInTx, parseStoredWaitSpec, supersedeTaskInTx,
} from "./tx_helpers.ts";
import {
  GATE_KINDS, HUMAN_DECISIONS, TRUSTED_LOCAL_CTX, appendLedgerEvent, canonicalJson,
  checkIdempotencyReceipt, codePointCompare, parseJsonObject, receiptBindingFromCtx,
  requireGoalExists, sha256Hex, storeIdempotencyReceipt,
  type AuthMode, type CandidateManifest, type Clock, type DeliveryGatePolicy,
  type FailureClass, type GateKind, type GoalRecord, type GoalStatus, type HumanDecision,
  type IntegrationSourceRef, type RpcExecContext, type StorageBackend, type TaskRecord,
  type TaskStatus, type VerifierEvaluationRecord, type VerifierGateEvaluation,
  type VerifierGateRecord, type VerifierResultRecord,
} from "./types.ts";

const TERMINAL_TASKS: ReadonlySet<TaskStatus> = new Set(["completed", "failed", "superseded"]);
const REPO_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._/:-]{0,127}$/;
const GIT_SHA_RE = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/;
const SHA256_RE = /^[0-9a-f]{64}$/;
const VERIFIER_VER_RE = /^[A-Za-z0-9][A-Za-z0-9._:+-]{0,63}$/;
const TASK_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const LEAF_KEYS = ["artifact_digest", "base_sha", "candidate_sha", "repo_id", "verifier_version"];
const INTEG_KEYS = ["artifact_digest", "base_sha", "candidate_sha", "integration_of", "repo_id", "verifier_version"];
const LATEST_RESULT_SQL = "SELECT id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, decision, actor, note, effect_id, subject_sha, artifact_refs_json FROM verifier_results WHERE gate_id = ? ORDER BY rowid DESC LIMIT 1";

interface GateRow {
  id: string; goal_id: string; name: string; required: number; spec_json: string;
  created_at_ms: number; kind: GateKind; task_id: string | null; require_independent_reviewer: number;
}
interface ResultRow {
  id: string; gate_id: string; goal_id: string; turn_id: string | null; passed: number;
  evidence_json: string; created_at_ms: number; decision: HumanDecision | null;
  actor: string | null; note: string | null; effect_id: string | null;
  subject_sha: string | null; artifact_refs_json: string;
}
interface GoalRow {
  id: string; title: string; spec_json: string; status: GoalStatus; version: number;
  created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null;
  max_no_progress_turns: number; no_progress_streak: number; candidate_json?: string | null;
}
interface TaskRow {
  id: string; goal_id: string; title: string; payload_json: string; status: TaskStatus;
  owner: string | null; lease_fencing_token: number | null; superseded_by: string | null;
  version: number; created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null;
  attempt_count: number; max_attempts: number; not_before_ms: number; last_failure_class: FailureClass | null;
  role: string; tags_json: string; last_owner?: string | null; last_owner_verified?: number; candidate_json?: string | null;
}
interface RedirectTaskSpec {
  id: string | null; title: string | null; payload: Record<string, unknown> | null;
  depends_on: string[] | null; max_attempts: number | undefined; not_before_ms: number | undefined;
}
export interface GoalDeliveryState { isDeliveryGoal: boolean; pin: { repo_id: string; base_sha: string } | null; sources: IntegrationSourceRef[]; }
export interface VerifyDecideHumanResult {
  result: VerifierResultRecord; gate: VerifierGateRecord; goal?: GoalRecord; task?: TaskRecord;
  replacement?: TaskRecord; effect_id: string; request_digest: string; replayed: boolean;
}

function gateFail(reason: string, extra: Record<string, unknown> = {}): never { throw new LoopdError("GATE_FAILED", reason, { reason, ...extra }); }
const isValidGitSha = (v: unknown): v is string => typeof v === "string" && GIT_SHA_RE.test(v) && !/^0+$/.test(v);
const isGateIndependent = (g: GateRow): boolean => (g.require_independent_reviewer ?? 0) === 1 || (g.kind ?? "automated") === "human";

/** Strictly parses a CandidateManifest (leaf or integrated) per Sec 3.2. */
export function parseCandidateManifest(raw: unknown, mode: "leaf" | "integrated" | "either" = "either", field = "candidate"): CandidateManifest {
  const obj = requireObject(raw, field);
  const keys = Object.keys(obj).sort(codePointCompare);
  const hasInteg = Object.prototype.hasOwnProperty.call(obj, "integration_of");
  if (mode === "leaf" && hasInteg) throw new LoopdError("INVALID_ARGUMENT", `${field}.integration_of is forbidden on leaf candidates`, { field });
  if (mode === "integrated" && !hasInteg) throw new LoopdError("INVALID_ARGUMENT", `${field}.integration_of is required on integrated candidates`, { field });
  const expectedKeys = hasInteg ? INTEG_KEYS : LEAF_KEYS;
  if (keys.length !== expectedKeys.length || keys.some((k, i) => k !== expectedKeys[i])) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must have exact keys: ${expectedKeys.join(", ")}`, { field });
  }
  const repoId = obj.repo_id, baseSha = obj.base_sha, candSha = obj.candidate_sha, artDigest = obj.artifact_digest, verVer = obj.verifier_version;
  if (typeof repoId !== "string" || !REPO_ID_RE.test(repoId)) throw new LoopdError("INVALID_ARGUMENT", `${field}.repo_id is invalid`, { field: `${field}.repo_id` });
  if (!isValidGitSha(baseSha) || !isValidGitSha(candSha) || baseSha.length !== candSha.length) {
    throw new LoopdError("INVALID_ARGUMENT", `${field}.base_sha and candidate_sha must be equal-width non-zero 40/64 lowercase hex`, { field });
  }
  if (typeof artDigest !== "string" || !SHA256_RE.test(artDigest)) throw new LoopdError("INVALID_ARGUMENT", `${field}.artifact_digest must be 64 lowercase hex`, { field: `${field}.artifact_digest` });
  if (typeof verVer !== "string" || !VERIFIER_VER_RE.test(verVer)) throw new LoopdError("INVALID_ARGUMENT", `${field}.verifier_version is invalid`, { field: `${field}.verifier_version` });
  const out: CandidateManifest = { repo_id: repoId, base_sha: baseSha, candidate_sha: candSha, artifact_digest: artDigest, verifier_version: verVer };
  if (hasInteg) {
    const rawList = obj.integration_of;
    if (!Array.isArray(rawList) || rawList.length < 1 || rawList.length > 256) throw new LoopdError("INVALID_ARGUMENT", `${field}.integration_of must have 1..256 entries`, { field: `${field}.integration_of` });
    const sources: IntegrationSourceRef[] = [];
    for (let i = 0; i < rawList.length; i++) {
      const item = requireObject(rawList[i], `${field}.integration_of[${i}]`);
      const iKeys = Object.keys(item).sort(codePointCompare);
      if (iKeys.length !== 2 || iKeys[0] !== "candidate_sha" || iKeys[1] !== "task_id") {
        throw new LoopdError("INVALID_ARGUMENT", `${field}.integration_of[${i}] must have exact keys task_id, candidate_sha`, { field });
      }
      const tid = item.task_id, sha = item.candidate_sha;
      if (typeof tid !== "string" || !TASK_ID_RE.test(tid)) throw new LoopdError("INVALID_ARGUMENT", `Invalid task_id in ${field}.integration_of[${i}]`, { field });
      if (!isValidGitSha(sha) || sha.length !== baseSha.length) throw new LoopdError("INVALID_ARGUMENT", `Invalid candidate_sha in ${field}.integration_of[${i}]`, { field });
      if (i > 0 && codePointCompare(sources[i - 1]!.task_id, tid) >= 0) {
        throw new LoopdError("INVALID_ARGUMENT", `${field}.integration_of must be strictly ascending by ASCII task_id with no duplicates`, { field });
      }
      sources.push({ task_id: tid, candidate_sha: sha });
    }
    out.integration_of = sources;
  }
  return out;
}

/** Validates spec.delivery policy on verify.register_gate (Sec 3.5). */
export function parseDeliveryPolicy(raw: unknown): DeliveryGatePolicy | null {
  if (raw === undefined) return null;
  const obj = requireObject(raw, "spec.delivery");
  for (const k of Object.keys(obj)) {
    if (k !== "scope" && k !== "repo_id" && k !== "expected_base_sha" && k !== "verifier_version") {
      throw new LoopdError("INVALID_ARGUMENT", `Unknown spec.delivery key: ${k}`, { field: `spec.delivery.${k}` });
    }
  }
  const scope = obj.scope, repoId = obj.repo_id, baseSha = obj.expected_base_sha;
  if (scope !== "task" && scope !== "integration") throw new LoopdError("INVALID_ARGUMENT", "spec.delivery.scope must be 'task' or 'integration'", { field: "spec.delivery.scope" });
  if (typeof repoId !== "string" || !REPO_ID_RE.test(repoId)) throw new LoopdError("INVALID_ARGUMENT", "spec.delivery.repo_id is invalid", { field: "spec.delivery.repo_id" });
  if (!isValidGitSha(baseSha)) throw new LoopdError("INVALID_ARGUMENT", "spec.delivery.expected_base_sha must be non-zero 40/64 lowercase hex", { field: "spec.delivery.expected_base_sha" });
  const policy: DeliveryGatePolicy = { scope, repo_id: repoId, expected_base_sha: baseSha };
  if (obj.verifier_version !== undefined) {
    if (typeof obj.verifier_version !== "string" || !VERIFIER_VER_RE.test(obj.verifier_version)) {
      throw new LoopdError("INVALID_ARGUMENT", "spec.delivery.verifier_version is invalid", { field: "spec.delivery.verifier_version" });
    }
    policy.verifier_version = obj.verifier_version;
  }
  return policy;
}

const storedGatePolicy = (specJson: string): DeliveryGatePolicy | null => {
  const spec = parseJsonObject(specJson);
  return spec.delivery === undefined ? null : parseDeliveryPolicy(spec.delivery);
};

/** Derives delivery activation, immutable repo/base pin, and current sorted source set S from durable rows (Sec 3.3). */
export function getGoalDeliveryState(db: DatabaseSync, goalId: string): GoalDeliveryState {
  const taskRows = db
    .prepare("SELECT id, status, superseded_by, candidate_json, updated_at_ms FROM tasks WHERE goal_id = ? AND candidate_json IS NOT NULL ORDER BY rowid ASC")
    .all(goalId) as unknown as Array<{ id: string; status: TaskStatus; superseded_by: string | null; candidate_json: string; updated_at_ms: number }>;
  const gateRows = db
    .prepare("SELECT required, spec_json, created_at_ms FROM verifier_gates WHERE goal_id = ? ORDER BY rowid ASC")
    .all(goalId) as unknown as Array<{ required: number; spec_json: string; created_at_ms: number }>;

  let pin: { repo_id: string; base_sha: string } | null = null;
  let pinTime = Number.POSITIVE_INFINITY;
  let hasRequiredDeliveryGate = false;
  const sources: IntegrationSourceRef[] = [];
  for (const t of taskRows) {
    const m = JSON.parse(t.candidate_json) as CandidateManifest;
    if (pin === null) { pin = { repo_id: m.repo_id, base_sha: m.base_sha }; pinTime = t.updated_at_ms; }
    if (t.status === "completed" && t.superseded_by === null) sources.push({ task_id: t.id, candidate_sha: m.candidate_sha });
  }
  for (const g of gateRows) {
    const pol = storedGatePolicy(g.spec_json);
    if (!pol) continue;
    if (g.required === 1) hasRequiredDeliveryGate = true;
    if (pin === null || g.created_at_ms < pinTime) { pin = { repo_id: pol.repo_id, base_sha: pol.expected_base_sha }; pinTime = g.created_at_ms; }
  }
  sources.sort((a, b) => codePointCompare(a.task_id, b.task_id));
  return { isDeliveryGoal: taskRows.length > 0 || hasRequiredDeliveryGate, pin, sources };
}

/** Rejects late mutations against an already completed delivery goal or retroactive delivery activation on a completed goal (Sec 3.7). */
export function assertNotCompletedDeliveryGoal(db: DatabaseSync, goalId: string, activatesDelivery = false): void {
  const g = db.prepare("SELECT status FROM goals WHERE id = ?").get(goalId) as { status: GoalStatus } | undefined;
  if (!g) throw new LoopdError("NOT_FOUND", `Goal not found: ${goalId}`, { goal_id: goalId });
  if (g.status === "completed" && (activatesDelivery || getGoalDeliveryState(db, goalId).isDeliveryGoal)) {
    throw new LoopdError("CONFLICT", "GOAL_TERMINAL", { reason: "GOAL_TERMINAL", goal_id: goalId, status: g.status });
  }
}

export function assertManifestMatchesPin(pin: { repo_id: string; base_sha: string } | null, repoId: string, baseSha: string, extra: Record<string, unknown> = {}): void {
  if (!pin) return;
  if (repoId !== pin.repo_id) gateFail("REPO_MISMATCH", { ...extra, expected_repo_id: pin.repo_id, actual_repo_id: repoId });
  if (baseSha !== pin.base_sha) gateFail("BASE_MISMATCH", { ...extra, expected_base_sha: pin.base_sha, actual_base_sha: baseSha });
}

function assertManifestMatchesExpected(actual: CandidateManifest, expected: CandidateManifest, extra: Record<string, unknown> = {}): void {
  if (actual.repo_id !== expected.repo_id) gateFail("REPO_MISMATCH", extra);
  if (actual.base_sha !== expected.base_sha) gateFail("BASE_MISMATCH", extra);
  if (actual.candidate_sha !== expected.candidate_sha) gateFail("SUBJECT_MISMATCH", extra);
  if (actual.artifact_digest !== expected.artifact_digest) gateFail("ARTIFACT_MISMATCH", extra);
  if (actual.verifier_version !== expected.verifier_version) gateFail("VERIFIER_MISMATCH", extra);
  if (canonicalJson(actual.integration_of ?? null) !== canonicalJson(expected.integration_of ?? null)) gateFail("INPUTS_MISMATCH", extra);
}

const parseStrArr = (raw: string | null | undefined): string[] => {
  if (!raw) return [];
  try { const v: unknown = JSON.parse(raw); return Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : []; } catch { return []; }
};

function extractResultCandidate(evidence: Record<string, unknown>): CandidateManifest | null {
  const loopd = evidence._loopd;
  if (typeof loopd === "object" && loopd !== null && !Array.isArray(loopd)) {
    const cand = (loopd as Record<string, unknown>).candidate;
    if (typeof cand === "object" && cand !== null && !Array.isArray(cand)) return cand as CandidateManifest;
  }
  return null;
}

const rowToGate = (r: GateRow): VerifierGateRecord => ({
  id: r.id, goal_id: r.goal_id, name: r.name, required: r.required === 1,
  spec: parseJsonObject(r.spec_json), created_at_ms: r.created_at_ms, kind: r.kind ?? "automated",
  task_id: r.task_id ?? null, require_independent_reviewer: isGateIndependent(r),
});

const rowToResult = (r: ResultRow): VerifierResultRecord => {
  const evidence = parseJsonObject(r.evidence_json);
  const candidate = extractResultCandidate(evidence);
  const rec: VerifierResultRecord = {
    id: r.id, gate_id: r.gate_id, goal_id: r.goal_id, turn_id: r.turn_id, passed: r.passed === 1,
    evidence, created_at_ms: r.created_at_ms, decision: r.decision ?? null, actor: r.actor ?? null,
    note: r.note ?? null, effect_id: r.effect_id ?? null, subject_sha: r.subject_sha ?? null,
    artifact_refs: parseStrArr(r.artifact_refs_json),
  };
  if (candidate !== null) rec.candidate = candidate;
  return rec;
};

const rowToGoal = (r: GoalRow): GoalRecord => {
  const rec: GoalRecord = {
    id: r.id, title: r.title, spec: parseJsonObject(r.spec_json), status: r.status, version: r.version,
    created_at_ms: r.created_at_ms, updated_at_ms: r.updated_at_ms, wait_spec: parseStoredWaitSpec(r.wait_spec_json),
    max_no_progress_turns: r.max_no_progress_turns ?? 0, no_progress_streak: r.no_progress_streak ?? 0,
  };
  if (r.candidate_json) rec.candidate = JSON.parse(r.candidate_json) as CandidateManifest;
  return rec;
};

const toGateEval = (gate: GateRow, latest: ResultRow | undefined, status: "passed" | "failed" | "missing", stale: boolean): VerifierGateEvaluation => ({
  gate_id: gate.id, name: gate.name, required: gate.required === 1, status,
  latest_result_id: latest ? latest.id : null, latest_passed: latest ? latest.passed === 1 : null,
  latest_recorded_at_ms: latest ? latest.created_at_ms : null, kind: gate.kind ?? "automated",
  task_id: gate.task_id ?? null, require_independent_reviewer: isGateIndependent(gate),
  latest_subject_sha: latest ? (latest.subject_sha ?? null) : null, stale,
});

const assertOneChange = (changes: number | bigint, label: string, id: string): void => {
  if (Number(changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on ${label} ${id}`, { id });
};
const releaseTaskLease = (db: DatabaseSync, taskId: string, now: number): void => {
  db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner IS NOT NULL").run(now, `task:${taskId}`);
};

/** Enforces independent reviewer across one or more subject tasks using tasks.last_owner / last_owner_verified (Sec 2.5 & 5.7). */
export function enforceIndependentReviewerForTasks(db: DatabaseSync, gateId: string, taskIds: readonly string[], actor: string | null, authMode: AuthMode): void {
  const normalizedActor = actor !== null ? actor.trim() : null;
  const authors = new Set<string>();
  const selectTask = db.prepare("SELECT id, goal_id, owner, last_owner, last_owner_verified FROM tasks WHERE id = ?");

  for (const taskId of taskIds) {
    const row = selectTask.get(taskId) as { id: string; goal_id: string; owner: string | null; last_owner: string | null; last_owner_verified: number } | undefined;
    if (!row) gateFail("AUTHOR_UNKNOWN", { gate_id: gateId, task_id: taskId });
    const primaryAuthor = (row.last_owner ?? row.owner ?? "").trim();
    if (authMode === "enforce") {
      if (primaryAuthor.length === 0 || (row.last_owner_verified ?? 0) !== 1) gateFail("AUTHOR_UNKNOWN", { gate_id: gateId, task_id: taskId });
      authors.add(primaryAuthor);
    } else {
      const taskAuthors = new Set<string>();
      if (primaryAuthor.length > 0) taskAuthors.add(primaryAuthor);
      for (const tr of db.prepare("SELECT DISTINCT agent_id FROM turns WHERE task_id = ?").all(taskId) as unknown as Array<{ agent_id: string }>) {
        if (tr.agent_id && tr.agent_id.trim().length > 0) taskAuthors.add(tr.agent_id.trim());
      }
      if (taskAuthors.size === 0) {
        const ledgerRows = db
          .prepare("SELECT payload_json FROM ledger_events WHERE goal_id = ? AND kind IN ('task.claimed', 'task.completed', 'task.failed', 'task.reclaimed')")
          .all(row.goal_id) as unknown as Array<{ payload_json: string }>;
        for (const lr of ledgerRows) {
          const p = parseJsonObject(lr.payload_json);
          if (p.task_id !== taskId) continue;
          if (typeof p.owner === "string" && p.owner.trim().length > 0) taskAuthors.add(p.owner.trim());
          if (typeof p.previous_owner === "string" && p.previous_owner.trim().length > 0) taskAuthors.add(p.previous_owner.trim());
        }
      }
      if (taskAuthors.size === 0) gateFail("AUTHOR_UNKNOWN", { gate_id: gateId, task_id: taskId });
      for (const a of taskAuthors) authors.add(a);
    }
  }

  if (!normalizedActor || authors.has(normalizedActor)) {
    gateFail("SELF_REVIEW_FORBIDDEN", {
      code_detail: "SELF_REVIEW_FORBIDDEN", gate_id: gateId,
      ...(taskIds.length === 1 ? { task_id: taskIds[0] } : { task_ids: [...taskIds] }),
      actor: normalizedActor, task_authors: [...authors].sort(codePointCompare),
    });
  }
}

function rowToTask(db: DatabaseSync, r: TaskRow): TaskRecord {
  const deps = (db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(r.id) as unknown as Array<{ depends_on_id: string }>).map((d) => d.depends_on_id).sort(codePointCompare);
  const rec: TaskRecord = {
    id: r.id, goal_id: r.goal_id, title: r.title, payload: parseJsonObject(r.payload_json), status: r.status,
    owner: r.owner, lease_fencing_token: r.lease_fencing_token, superseded_by: r.superseded_by, depends_on: deps,
    version: r.version, created_at_ms: r.created_at_ms, updated_at_ms: r.updated_at_ms,
    wait_spec: parseStoredWaitSpec(r.wait_spec_json), attempt_count: r.attempt_count ?? 0,
    max_attempts: r.max_attempts ?? 3, not_before_ms: r.not_before_ms ?? 0, last_failure_class: r.last_failure_class ?? null,
    role: r.role ?? "", tags: parseStrArr(r.tags_json), last_owner: r.last_owner ?? null, last_owner_verified: (r.last_owner_verified ?? 0) === 1,
  };
  if (r.candidate_json) rec.candidate = JSON.parse(r.candidate_json) as CandidateManifest;
  return rec;
}

function parseRedirectTask(raw: unknown): RedirectTaskSpec | null {
  if (raw === undefined || raw === null) return null;
  const obj = requireObject(raw, "redirect_task");
  return {
    id: optionalString(obj.id, "redirect_task.id"), title: optionalString(obj.title, "redirect_task.title"),
    payload: obj.payload !== undefined && obj.payload !== null ? requireObject(obj.payload, "redirect_task.payload") : null,
    depends_on: obj.depends_on !== undefined && obj.depends_on !== null ? optionalStringArray(obj.depends_on, "redirect_task.depends_on") : null,
    max_attempts: optionalPositiveInt(obj.max_attempts, "redirect_task.max_attempts"),
    not_before_ms: optionalNonNegativeInt(obj.not_before_ms, "redirect_task.not_before_ms"),
  };
}

function insertGoalRedirectTask(db: DatabaseSync, goalId: string, rt: RedirectTaskSpec, now: number): TaskRecord {
  if (rt.title === null) throw new LoopdError("INVALID_ARGUMENT", "redirect_task.title is required to create a redirect task", { field: "redirect_task.title" });
  const newId = rt.id ?? `task_${randomUUID()}`;
  if (db.prepare("SELECT id FROM tasks WHERE id = ?").get(newId)) throw new LoopdError("CONFLICT", `Task already exists: ${newId}`, { id: newId });
  const deps = rt.depends_on ?? [];
  const edges: Array<[string, string]> = [];
  const checkStmt = db.prepare("SELECT id, goal_id, status, superseded_by FROM tasks WHERE id = ?");
  for (const depId of deps) {
    if (depId === newId) throw new LoopdError("CYCLE_DETECTED", `Task ${newId} cannot depend on itself`, { task_id: newId, cycle: [newId, depId] });
    const ref = checkStmt.get(depId) as { id: string; goal_id: string; status: TaskStatus; superseded_by: string | null } | undefined;
    if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${depId}`, { task_id: depId });
    if (ref.goal_id !== goalId) throw new LoopdError("CONFLICT", "DEPENDENCY_GOAL_MISMATCH", { reason: "DEPENDENCY_GOAL_MISMATCH", dependency_id: depId });
    if (ref.status === "superseded") throw new LoopdError("CONFLICT", "DEPENDENCY_SUPERSEDED", { reason: "DEPENDENCY_SUPERSEDED", dependency_id: depId, superseded_by: ref.superseded_by });
    edges.push([newId, depId]);
  }
  assertNoCycleInTx(db, edges);
  db.prepare("INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?, NULL, 0, ?, ?, NULL)")
    .run(newId, goalId, rt.title, canonicalJson(rt.payload ?? {}), now, now, rt.max_attempts ?? 3, rt.not_before_ms ?? 0);
  const insertDep = db.prepare("INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
  for (const [from, to] of edges) insertDep.run(from, to);
  appendLedgerEvent(db, { goal_id: goalId, turn_id: null, kind: "task.added", payload: { task_id: newId, title: rt.title, depends_on: [...deps].sort(codePointCompare) }, created_at_ms: now });
  return rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(newId) as unknown as TaskRow);
}

/** Evaluates legacy (non-delivery) gates for a goal or task. */
export function evaluateGoalGates(db: DatabaseSync, goalId: string, taskId?: string | null, expectedSubjectSha?: string | null): VerifierEvaluationRecord {
  requireGoalExists(db, goalId);
  const gateRows = taskId !== undefined && taskId !== null
    ? (db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? AND task_id = ? ORDER BY id ASC").all(goalId, taskId) as unknown as GateRow[])
    : (db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? ORDER BY id ASC").all(goalId) as unknown as GateRow[]);
  const latestStmt = db.prepare(LATEST_RESULT_SQL);
  const gates: VerifierGateEvaluation[] = [], missingGates: string[] = [], failedGates: string[] = [], staleGates: string[] = [];
  let requiredTotal = 0, requiredPassed = 0;

  for (const gate of gateRows) {
    const latest = latestStmt.get(gate.id) as ResultRow | undefined;
    const stale = Boolean(expectedSubjectSha !== undefined && expectedSubjectSha !== null && latest && latest.subject_sha !== expectedSubjectSha);
    const status: "passed" | "failed" | "missing" = !latest ? "missing" : (!stale && latest.passed === 1) ? "passed" : "failed";
    if (gate.required === 1) {
      requiredTotal += 1;
      if (status === "passed") requiredPassed += 1;
      else if (status === "missing") missingGates.push(gate.id);
      else { failedGates.push(gate.id); if (stale) staleGates.push(gate.id); }
    }
    gates.push(toGateEval(gate, latest, status, stale));
  }
  return {
    goal_id: goalId, passed: requiredTotal > 0 && missingGates.length === 0 && failedGates.length === 0,
    required_total: requiredTotal, required_passed: requiredPassed,
    missing_gates: missingGates, failed_gates: failedGates, stale_gates: staleGates, gates,
  };
}

function assertEnforcedResultBinding(evidence: Record<string, unknown>, authMode: AuthMode, gateId: string, taskId?: string | null): void {
  if (authMode !== "enforce") return;
  const loopd = evidence._loopd;
  if (typeof loopd !== "object" || loopd === null || Array.isArray(loopd) || (loopd as Record<string, unknown>).auth_mode !== "enforce") {
    gateFail("AUTHOR_UNKNOWN", { gate_id: gateId, ...(taskId ? { task_id: taskId } : {}) });
  }
}

function verifyTypedGateResult(
  db: DatabaseSync, gate: GateRow, pol: DeliveryGatePolicy, latest: ResultRow | undefined,
  expectedCand: CandidateManifest, indTaskIds: readonly string[], authMode: AuthMode,
): void {
  const extra: Record<string, unknown> = { gate_id: gate.id, ...(gate.task_id ? { task_id: gate.task_id } : {}) };
  if (pol.repo_id !== expectedCand.repo_id) gateFail("REPO_MISMATCH", extra);
  if (pol.expected_base_sha !== expectedCand.base_sha) gateFail("BASE_MISMATCH", extra);
  if (pol.verifier_version && pol.verifier_version !== expectedCand.verifier_version) gateFail("VERIFIER_MISMATCH", extra);
  if (!latest) gateFail("RESULT_MISSING", extra);
  if (latest.passed !== 1) gateFail("RESULT_FAILED", extra);
  const ev = parseJsonObject(latest.evidence_json);
  assertEnforcedResultBinding(ev, authMode, gate.id, gate.task_id);
  const resCand = extractResultCandidate(ev);
  if (!resCand) gateFail("DELIVERY_INPUT_REQUIRED", extra);
  assertManifestMatchesExpected(resCand, expectedCand, extra);
  if (latest.subject_sha !== expectedCand.candidate_sha) gateFail("SUBJECT_MISMATCH", extra);
  if (isGateIndependent(gate)) enforceIndependentReviewerForTasks(db, gate.id, indTaskIds, latest.actor, authMode);
}

/** Evaluates the atomic Candidate Delivery Barrier for verify.evaluate and goal.transition(verifying -> completed) (Sec 3.7). */
export function evaluateDeliveryBarrierInTx(
  db: DatabaseSync, goalId: string,
  opts: { taskId?: string | null; expectedBaseSha?: string | null; expectedSubjectSha?: string | null; candidate?: CandidateManifest | null; authMode: AuthMode },
): VerifierEvaluationRecord {
  requireGoalExists(db, goalId);
  const delivery = getGoalDeliveryState(db, goalId);
  const latestStmt = db.prepare(LATEST_RESULT_SQL);

  if (opts.taskId !== undefined && opts.taskId !== null) {
    const taskRow = db.prepare("SELECT id, goal_id, status, candidate_json FROM tasks WHERE id = ?").get(opts.taskId) as
      | { id: string; goal_id: string; status: TaskStatus; candidate_json: string | null } | undefined;
    if (!taskRow) throw new LoopdError("NOT_FOUND", `Task not found: ${opts.taskId}`, { task_id: opts.taskId });
    if (taskRow.goal_id !== goalId) throw new LoopdError("INVALID_ARGUMENT", `Task ${opts.taskId} belongs to goal ${taskRow.goal_id}, not ${goalId}`, { task_id: opts.taskId });
    const storedCand = taskRow.candidate_json ? (JSON.parse(taskRow.candidate_json) as CandidateManifest) : null;
    const taskGates = db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? AND task_id = ? ORDER BY id ASC").all(goalId, opts.taskId) as unknown as GateRow[];
    if (!storedCand) {
      if (taskGates.some((g) => g.required === 1 && storedGatePolicy(g.spec_json) !== null) || opts.candidate || opts.expectedBaseSha) {
        gateFail("CANDIDATE_REQUIRED", { task_id: opts.taskId });
      }
      return evaluateGoalGates(db, goalId, opts.taskId, opts.expectedSubjectSha);
    }
    if (opts.candidate) assertManifestMatchesExpected(opts.candidate, storedCand, { task_id: opts.taskId });
    if (opts.expectedBaseSha && opts.expectedBaseSha !== storedCand.base_sha) gateFail("BASE_MISMATCH", { task_id: opts.taskId });
    if (opts.expectedSubjectSha && opts.expectedSubjectSha !== storedCand.candidate_sha) gateFail("SUBJECT_MISMATCH", { task_id: opts.taskId });
    const gatesOut: VerifierGateEvaluation[] = [];
    let requiredTotal = 0;
    for (const gate of taskGates) {
      const latest = latestStmt.get(gate.id) as ResultRow | undefined;
      const pol = storedGatePolicy(gate.spec_json);
      if (gate.required === 1) {
        requiredTotal += 1;
        if (pol) verifyTypedGateResult(db, gate, pol, latest, storedCand, [opts.taskId], opts.authMode);
        else {
          if (!latest) gateFail("RESULT_MISSING", { gate_id: gate.id, task_id: opts.taskId });
          if (latest.passed !== 1) gateFail("RESULT_FAILED", { gate_id: gate.id, task_id: opts.taskId });
          if (isGateIndependent(gate)) {
            assertEnforcedResultBinding(parseJsonObject(latest.evidence_json), opts.authMode, gate.id, opts.taskId);
            enforceIndependentReviewerForTasks(db, gate.id, [opts.taskId], latest.actor, opts.authMode);
          }
        }
      }
      gatesOut.push(toGateEval(gate, latest, !latest ? "missing" : latest.passed === 1 ? "passed" : "failed", false));
    }
    return { goal_id: goalId, passed: true, required_total: requiredTotal, required_passed: requiredTotal, missing_gates: [], failed_gates: [], stale_gates: [], gates: gatesOut, candidate: storedCand };
  }

  // Goal-wide integrated delivery barrier (Sec 3.7 steps 3-10)
  if (!opts.candidate || !opts.expectedBaseSha || !opts.expectedSubjectSha) gateFail("DELIVERY_INPUT_REQUIRED", { goal_id: goalId });
  const M = opts.candidate;
  if (!M.integration_of || M.integration_of.length === 0) throw new LoopdError("INVALID_ARGUMENT", "Goal delivery evaluation requires an integrated CandidateManifest with integration_of", { field: "candidate" });
  if (!isValidGitSha(opts.expectedBaseSha) || !isValidGitSha(opts.expectedSubjectSha)) throw new LoopdError("INVALID_ARGUMENT", "expected_base_sha and expected_subject_sha must be valid non-zero 40/64 hex SHAs");
  if (delivery.pin && M.repo_id !== delivery.pin.repo_id) gateFail("REPO_MISMATCH", { goal_id: goalId });
  if (opts.expectedBaseSha !== M.base_sha || (delivery.pin && M.base_sha !== delivery.pin.base_sha)) gateFail("BASE_MISMATCH", { goal_id: goalId });
  if (opts.expectedSubjectSha !== M.candidate_sha) gateFail("SUBJECT_MISMATCH", { goal_id: goalId });
  if (delivery.sources.length === 0 || canonicalJson(M.integration_of) !== canonicalJson(delivery.sources)) gateFail("INPUTS_MISMATCH", { goal_id: goalId });

  const allGates = db.prepare("SELECT * FROM verifier_gates WHERE goal_id = ? ORDER BY id ASC").all(goalId) as unknown as GateRow[];
  const gatesOut: VerifierGateEvaluation[] = [];
  let requiredTotal = 0, integrationGateCount = 0;
  const sourceTaskIds = M.integration_of.map((s) => s.task_id);

  for (const gate of allGates) {
    const pol = storedGatePolicy(gate.spec_json);
    const latest = latestStmt.get(gate.id) as ResultRow | undefined;
    if (gate.required === 1) {
      if (pol?.scope === "integration") {
        integrationGateCount += 1; requiredTotal += 1;
        verifyTypedGateResult(db, gate, pol, latest, M, sourceTaskIds, opts.authMode);
      } else if (pol?.scope === "task" && gate.task_id !== null) {
        const tRow = db.prepare("SELECT status, candidate_json FROM tasks WHERE id = ?").get(gate.task_id) as { status: TaskStatus; candidate_json: string | null } | undefined;
        if (tRow && tRow.status !== "superseded") {
          requiredTotal += 1;
          if (!tRow.candidate_json) gateFail("CANDIDATE_REQUIRED", { gate_id: gate.id, task_id: gate.task_id });
          verifyTypedGateResult(db, gate, pol, latest, JSON.parse(tRow.candidate_json) as CandidateManifest, [gate.task_id], opts.authMode);
        }
      } else {
        if (gate.task_id !== null) {
          const tRow = db.prepare("SELECT status FROM tasks WHERE id = ?").get(gate.task_id) as { status: TaskStatus } | undefined;
          if (tRow && tRow.status === "superseded") continue;
        }
        requiredTotal += 1;
        const extra = { gate_id: gate.id, ...(gate.task_id ? { task_id: gate.task_id } : {}) };
        if (!latest) gateFail("RESULT_MISSING", extra);
        if (latest.passed !== 1) gateFail("RESULT_FAILED", extra);
        if (isGateIndependent(gate)) {
          assertEnforcedResultBinding(parseJsonObject(latest.evidence_json), opts.authMode, gate.id, gate.task_id);
          if (gate.task_id !== null) enforceIndependentReviewerForTasks(db, gate.id, [gate.task_id], latest.actor, opts.authMode);
        }
      }
    }
    gatesOut.push(toGateEval(gate, latest, !latest ? "missing" : latest.passed === 1 ? "passed" : "failed", false));
  }
  if (integrationGateCount === 0) gateFail("INTEGRATION_GATE_REQUIRED", { goal_id: goalId });
  return { goal_id: goalId, passed: true, required_total: requiredTotal, required_passed: requiredTotal, missing_gates: [], failed_gates: [], stale_gates: [], gates: gatesOut, candidate: M };
}

export function createVerifyHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "verify.register_gate": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ gate: VerifierGateRecord }> => {
      for (const alias of ["scope", "repo_id", "expected_base_sha", "verifier_version"]) {
        if (Object.prototype.hasOwnProperty.call(params, alias)) {
          throw new LoopdError("INVALID_ARGUMENT", `${alias} must be nested under spec.delivery, not top-level params`, { field: alias });
        }
      }
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const name = requireNonEmptyString(params.name, "name");
      const id = optionalString(params.id, "id") ?? `gate_${randomUUID()}`;
      const required = optionalBoolean(params.required, "required", true);
      const kind = optionalEnum(params.kind, "kind", GATE_KINDS) ?? "automated";
      const taskId = optionalString(params.task_id, "task_id");
      const requireIndependent = optionalBoolean(params.require_independent_reviewer, "require_independent_reviewer", kind === "human");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const rawSpec = optionalObject(params.spec, "spec");
      const deliveryPolicy = parseDeliveryPolicy(rawSpec.delivery);
      if (deliveryPolicy !== null) {
        if (kind !== "automated") throw new LoopdError("INVALID_ARGUMENT", "Delivery-typed gates must have kind='automated'", { field: "kind" });
        if (deliveryPolicy.scope === "task" && taskId === null) throw new LoopdError("INVALID_ARGUMENT", "spec.delivery.scope='task' requires task_id", { field: "task_id" });
        if (deliveryPolicy.scope === "integration" && taskId !== null) throw new LoopdError("INVALID_ARGUMENT", "spec.delivery.scope='integration' forbids task_id", { field: "task_id" });
      }
      const specJson = canonicalJson(deliveryPolicy !== null ? { ...rawSpec, delivery: deliveryPolicy } : rawSpec);

      const gate = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        requireGoalExists(db, goalId);
        assertNotCompletedDeliveryGoal(db, goalId, required && deliveryPolicy !== null);
        assertFreshLedger(db, goalId, ifLedgerSeq);
        if (taskId !== null) {
          const task = db.prepare("SELECT id, goal_id FROM tasks WHERE id = ?").get(taskId) as { id: string; goal_id: string } | undefined;
          if (!task) throw new LoopdError("NOT_FOUND", `Task not found: ${taskId}`, { task_id: taskId });
          if (task.goal_id !== goalId) throw new LoopdError("INVALID_ARGUMENT", `Task ${taskId} belongs to goal ${task.goal_id}, not ${goalId}`, { task_id: taskId, goal_id: goalId });
        }
        if (deliveryPolicy !== null) assertManifestMatchesPin(getGoalDeliveryState(db, goalId).pin, deliveryPolicy.repo_id, deliveryPolicy.expected_base_sha, { gate_id: id });
        if (db.prepare("SELECT id FROM verifier_gates WHERE id = ?").get(id)) throw new LoopdError("CONFLICT", `Verifier gate already exists: ${id}`, { id });
        const now = clock();
        db.prepare("INSERT INTO verifier_gates (id, goal_id, name, required, spec_json, created_at_ms, kind, task_id, require_independent_reviewer) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
          .run(id, goalId, name, required ? 1 : 0, specJson, now, kind, taskId, requireIndependent ? 1 : 0);
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "verify.gate_registered",
          payload: { gate_id: id, name, required, kind, task_id: taskId, require_independent_reviewer: requireIndependent },
          created_at_ms: now,
        });
        return { id, goal_id: goalId, name, required, spec: parseJsonObject(specJson), created_at_ms: now, kind, task_id: taskId, require_independent_reviewer: requireIndependent };
      });
      return { gate };
    },

    "verify.record_result": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ result: VerifierResultRecord; replayed?: boolean; request_digest?: string }> => {
      for (const alias of ["base_sha", "artifact_digest", "verifier_version"]) {
        if (Object.prototype.hasOwnProperty.call(params, alias)) {
          throw new LoopdError("INVALID_ARGUMENT", `${alias} must be supplied inside params.candidate, not top-level params`, { field: alias });
        }
      }
      const gateId = requireNonEmptyString(params.gate_id, "gate_id");
      const explicitGoalId = optionalString(params.goal_id, "goal_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const passed = requireBoolean(params.passed, "passed");
      const requestedId = optionalString(params.id, "id");
      const id = requestedId ?? `vres_${randomUUID()}`;
      const effectId = optionalString(params.effect_id, "effect_id");
      const subjectSha = optionalString(params.subject_sha, "subject_sha");
      const rawActor = optionalString(params.actor, "actor");
      const suppliedActor = ctx.authMode === "enforce" ? rawActor : (rawActor?.trim() ?? null);
      const actor = resolveBoundPrincipal(ctx, suppliedActor, "actor", false);
      const artifactRefs = validateArtifactRefs(params.artifact_refs, "artifact_refs");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const rawEvidence = optionalObject(params.evidence, "evidence");
      if (Object.prototype.hasOwnProperty.call(rawEvidence, "_loopd")) throw new LoopdError("INVALID_ARGUMENT", "evidence._loopd is server-reserved", { field: "evidence._loopd" });
      const rawCandidate = params.candidate !== undefined && params.candidate !== null ? parseCandidateManifest(params.candidate, "either", "candidate") : null;
      const artifactRefsJson = canonicalJson(artifactRefs);
      const digest = effectId !== null
        ? sha256Hex(canonicalJson({
            op: "verify.record_result", gate_id: gateId, goal_id: explicitGoalId, turn_id: turnId,
            passed, subject_sha: subjectSha, actor: suppliedActor, artifact_refs: artifactRefs, evidence: rawEvidence, candidate: rawCandidate,
            ...(requestedId !== null ? { id: requestedId } : {}),
          }))
        : null;
      const binding = receiptBindingFromCtx("verify.record_result", ctx);

      return storage.enqueueWrite((db) => {
        const activeIdentity = ctx.verifyInTx?.(db) ?? ctx.identity;
        if (effectId !== null && digest !== null) {
          const replayed = checkIdempotencyReceipt<{ result: VerifierResultRecord }>(db, effectId, digest, binding);
          if (replayed) return replayed;
        }
        const gate = db.prepare("SELECT * FROM verifier_gates WHERE id = ?").get(gateId) as unknown as GateRow | undefined;
        if (!gate) throw new LoopdError("NOT_FOUND", `Verifier gate not found: ${gateId}`, { gate_id: gateId });
        if (ctx.authMode === "enforce" && (gate.kind ?? "automated") === "human") assertScopeAuthorized(activeIdentity!, "admin", "verify.record_result");
        if (explicitGoalId !== null && explicitGoalId !== gate.goal_id) throw new LoopdError("INVALID_ARGUMENT", `goal_id ${explicitGoalId} does not match gate goal_id ${gate.goal_id}`, { gate_id: gateId });
        assertNotCompletedDeliveryGoal(db, gate.goal_id, rawCandidate !== null);
        assertFreshLedger(db, gate.goal_id, ifLedgerSeq);

        if (turnId !== null && ctx.authMode === "enforce") {
          const turnRow = db.prepare("SELECT goal_id, agent_id FROM turns WHERE id = ?").get(turnId) as { goal_id: string; agent_id: string } | undefined;
          if (!turnRow) throw new LoopdError("NOT_FOUND", `Turn not found: ${turnId}`, { turn_id: turnId });
          if (turnRow.goal_id !== gate.goal_id) throw new LoopdError("INVALID_ARGUMENT", `turn_id ${turnId} belongs to goal ${turnRow.goal_id}, not ${gate.goal_id}`, { turn_id: turnId });
          assertPersistedOwnership(ctx, turnRow.agent_id, `turn:${turnId}`);
        }

        const policy = storedGatePolicy(gate.spec_json);
        const needsIndependent = isGateIndependent(gate);
        let boundCandidate: CandidateManifest | null = null;
        if (policy !== null) {
          if (!rawCandidate) gateFail("DELIVERY_INPUT_REQUIRED", { gate_id: gateId });
          boundCandidate = parseCandidateManifest(rawCandidate, policy.scope === "task" ? "leaf" : "integrated", "candidate");
          if (subjectSha !== boundCandidate.candidate_sha) gateFail("SUBJECT_MISMATCH", { gate_id: gateId });
          if (artifactRefs.length !== 1 || artifactRefs[0] !== `artifact://sha256/${boundCandidate.artifact_digest}`) gateFail("ARTIFACT_MISMATCH", { gate_id: gateId });
          if (boundCandidate.repo_id !== policy.repo_id) gateFail("REPO_MISMATCH", { gate_id: gateId });
          if (boundCandidate.base_sha !== policy.expected_base_sha) gateFail("BASE_MISMATCH", { gate_id: gateId });
          if (policy.verifier_version && boundCandidate.verifier_version !== policy.verifier_version) gateFail("VERIFIER_MISMATCH", { gate_id: gateId });
          if (policy.scope === "task") {
            const tRow = db.prepare("SELECT id, candidate_json FROM tasks WHERE id = ?").get(gate.task_id!) as { id: string; candidate_json: string | null } | undefined;
            if (!tRow) throw new LoopdError("NOT_FOUND", `Task not found: ${gate.task_id}`, { task_id: gate.task_id });
            if (!tRow.candidate_json) gateFail("CANDIDATE_REQUIRED", { gate_id: gateId, task_id: gate.task_id });
            assertManifestMatchesExpected(boundCandidate, JSON.parse(tRow.candidate_json) as CandidateManifest, { gate_id: gateId, task_id: gate.task_id });
          } else {
            const delivery = getGoalDeliveryState(db, gate.goal_id);
            if (delivery.sources.length === 0 || canonicalJson(boundCandidate.integration_of) !== canonicalJson(delivery.sources)) gateFail("INPUTS_MISMATCH", { gate_id: gateId });
          }
        }
        if (needsIndependent) {
          if (policy?.scope === "integration" && boundCandidate?.integration_of) enforceIndependentReviewerForTasks(db, gateId, boundCandidate.integration_of.map((s) => s.task_id), actor, ctx.authMode);
          else if (gate.task_id !== null) enforceIndependentReviewerForTasks(db, gateId, [gate.task_id], actor, ctx.authMode);
        }

        const storedEvidence: Record<string, unknown> = { ...rawEvidence };
        if (boundCandidate !== null) storedEvidence._loopd = { auth_mode: ctx.authMode, candidate: boundCandidate };
        else if (needsIndependent) storedEvidence._loopd = { auth_mode: ctx.authMode };
        const evidenceJson = canonicalJson(storedEvidence);

        if (db.prepare("SELECT id FROM verifier_results WHERE id = ?").get(id)) throw new LoopdError("CONFLICT", `Verifier result already exists: ${id}`, { id });
        const now = clock();
        db.prepare("INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, actor, effect_id, subject_sha, artifact_refs_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
          .run(id, gateId, gate.goal_id, turnId, passed ? 1 : 0, evidenceJson, now, actor, effectId, subjectSha, artifactRefsJson);
        appendLedgerEvent(db, {
          goal_id: gate.goal_id, turn_id: turnId, kind: "verify.result_recorded", created_at_ms: now,
          payload: {
            result_id: id, gate_id: gateId, turn_id: turnId, passed,
            ...(subjectSha !== null ? { subject_sha: subjectSha } : {}),
            ...(actor !== null ? { actor } : {}),
            ...(artifactRefs.length > 0 ? { artifact_refs: artifactRefs } : {}),
          },
        });
        const rec: VerifierResultRecord = {
          id, gate_id: gateId, goal_id: gate.goal_id, turn_id: turnId, passed,
          evidence: parseJsonObject(evidenceJson), created_at_ms: now, decision: null, actor, note: null,
          effect_id: effectId, subject_sha: subjectSha, artifact_refs: artifactRefs,
          ...(boundCandidate !== null ? { candidate: boundCandidate } : {}),
        };
        if (effectId !== null && digest !== null) {
          storeIdempotencyReceipt(db, effectId, digest, { result: rec }, now, binding);
          return { result: rec, request_digest: digest, replayed: false };
        }
        return { result: rec };
      });
    },

    "verify.list_results": (params: Record<string, unknown>): { results: VerifierResultRecord[] } => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const gateId = optionalString(params.gate_id, "gate_id");
      const taskId = optionalString(params.task_id, "task_id");
      const limit = Math.min(optionalPositiveInt(params.limit, "limit") ?? 100, 1000);
      const results = storage.read((db) => {
        requireGoalExists(db, goalId);
        const where = ["r.goal_id = ?"], args: Array<string | number> = [goalId];
        if (gateId !== null) { where.push("r.gate_id = ?"); args.push(gateId); }
        if (taskId !== null) { where.push("g.task_id = ?"); args.push(taskId); }
        const join = taskId !== null ? " JOIN verifier_gates g ON g.id = r.gate_id" : "";
        const sql = `SELECT r.id, r.gate_id, r.goal_id, r.turn_id, r.passed, r.evidence_json, r.created_at_ms, r.decision, r.actor, r.note, r.effect_id, r.subject_sha, r.artifact_refs_json FROM verifier_results r${join} WHERE ${where.join(" AND ")} ORDER BY r.rowid DESC LIMIT ?`;
        return (db.prepare(sql).all(...args, limit) as unknown as ResultRow[]).map(rowToResult);
      });
      return { results };
    },

    "verify.evaluate": (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): VerifierEvaluationRecord => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const taskId = optionalString(params.task_id, "task_id");
      const expectedSubjectSha = optionalString(params.expected_subject_sha, "expected_subject_sha");
      const expectedBaseSha = optionalString(params.expected_base_sha, "expected_base_sha");
      const strict = optionalBoolean(params.strict ?? params.enforce, "strict", false);
      const candidate = params.candidate !== undefined && params.candidate !== null ? parseCandidateManifest(params.candidate, taskId !== null ? "leaf" : "integrated", "candidate") : null;

      return storage.read((db) => {
        if (getGoalDeliveryState(db, goalId).isDeliveryGoal || candidate !== null || expectedBaseSha !== null) {
          return evaluateDeliveryBarrierInTx(db, goalId, { taskId, expectedBaseSha, expectedSubjectSha, candidate, authMode: ctx.authMode });
        }
        const evaluation = evaluateGoalGates(db, goalId, taskId, expectedSubjectSha);
        if (strict && !evaluation.passed) {
          throw new LoopdError("GATE_FAILED", `Verification failed for goal ${goalId}`, {
            goal_id: goalId, required_total: evaluation.required_total, missing_gates: evaluation.missing_gates,
            failed_gates: evaluation.failed_gates, stale_gates: evaluation.stale_gates ?? [],
            ...(expectedSubjectSha !== null ? { expected_subject_sha: expectedSubjectSha } : {}),
          });
        }
        return evaluation;
      });
    },

    "verify.decide_human": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<VerifyDecideHumanResult> => {
      const gateId = requireNonEmptyString(params.gate_id, "gate_id");
      const decision: HumanDecision = requireEnum(params.decision, "decision", HUMAN_DECISIONS);
      const rawActor = optionalString(params.actor, "actor");
      const suppliedActor = ctx.authMode === "enforce" ? rawActor : (rawActor?.trim() ?? null);
      const actor = resolveBoundPrincipal(ctx, suppliedActor, "actor", true)!;
      const note = optionalString(params.note, "note");
      const effectId = requireNonEmptyString(params.effect_id, "effect_id");
      const explicitTaskId = optionalString(params.task_id, "task_id");
      const subjectSha = optionalString(params.subject_sha, "subject_sha");
      const artifactRefs = validateArtifactRefs(params.artifact_refs, "artifact_refs");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const rt = parseRedirectTask(params.redirect_task);
      const digestInput: Record<string, unknown> = {
        op: "verify.decide_human", gate_id: gateId, decision, actor: suppliedActor, note, task_id: explicitTaskId,
        redirect_task: rt ? { id: rt.id, title: rt.title, payload: rt.payload, depends_on: rt.depends_on ? [...rt.depends_on].sort(codePointCompare) : null, max_attempts: rt.max_attempts ?? null, not_before_ms: rt.not_before_ms ?? null } : null,
      };
      if (subjectSha !== null) digestInput.subject_sha = subjectSha;
      if (artifactRefs.length > 0) digestInput.artifact_refs = artifactRefs;
      const requestDigest = sha256Hex(canonicalJson(digestInput));
      const binding = receiptBindingFromCtx("verify.decide_human", ctx);

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const replayed = checkIdempotencyReceipt<VerifyDecideHumanResult>(db, effectId, requestDigest, binding);
        if (replayed) return replayed;

        const gateRow = db.prepare("SELECT * FROM verifier_gates WHERE id = ?").get(gateId) as unknown as GateRow | undefined;
        if (!gateRow) throw new LoopdError("NOT_FOUND", `Verifier gate not found: ${gateId}`, { gate_id: gateId });
        if ((gateRow.kind ?? "automated") !== "human") throw new LoopdError("CONFLICT", `Verifier gate ${gateId} is '${gateRow.kind ?? "automated"}', expected 'human'`, { gate_id: gateId, kind: gateRow.kind ?? "automated" });
        if (explicitTaskId !== null && gateRow.task_id !== null && explicitTaskId !== gateRow.task_id) {
          throw new LoopdError("INVALID_ARGUMENT", `task_id ${explicitTaskId} does not match gate task_id ${gateRow.task_id}`, { gate_id: gateId, task_id: explicitTaskId, gate_task_id: gateRow.task_id });
        }
        assertNotCompletedDeliveryGoal(db, gateRow.goal_id);
        assertFreshLedger(db, gateRow.goal_id, ifLedgerSeq);

        const targetTaskId = explicitTaskId ?? gateRow.task_id ?? null;
        let taskRow: TaskRow | undefined;
        if (targetTaskId !== null) {
          taskRow = db.prepare("SELECT * FROM tasks WHERE id = ?").get(targetTaskId) as unknown as TaskRow | undefined;
          if (!taskRow) throw new LoopdError("NOT_FOUND", `Task not found: ${targetTaskId}`, { task_id: targetTaskId });
          if (taskRow.goal_id !== gateRow.goal_id) throw new LoopdError("INVALID_ARGUMENT", `Task ${targetTaskId} belongs to goal ${taskRow.goal_id}, not ${gateRow.goal_id}`, { task_id: targetTaskId, goal_id: gateRow.goal_id });
          if (taskRow.last_owner || taskRow.owner || ctx.authMode === "enforce") enforceIndependentReviewerForTasks(db, gateId, [targetTaskId], actor, ctx.authMode);
        }
        const goalRow = db.prepare("SELECT * FROM goals WHERE id = ?").get(gateRow.goal_id) as unknown as GoalRow | undefined;
        if (!goalRow) throw new LoopdError("NOT_FOUND", `Goal not found: ${gateRow.goal_id}`, { goal_id: gateRow.goal_id });

        const now = clock();
        let outGoal: GoalRecord | undefined, outTask: TaskRecord | undefined, replacement: TaskRecord | undefined, rewired: string[] | undefined;

        if (targetTaskId !== null && taskRow) {
          if (decision === "redirect") {
            if (!rt || (rt.title === null && rt.id === null)) throw new LoopdError("INVALID_ARGUMENT", "redirect_task with title or id is required for task-level redirect", { field: "redirect_task" });
            const sup = supersedeTaskInTx(db, { task_id: targetTaskId, new_task_id: rt.id, title: rt.title, payload: rt.payload, depends_on: rt.depends_on, max_attempts: rt.max_attempts, not_before_ms: rt.not_before_ms, rewire_dependents: true, release_lease: true }, now);
            outTask = sup.superseded; replacement = sup.replacement; rewired = sup.rewired_dependents;
          } else {
            if (decision === "approve" && taskRow.status === "waiting_human") {
              assertOneChange(db.prepare("UPDATE tasks SET status = 'pending', last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, not_before_ms = 0, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(taskRow.version + 1, now, targetTaskId, taskRow.version).changes, "task", targetTaskId);
              releaseTaskLease(db, targetTaskId, now);
            } else if (decision === "reject" && !TERMINAL_TASKS.has(taskRow.status)) {
              closeActiveTaskTurnsInTx(db, targetTaskId, taskRow.goal_id, now, { turnStatus: "failed", failureClass: "task_fail", progressMade: false, reservationMode: "release", releaseReason: "human_rejected", recordProgress: false, eventKind: "turn.settled" });
              assertOneChange(db.prepare("UPDATE tasks SET status = 'failed', last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, last_failure_class = 'fatal', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(taskRow.version + 1, now, targetTaskId, taskRow.version).changes, "task", targetTaskId);
              releaseTaskLease(db, targetTaskId, now);
            }
            outTask = rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(targetTaskId) as unknown as TaskRow);
          }
        } else {
          if ((decision === "approve" || decision === "redirect") && goalRow.status === "waiting_human") {
            assertLegalGoalTransition(goalRow.id, goalRow.status, "active", { gate_id: gateId });
            assertOneChange(db.prepare("UPDATE goals SET status = 'active', wait_spec_json = NULL, no_progress_streak = 0, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(goalRow.version + 1, now, goalRow.id, goalRow.version).changes, "goal", goalRow.id);
          } else if (decision === "reject") {
            assertLegalGoalTransition(goalRow.id, goalRow.status, "failed", { gate_id: gateId });
            assertOneChange(db.prepare("UPDATE goals SET status = 'failed', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?").run(goalRow.version + 1, now, goalRow.id, goalRow.version).changes, "goal", goalRow.id);
          }
          if (decision === "redirect" && rt !== null) replacement = insertGoalRedirectTask(db, goalRow.id, rt, now);
          outGoal = rowToGoal(db.prepare("SELECT * FROM goals WHERE id = ?").get(goalRow.id) as unknown as GoalRow);
        }

        const resultId = `vres_${randomUUID()}`, passed = decision === "approve", artifactRefsJson = canonicalJson(artifactRefs);
        const evidenceJson = canonicalJson({
          decision, actor, _loopd: { auth_mode: ctx.authMode },
          ...(note !== null ? { note } : {}), ...(targetTaskId !== null ? { task_id: targetTaskId } : {}),
          ...(subjectSha !== null ? { subject_sha: subjectSha } : {}), ...(replacement ? { replacement_task_id: replacement.id } : {}),
        });
        db.prepare("INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms, decision, actor, note, effect_id, subject_sha, artifact_refs_json) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
          .run(resultId, gateId, gateRow.goal_id, passed ? 1 : 0, evidenceJson, now, decision, actor, note, effectId, subjectSha, artifactRefsJson);
        appendLedgerEvent(db, {
          goal_id: gateRow.goal_id, turn_id: null, kind: "gate.decided", digest: requestDigest, created_at_ms: now,
          payload: {
            result_id: resultId, gate_id: gateId, decision, passed, actor, note, effect_id: effectId, task_id: targetTaskId, request_digest: requestDigest,
            ...(subjectSha !== null ? { subject_sha: subjectSha } : {}), ...(artifactRefs.length > 0 ? { artifact_refs: artifactRefs } : {}),
            ...(replacement ? { replacement_task_id: replacement.id } : {}), ...(rewired && rewired.length > 0 ? { rewired_dependents: rewired } : {}),
          },
        });
        const response: VerifyDecideHumanResult = {
          result: { id: resultId, gate_id: gateId, goal_id: gateRow.goal_id, turn_id: null, passed, evidence: parseJsonObject(evidenceJson), created_at_ms: now, decision, actor, note, effect_id: effectId, subject_sha: subjectSha, artifact_refs: artifactRefs },
          gate: rowToGate(gateRow), ...(outGoal ? { goal: outGoal } : {}), ...(outTask ? { task: outTask } : {}), ...(replacement ? { replacement } : {}),
          effect_id: effectId, request_digest: requestDigest, replayed: false,
        };
        storeIdempotencyReceipt(db, effectId, requestDigest, response, now, binding);
        return response;
      });
    },
  };
}
