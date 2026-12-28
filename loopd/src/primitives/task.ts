import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import { assertPersistedOwnership, resolveBoundPrincipal } from "./auth.ts";
import {
  LoopdError, normalizeStringList, optionalBoolean, optionalEnum, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, optionalStringArray, optionalTrimmedString, requireEnum, requireNonEmptyString,
} from "./errors.ts";
import {
  RUNNABLE_GOAL_STATUS_SQL, assertFreshLedger, assertGoalRunnable, assertNoCycleInTx,
  closeActiveTaskTurnsInTx, parseStoredWaitSpec, parseWaitSpec, supersedeTaskInTx,
} from "./tx_helpers.ts";
import {
  FAILURE_CLASSES, TRUSTED_LOCAL_CTX, appendLedgerEvent, canonicalJson, checkIdempotencyReceipt,
  codePointCompare, parseJsonObject, prepareCached, receiptBindingFromCtx, requireGoalExists,
  sha256Hex, storeIdempotencyReceipt,
  type CandidateManifest, type Clock, type FailureClass, type RpcExecContext,
  type StorageBackend, type TaskRecord, type TaskStatus,
} from "./types.ts";
import {
  assertManifestMatchesPin, assertNotCompletedDeliveryGoal, getGoalDeliveryState,
  parseCandidateManifest, parseDeliveryPolicy,
} from "./verify.ts";

export { assertNoCycleInTx as assertNoCycle } from "./tx_helpers.ts";

export const TASK_STATUSES: readonly TaskStatus[] = [
  "pending", "claimed", "waiting_external", "waiting_human", "completed", "failed", "superseded",
];
const WAIT_STATUSES = ["waiting_external", "waiting_human"] as const;

interface TaskRow {
  id: string; goal_id: string; title: string; payload_json: string; status: TaskStatus;
  owner: string | null; lease_fencing_token: number | null; superseded_by: string | null;
  version: number; created_at_ms: number; updated_at_ms: number; wait_spec_json: string | null;
  attempt_count: number; max_attempts: number; not_before_ms: number; last_failure_class: FailureClass | null;
  role: string; tags_json: string; last_owner?: string | null; last_owner_verified?: number; candidate_json?: string | null;
}
interface LeaseRow { resource_key: string; owner: string | null; fencing_token: number; expires_at_ms: number; }
export interface TaskCompleteResult { task: TaskRecord; candidate?: CandidateManifest; effect_id?: string; request_digest?: string; replayed?: boolean; }
export interface TaskFailResult { task: TaskRecord; effect_id?: string; request_digest?: string; replayed?: boolean; }

const computeRetryBackoffMs = (attemptCount: number, baseMs = 5_000): number =>
  baseMs <= 0 ? 0 : Math.min(300_000, baseMs * (2 ** Math.min(30, Math.max(0, attemptCount - 1))));
const getTaskDeps = (db: DatabaseSync, taskId: string): string[] =>
  (prepareCached(db, "SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(taskId) as unknown as Array<{ depends_on_id: string }>).map((r) => r.depends_on_id).sort(codePointCompare);
const parseTagsJson = (raw: string | null | undefined): string[] => {
  if (!raw) return [];
  try { const p: unknown = JSON.parse(raw); return Array.isArray(p) ? p.filter((v): v is string => typeof v === "string") : []; } catch { return []; }
};
const assertOneChange = (changes: number | bigint, id: string): void => {
  if (Number(changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });
};
function leaseNotCurrent(details: Record<string, unknown>): never {
  throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", { reason: "LEASE_NOT_CURRENT", ...details });
}

function rowToTask(db: DatabaseSync, row: TaskRow): TaskRecord {
  const rec: TaskRecord = {
    id: row.id, goal_id: row.goal_id, title: row.title, payload: parseJsonObject(row.payload_json),
    status: row.status, owner: row.owner, lease_fencing_token: row.lease_fencing_token,
    superseded_by: row.superseded_by, depends_on: getTaskDeps(db, row.id),
    version: row.version, created_at_ms: row.created_at_ms, updated_at_ms: row.updated_at_ms,
    wait_spec: parseStoredWaitSpec(row.wait_spec_json), attempt_count: row.attempt_count ?? 0,
    max_attempts: row.max_attempts ?? 3, not_before_ms: row.not_before_ms ?? 0,
    last_failure_class: row.last_failure_class ?? null, role: row.role ?? "", tags: parseTagsJson(row.tags_json),
    last_owner: row.last_owner ?? null, last_owner_verified: (row.last_owner_verified ?? 0) === 1,
  };
  if (row.candidate_json) rec.candidate = JSON.parse(row.candidate_json) as CandidateManifest;
  return rec;
}

function loadTaskOrThrow(db: DatabaseSync, id: string, expectedVersion?: number): TaskRow {
  const row = prepareCached(db, "SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Task not found: ${id}`, { id });
  if (expectedVersion !== undefined && row.version !== expectedVersion) {
    throw new LoopdError("CONFLICT", `Task version mismatch for ${id}: expected ${expectedVersion}, actual ${row.version}`, { id, expected_version: expectedVersion, actual_version: row.version });
  }
  return row;
}

const getIncompleteDeps = (db: DatabaseSync, taskId: string): string[] =>
  (prepareCached(db, "SELECT d.depends_on_id AS id FROM task_deps d JOIN tasks t ON t.id = d.depends_on_id WHERE d.task_id = ? AND t.status != 'completed' ORDER BY d.depends_on_id ASC")
    .all(taskId) as unknown as Array<{ id: string }>).map((r) => r.id).sort(codePointCompare);

const getLeaseRow = (db: DatabaseSync, resourceKey: string): LeaseRow | undefined =>
  prepareCached(db, "SELECT resource_key, owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = ?").get(resourceKey) as LeaseRow | undefined;

function deactivateMatchingTaskLease(db: DatabaseSync, resourceKey: string, taskOwner: string | null, taskToken: number | null, now: number): void {
  if (taskToken !== null && taskOwner !== null) {
    prepareCached(db, "UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner = ? AND fencing_token = ?").run(now, resourceKey, taskOwner, taskToken);
  } else if (taskOwner !== null) {
    prepareCached(db, "UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner = ?").run(now, resourceKey, taskOwner);
  }
}

function assertLeaseOwnerMatch(ctx: RpcExecContext, taskId: string, resourceKey: string, leaseOwner: string, owner: string | null): void {
  if (owner === null || leaseOwner === owner) return;
  if (ctx.authMode === "enforce") throw new LoopdError("PERMISSION_DENIED", "PRINCIPAL_MISMATCH", { reason: "PRINCIPAL_MISMATCH", task_id: taskId, resource: resourceKey });
  throw new LoopdError("CONFLICT", `Lease ${resourceKey} is held by ${leaseOwner}, not ${owner}`, { task_id: taskId, owner, current_owner: leaseOwner });
}

function verifyLeasedMutation(
  db: DatabaseSync, task: TaskRow, now: number, owner: string | null,
  fencingToken: number | undefined, leaseResourceKey: string | null, ctx: RpcExecContext,
): void {
  const resourceKey = leaseResourceKey ?? `task:${task.id}`;
  const lease = getLeaseRow(db, resourceKey);
  if (task.lease_fencing_token !== null) {
    if (fencingToken === undefined || fencingToken !== task.lease_fencing_token) {
      leaseNotCurrent({ task_id: task.id, fencing_token: fencingToken ?? null, expected_fencing_token: task.lease_fencing_token });
    }
    if (lease) {
      if (lease.owner === null || lease.expires_at_ms <= now || lease.fencing_token !== fencingToken) {
        leaseNotCurrent({ task_id: task.id, resource_key: resourceKey, current_fencing_token: lease.fencing_token });
      }
      assertLeaseOwnerMatch(ctx, task.id, resourceKey, lease.owner, owner);
    }
    return;
  }
  if (lease && lease.owner !== null && lease.expires_at_ms > now) {
    if (fencingToken !== undefined && fencingToken !== lease.fencing_token) {
      leaseNotCurrent({ task_id: task.id, resource_key: resourceKey, fencing_token: fencingToken, current_fencing_token: lease.fencing_token });
    }
    assertLeaseOwnerMatch(ctx, task.id, resourceKey, lease.owner, owner);
  } else if (fencingToken !== undefined && lease) {
    leaseNotCurrent({ task_id: task.id, resource_key: resourceKey });
  }
}

const parseMutationGuard = (params: Record<string, unknown>) => ({
  id: requireNonEmptyString(params.id ?? params.task_id, "id"),
  suppliedOwner: optionalString(params.owner ?? params.agent_id, "owner"),
  expectedVersion: optionalPositiveInt(params.expected_version, "expected_version"),
  fencingToken: optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token"),
  leaseResourceKey: optionalString(params.lease_resource_key, "lease_resource_key"),
  ifLedgerSeq: optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq"),
});

function assertClaimedOwner(row: TaskRow, owner: string | null, ctx: RpcExecContext): void {
  if (row.status !== "claimed") return;
  if (ctx.authMode === "enforce") { assertPersistedOwnership(ctx, row.owner, `task:${row.id}`); return; }
  if (owner !== null && row.owner !== null && row.owner !== owner) {
    throw new LoopdError("CONFLICT", `Task ${row.id} is claimed by ${row.owner}, not ${owner}`, { id: row.id, owner, current_owner: row.owner });
  }
}

const reloadTask = (db: DatabaseSync, id: string): TaskRecord =>
  rowToTask(db, prepareCached(db, "SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow);

const INSERT_TASK_SQL = "INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class, role, tags_json) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?, NULL, 0, ?, ?, NULL, ?, ?)";

export function createTaskHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "task.add": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ task: TaskRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const title = requireNonEmptyString(params.title, "title");
      const id = optionalString(params.id, "id") ?? `task_${randomUUID()}`;
      const payloadObj = optionalObject(params.payload, "payload"), payloadJson = canonicalJson(payloadObj);
      const deps = optionalStringArray(params.depends_on ?? params.deps, "depends_on");
      const blocks = optionalStringArray(params.blocks, "blocks");
      const maxAttempts = optionalPositiveInt(params.max_attempts, "max_attempts") ?? 3;
      const notBeforeMs = optionalNonNegativeInt(params.not_before_ms, "not_before_ms") ?? 0;
      const role = optionalTrimmedString(params.role, "role"), tags = normalizeStringList(params.tags, "tags");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const sortedDeps = deps.length > 0 ? [...deps].sort(codePointCompare) : [];

      const task = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        requireGoalExists(db, goalId);
        assertNotCompletedDeliveryGoal(db, goalId);
        assertFreshLedger(db, goalId, ifLedgerSeq);
        if (prepareCached(db, "SELECT id FROM tasks WHERE id = ?").get(id)) throw new LoopdError("CONFLICT", `Task already exists: ${id}`, { id });

        const proposedEdges: Array<[string, string]> = [];
        for (const depId of deps) {
          if (depId === id) throw new LoopdError("CYCLE_DETECTED", `Task ${id} cannot depend on itself`, { task_id: id, cycle: [id, depId] });
          proposedEdges.push([id, depId]);
        }
        for (const blkId of blocks) {
          if (blkId === id) throw new LoopdError("CYCLE_DETECTED", `Task ${id} cannot block itself`, { task_id: blkId, cycle: [id, id] });
          proposedEdges.push([blkId, id]);
        }
        if (proposedEdges.length > 0) {
          const checkStmt = prepareCached(db, "SELECT id, goal_id, status, superseded_by FROM tasks WHERE id = ?");
          for (const depId of deps) {
            const ref = checkStmt.get(depId) as { id: string; goal_id: string; status: TaskStatus; superseded_by: string | null } | undefined;
            if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${depId}`, { task_id: depId });
            if (ref.goal_id !== goalId) throw new LoopdError("CONFLICT", "DEPENDENCY_GOAL_MISMATCH", { reason: "DEPENDENCY_GOAL_MISMATCH", dependency_id: depId, task_id: depId });
            if (ref.status === "superseded") throw new LoopdError("CONFLICT", "DEPENDENCY_SUPERSEDED", { reason: "DEPENDENCY_SUPERSEDED", dependency_id: depId, superseded_by: ref.superseded_by, task_id: depId });
          }
          for (const blkId of blocks) {
            const ref = checkStmt.get(blkId) as { id: string; goal_id: string; status: TaskStatus; superseded_by: string | null } | undefined;
            if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${blkId}`, { task_id: blkId });
            if (ref.goal_id !== goalId) throw new LoopdError("CONFLICT", "DEPENDENCY_GOAL_MISMATCH", { reason: "DEPENDENCY_GOAL_MISMATCH", dependency_id: blkId, task_id: blkId });
            if (ref.status !== "pending") throw new LoopdError("CONFLICT", "BLOCK_TARGET_NOT_PENDING", { reason: "BLOCK_TARGET_NOT_PENDING", task_id: blkId, status: ref.status });
          }
          assertNoCycleInTx(db, proposedEdges);
        }

        const now = clock();
        prepareCached(db, INSERT_TASK_SQL).run(id, goalId, title, payloadJson, now, now, maxAttempts, notBeforeMs, role, canonicalJson(tags));
        if (proposedEdges.length > 0) {
          const insertDep = prepareCached(db, "INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
          const bumpVersion = prepareCached(db, "UPDATE tasks SET version = version + 1, updated_at_ms = ? WHERE id = ?");
          for (const depId of deps) insertDep.run(id, depId);
          for (const blkId of blocks) if (Number(insertDep.run(blkId, id).changes) === 1) bumpVersion.run(now, blkId);
        }
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "task.added", created_at_ms: now,
          payload: { task_id: id, title, depends_on: sortedDeps, max_attempts: maxAttempts, not_before_ms: notBeforeMs, role, tags },
        });
        return {
          id, goal_id: goalId, title, payload: payloadObj, status: "pending" as const,
          owner: null, lease_fencing_token: null, superseded_by: null, depends_on: sortedDeps,
          version: 1, created_at_ms: now, updated_at_ms: now, wait_spec: null, attempt_count: 0,
          max_attempts: maxAttempts, not_before_ms: notBeforeMs, last_failure_class: null,
          role, tags, last_owner: null, last_owner_verified: false,
        };
      });
      return { task };
    },

    "task.get": (params: Record<string, unknown>): { task: TaskRecord } => {
      const id = requireNonEmptyString(params.id ?? params.task_id, "id");
      return { task: storage.read((db) => rowToTask(db, loadTaskOrThrow(db, id))) };
    },

    "task.list": (params: Record<string, unknown>): { tasks: TaskRecord[] } => {
      const goalId = optionalString(params.goal_id, "goal_id"), status = optionalEnum(params.status, "status", TASK_STATUSES) ?? null;
      const owner = optionalString(params.owner, "owner"), role = optionalTrimmedString(params.role, "role"), tag = optionalTrimmedString(params.tag, "tag");
      const readyOnly = optionalBoolean(params.ready_only, "ready_only", false);
      const limit = optionalPositiveInt(params.limit, "limit") ?? 200, offset = optionalNonNegativeInt(params.offset, "offset") ?? 0;

      const tasks = storage.read((db) => {
        const where: string[] = [], args: Array<string | number> = [];
        if (goalId !== null) { where.push("goal_id = ?"); args.push(goalId); }
        if (status !== null) { where.push("status = ?"); args.push(status); }
        if (owner !== null) { where.push("owner = ?"); args.push(owner); }
        if (role.length > 0) { where.push("role = ?"); args.push(role); }
        if (tag.length > 0) { where.push("EXISTS (SELECT 1 FROM json_each(tasks.tags_json) WHERE json_each.value = ?)"); args.push(tag); }
        if (readyOnly) {
          where.push("status = 'pending'", `EXISTS (SELECT 1 FROM goals g WHERE g.id = tasks.goal_id AND g.status IN ${RUNNABLE_GOAL_STATUS_SQL})`, "not_before_ms <= ?", "attempt_count < max_attempts", "NOT EXISTS (SELECT 1 FROM task_deps d JOIN tasks u ON u.id = d.depends_on_id WHERE d.task_id = tasks.id AND u.status != 'completed')");
          args.push(clock());
        }
        const whereSql = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";
        return (db.prepare(`SELECT * FROM tasks ${whereSql} ORDER BY created_at_ms ASC, id ASC LIMIT ? OFFSET ?`).all(...args, limit, offset) as unknown as TaskRow[]).map((r) => rowToTask(db, r));
      });
      return { tasks };
    },

    "task.claim": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ task: TaskRecord }> => {
      const id = requireNonEmptyString(params.id ?? params.task_id, "id");
      const owner = resolveBoundPrincipal(ctx, optionalString(params.owner ?? params.agent_id, "owner"), "owner", true)!;
      const callerRole = optionalTrimmedString(params.role, "role");
      const expectedVersion = optionalPositiveInt(params.expected_version, "expected_version");
      const fencingToken = optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token");
      const leaseResourceKey = optionalString(params.lease_resource_key, "lease_resource_key");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");

      const task = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertGoalRunnable(db, row.goal_id);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        const taskRole = row.role ?? "";
        if (taskRole !== "" && callerRole !== "" && callerRole !== taskRole) {
          throw new LoopdError("CONFLICT", `Role mismatch for task ${id}: requires role '${taskRole}', caller passed '${callerRole}'`, { id, required_role: taskRole, caller_role: callerRole });
        }

        const resourceKey = leaseResourceKey ?? `task:${id}`;
        const lease = getLeaseRow(db, resourceKey);
        let effectiveToken: number | null = null, hasActiveTakeoverLease = false;
        if (lease && lease.owner !== null && lease.expires_at_ms > now) {
          if (lease.owner !== owner) throw new LoopdError("CONFLICT", `Task ${id} lease ${resourceKey} is held by ${lease.owner}`, { id, resource_key: resourceKey, current_owner: lease.owner });
          if (fencingToken !== undefined && fencingToken !== lease.fencing_token) leaseNotCurrent({ id, fencing_token: fencingToken, current_fencing_token: lease.fencing_token });
          effectiveToken = lease.fencing_token;
          hasActiveTakeoverLease = row.lease_fencing_token !== null && effectiveToken > row.lease_fencing_token;
        } else if (fencingToken !== undefined) {
          if (lease) leaseNotCurrent({ id, resource_key: resourceKey });
          if (row.lease_fencing_token !== null && fencingToken <= row.lease_fencing_token) leaseNotCurrent({ id, fencing_token: fencingToken });
          effectiveToken = fencingToken;
        }

        if (row.status !== "pending" && !(row.status === "claimed" && hasActiveTakeoverLease)) {
          throw new LoopdError("CONFLICT", "TASK_NOT_PENDING", { reason: "TASK_NOT_PENDING", id, status: row.status, current_owner: row.owner, attempt_count: row.attempt_count, max_attempts: row.max_attempts });
        }
        if (row.not_before_ms > now) throw new LoopdError("CONFLICT", "BACKOFF_ACTIVE", { reason: "BACKOFF_ACTIVE", id, not_before_ms: row.not_before_ms, now_ms: now });
        if (row.attempt_count >= row.max_attempts) throw new LoopdError("CONFLICT", "ATTEMPTS_EXHAUSTED", { reason: "ATTEMPTS_EXHAUSTED", id, task_id: id, attempt_count: row.attempt_count, max_attempts: row.max_attempts });
        const incompleteDeps = getIncompleteDeps(db, id);
        if (incompleteDeps.length > 0) throw new LoopdError("CONFLICT", "DEPENDENCIES_UNSATISFIED", { reason: "DEPENDENCIES_UNSATISFIED", id, task_id: id, dependency_ids: incompleteDeps, incomplete_depends_on: incompleteDeps });

        const nextVersion = row.version + 1, nextAttempt = row.attempt_count + 1;
        assertOneChange(
          db.prepare("UPDATE tasks SET status = 'claimed', owner = ?, last_owner = ?, last_owner_verified = ?, lease_fencing_token = ?, attempt_count = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
            .run(owner, owner, ctx.authMode === "enforce" ? 1 : 0, effectiveToken, nextAttempt, nextVersion, now, id, row.version).changes,
          id,
        );
        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.claimed", created_at_ms: now,
          payload: { task_id: id, owner, lease_fencing_token: effectiveToken, attempt_count: nextAttempt, version: nextVersion },
        });
        return reloadTask(db, id);
      });
      return { task };
    },

    "task.complete": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<TaskCompleteResult> => {
      const { id, suppliedOwner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const owner = resolveBoundPrincipal(ctx, suppliedOwner, "owner", false);
      const effectId = optionalString(params.effect_id, "effect_id");
      const result = params.result !== undefined && params.result !== null ? optionalObject(params.result, "result") : null;
      const candidate = params.candidate !== undefined && params.candidate !== null ? parseCandidateManifest(params.candidate, "leaf", "candidate") : null;
      const requestDigest = effectId !== null
        ? sha256Hex(canonicalJson({
            op: "task.complete", id, result,
            ...(suppliedOwner !== null ? { owner: suppliedOwner } : {}),
            ...(expectedVersion !== undefined ? { expected_version: expectedVersion } : {}),
            ...(fencingToken !== undefined ? { fencing_token: fencingToken } : {}),
            ...(leaseResourceKey !== null ? { lease_resource_key: leaseResourceKey } : {}),
            ...(candidate !== null ? { candidate } : {}),
          }))
        : null;
      const binding = receiptBindingFromCtx("task.complete", ctx);

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        if (effectId !== null && requestDigest !== null) {
          const replayed = checkIdempotencyReceipt<TaskCompleteResult>(db, effectId, requestDigest, binding);
          if (replayed) return replayed;
        }
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertNotCompletedDeliveryGoal(db, row.goal_id);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status !== "claimed" && row.status !== "pending") throw new LoopdError("CONFLICT", `Cannot mark task ${id} completed from status ${row.status}`, { id, status: row.status });
        if (row.status === "pending") {
          assertGoalRunnable(db, row.goal_id);
          if (ctx.authMode === "enforce") {
            const rk = leaseResourceKey ?? `task:${id}`;
            const lease = getLeaseRow(db, rk);
            if (fencingToken === undefined || !lease || lease.owner === null || lease.expires_at_ms <= now || lease.fencing_token !== fencingToken) leaseNotCurrent({ task_id: id, resource_key: rk });
            assertPersistedOwnership(ctx, lease.owner, rk);
          }
        } else assertClaimedOwner(row, owner, ctx);
        verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey, ctx);

        const runningTurns = db.prepare("SELECT id FROM turns WHERE task_id = ? AND status IN ('running', 'active') ORDER BY id ASC").all(id) as unknown as Array<{ id: string }>;
        if (runningTurns.length > 0) throw new LoopdError("CONFLICT", "RUNNING_TURN", { reason: "RUNNING_TURN", task_id: id, turn_ids: runningTurns.map((t) => t.id) });

        const incomplete = getIncompleteDeps(db, id);
        if (incomplete.length > 0) throw new LoopdError("CONFLICT", "DEPENDENCIES_UNSATISFIED", { reason: "DEPENDENCIES_UNSATISFIED", task_id: id, dependency_ids: incomplete, incomplete_depends_on: incomplete });

        const typedTaskGates = (db.prepare("SELECT id, required, spec_json FROM verifier_gates WHERE goal_id = ? AND task_id = ? ORDER BY id ASC").all(row.goal_id, id) as unknown as Array<{ id: string; required: number; spec_json: string }>)
          .map((g) => ({ id: g.id, required: g.required === 1, pol: parseDeliveryPolicy(parseJsonObject(g.spec_json).delivery) }))
          .filter((g) => g.pol !== null && g.pol.scope === "task");
        const firstReq = typedTaskGates.find((g) => g.required);
        if (candidate === null && firstReq) throw new LoopdError("GATE_FAILED", "CANDIDATE_REQUIRED", { reason: "CANDIDATE_REQUIRED", task_id: id, gate_id: firstReq.id });
        if (candidate !== null) {
          assertManifestMatchesPin(getGoalDeliveryState(db, row.goal_id).pin, candidate.repo_id, candidate.base_sha, { task_id: id });
          for (const g of typedTaskGates) {
            if (g.pol!.repo_id !== candidate.repo_id) throw new LoopdError("GATE_FAILED", "REPO_MISMATCH", { reason: "REPO_MISMATCH", task_id: id, gate_id: g.id });
            if (g.pol!.expected_base_sha !== candidate.base_sha) throw new LoopdError("GATE_FAILED", "BASE_MISMATCH", { reason: "BASE_MISMATCH", task_id: id, gate_id: g.id });
            if (g.required && g.pol!.verifier_version && g.pol!.verifier_version !== candidate.verifier_version) throw new LoopdError("GATE_FAILED", "VERIFIER_MISMATCH", { reason: "VERIFIER_MISMATCH", task_id: id, gate_id: g.id });
          }
        }

        const nextVersion = row.version + 1;
        const nextLastOwner = row.status === "claimed" ? (row.last_owner ?? row.owner ?? owner) : (owner ?? row.last_owner ?? null);
        const nextLastOwnerVerified = row.status === "claimed" ? (row.last_owner_verified ?? 0) : (ctx.authMode === "enforce" && owner !== null ? 1 : (row.last_owner_verified ?? 0));
        assertOneChange(
          db.prepare("UPDATE tasks SET status = 'completed', owner = NULL, lease_fencing_token = NULL, last_owner = ?, last_owner_verified = ?, candidate_json = ?, wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
            .run(nextLastOwner, nextLastOwnerVerified, candidate !== null ? canonicalJson(candidate) : null, nextVersion, now, id, row.version).changes,
          id,
        );
        if (row.status === "claimed") deactivateMatchingTaskLease(db, leaseResourceKey ?? `task:${id}`, row.owner, row.lease_fencing_token, now);

        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.completed", created_at_ms: now,
          payload: { task_id: id, owner: owner ?? row.owner, version: nextVersion, result, ...(candidate !== null ? { candidate } : {}) },
        });
        const response: TaskCompleteResult = { task: reloadTask(db, id), ...(candidate !== null ? { candidate } : {}) };
        if (effectId !== null && requestDigest !== null) {
          response.effect_id = effectId; response.request_digest = requestDigest; response.replayed = false;
          storeIdempotencyReceipt(db, effectId, requestDigest, response, now, binding);
        }
        return response;
      });
    },

    "task.fail": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<TaskFailResult> => {
      const { id, suppliedOwner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const owner = resolveBoundPrincipal(ctx, suppliedOwner, "owner", false);
      const effectId = optionalString(params.effect_id, "effect_id");
      let failureInfo: unknown = null;
      if (params.error !== undefined && params.error !== null) {
        if (typeof params.error === "string" || (typeof params.error === "object" && !Array.isArray(params.error))) failureInfo = params.error;
        else throw new LoopdError("INVALID_ARGUMENT", "error must be a string or plain object", { field: "error" });
      } else if (params.reason !== undefined && params.reason !== null) failureInfo = requireNonEmptyString(params.reason, "reason");
      const failureClass = optionalEnum(params.failure_class, "failure_class", FAILURE_CLASSES) ?? null;
      const autoRequeue = optionalBoolean(params.auto_requeue, "auto_requeue", false);
      const delayMs = optionalNonNegativeInt(params.delay_ms, "delay_ms"), explicitNotBefore = optionalNonNegativeInt(params.not_before_ms, "not_before_ms");
      const requestDigest = effectId !== null
        ? sha256Hex(canonicalJson({
            op: "task.fail", id, failure_class: failureClass, auto_requeue: autoRequeue, error: failureInfo,
            ...(suppliedOwner !== null ? { owner: suppliedOwner } : {}), ...(expectedVersion !== undefined ? { expected_version: expectedVersion } : {}),
            ...(fencingToken !== undefined ? { fencing_token: fencingToken } : {}), ...(leaseResourceKey !== null ? { lease_resource_key: leaseResourceKey } : {}),
            ...(delayMs !== undefined ? { delay_ms: delayMs } : {}), ...(explicitNotBefore !== undefined ? { not_before_ms: explicitNotBefore } : {}),
          }))
        : null;
      const binding = receiptBindingFromCtx("task.fail", ctx);

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        if (effectId !== null && requestDigest !== null) {
          const replayed = checkIdempotencyReceipt<TaskFailResult>(db, effectId, requestDigest, binding);
          if (replayed) return replayed;
        }
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status !== "claimed" && row.status !== "pending") throw new LoopdError("CONFLICT", `Cannot mark task ${id} failed from status ${row.status}`, { id, status: row.status });
        assertClaimedOwner(row, owner, ctx);
        verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey, ctx);

        const nextVersion = row.version + 1;
        const doAutoRequeue = autoRequeue && failureClass === "retryable" && row.attempt_count < row.max_attempts;
        if (row.status === "claimed") {
          closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
            turnStatus: "failed", failureClass: "task_fail", progressMade: false,
            reservationMode: "release", releaseReason: doAutoRequeue ? "task_fail_requeue" : "task_failed", recordProgress: false, eventKind: "turn.settled",
          });
        }
        if (doAutoRequeue) {
          const nextNotBefore = explicitNotBefore ?? (now + (delayMs ?? computeRetryBackoffMs(row.attempt_count)));
          assertOneChange(
            db.prepare("UPDATE tasks SET status = 'pending', last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, not_before_ms = ?, last_failure_class = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
              .run(nextNotBefore, failureClass, nextVersion, now, id, row.version).changes,
            id,
          );
          if (row.status === "claimed") deactivateMatchingTaskLease(db, leaseResourceKey ?? `task:${id}`, row.owner, row.lease_fencing_token, now);
          appendLedgerEvent(db, {
            goal_id: row.goal_id, turn_id: null, kind: "task.requeued", created_at_ms: now,
            payload: { task_id: id, from_status: row.status, owner: owner ?? row.owner, failure_class: failureClass, auto_requeue: true, not_before_ms: nextNotBefore, attempt_count: row.attempt_count, max_attempts: row.max_attempts, version: nextVersion, error: failureInfo },
          });
        } else {
          assertOneChange(
            db.prepare("UPDATE tasks SET status = 'failed', last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, last_failure_class = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
              .run(failureClass, nextVersion, now, id, row.version).changes,
            id,
          );
          if (row.status === "claimed") deactivateMatchingTaskLease(db, leaseResourceKey ?? `task:${id}`, row.owner, row.lease_fencing_token, now);
          appendLedgerEvent(db, {
            goal_id: row.goal_id, turn_id: null, kind: "task.failed", created_at_ms: now,
            payload: { task_id: id, owner: owner ?? row.owner, failure_class: failureClass, version: nextVersion, error: failureInfo },
          });
        }
        const response: TaskFailResult = { task: reloadTask(db, id) };
        if (effectId !== null && requestDigest !== null) {
          response.effect_id = effectId; response.request_digest = requestDigest; response.replayed = false;
          storeIdempotencyReceipt(db, effectId, requestDigest, response, now, binding);
        }
        return response;
      });
    },

    "task.supersede": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ superseded: TaskRecord; replacement: TaskRecord; rewired_dependents: string[] }> => {
      const { id, suppliedOwner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const rewireDependents = optionalBoolean(params.rewire_dependents, "rewire_dependents", true);
      const releaseLease = optionalBoolean(params.release_lease, "release_lease", false);
      const nested = params.new_task !== undefined && params.new_task !== null ? optionalObject(params.new_task, "new_task") : null;
      const requestedNewId = optionalString(nested?.id ?? params.new_task_id ?? params.superseded_by, "new_task_id");
      const requestedTitle = optionalString(nested?.title ?? params.title, "title");
      const requestedPayload = nested?.payload !== undefined || params.payload !== undefined ? optionalObject(nested?.payload ?? params.payload, "payload") : null;
      const requestedDeps = nested?.depends_on !== undefined || nested?.deps !== undefined || params.depends_on !== undefined || params.deps !== undefined
        ? optionalStringArray(nested?.depends_on ?? nested?.deps ?? params.depends_on ?? params.deps, "depends_on") : null;
      const maxAttempts = optionalPositiveInt(nested?.max_attempts ?? params.max_attempts, "max_attempts");
      const notBeforeMs = optionalNonNegativeInt(nested?.not_before_ms ?? params.not_before_ms, "not_before_ms");

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const oldRow = loadTaskOrThrow(db, id, expectedVersion);
        assertNotCompletedDeliveryGoal(db, oldRow.goal_id);
        assertFreshLedger(db, oldRow.goal_id, ifLedgerSeq);
        if (oldRow.status === "completed" || oldRow.status === "superseded") throw new LoopdError("CONFLICT", `Cannot supersede task ${id} in status ${oldRow.status}`, { id, status: oldRow.status });
        verifyLeasedMutation(db, oldRow, now, suppliedOwner, fencingToken, leaseResourceKey, ctx);
        const out = supersedeTaskInTx(db, {
          task_id: id, expected_version: expectedVersion, rewire_dependents: rewireDependents,
          new_task_id: requestedNewId, title: requestedTitle, payload: requestedPayload,
          depends_on: requestedDeps, max_attempts: maxAttempts, not_before_ms: notBeforeMs,
          require_new: nested !== null, release_lease: releaseLease,
        }, now);
        if ((releaseLease || oldRow.status === "claimed") && leaseResourceKey && leaseResourceKey !== `task:${id}`) {
          deactivateMatchingTaskLease(db, leaseResourceKey, oldRow.owner, oldRow.lease_fencing_token, now);
        }
        return out;
      });
    },

    "task.wait": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ task: TaskRecord }> => {
      const { id, suppliedOwner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const owner = resolveBoundPrincipal(ctx, suppliedOwner, "owner", false);
      const targetStatus = requireEnum(params.status ?? params.to_status, "status", WAIT_STATUSES);
      const waitSpec = parseWaitSpec(params.wait_spec, targetStatus === "waiting_external");
      const releaseLease = optionalBoolean(params.release_lease, "release_lease", true);

      const task = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status !== "pending" && row.status !== "claimed") throw new LoopdError("CONFLICT", `Cannot move task ${id} to ${targetStatus} from status ${row.status}`, { id, status: row.status, to_status: targetStatus });
        assertClaimedOwner(row, owner, ctx);
        verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey, ctx);
        if (row.status === "claimed") {
          closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
            turnStatus: "failed", failureClass: "task_wait", progressMade: false,
            reservationMode: "release", releaseReason: "task_wait", recordProgress: false, eventKind: "turn.settled",
          });
        }
        const shouldRelease = row.status === "claimed" ? true : releaseLease;
        const nextNotBefore = waitSpec?.resume_at_ms ?? row.not_before_ms;
        const nextAttempt = row.status === "claimed" ? Math.max(0, row.attempt_count - 1) : row.attempt_count;
        const nextVersion = row.version + 1;
        assertOneChange(
          db.prepare("UPDATE tasks SET status = ?, wait_spec_json = ?, not_before_ms = ?, last_owner = COALESCE(last_owner, owner), owner = ?, lease_fencing_token = ?, attempt_count = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
            .run(targetStatus, waitSpec !== null ? canonicalJson(waitSpec) : null, nextNotBefore, shouldRelease ? null : row.owner, shouldRelease ? null : row.lease_fencing_token, nextAttempt, nextVersion, now, id, row.version).changes,
          id,
        );
        if (shouldRelease && row.status === "claimed") deactivateMatchingTaskLease(db, leaseResourceKey ?? `task:${id}`, row.owner, row.lease_fencing_token, now);
        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.waiting", created_at_ms: now,
          payload: { task_id: id, from_status: row.status, status: targetStatus, wait_spec: waitSpec, not_before_ms: nextNotBefore, released_lease: shouldRelease, attempt_count: nextAttempt, owner: owner ?? row.owner, version: nextVersion },
        });
        return reloadTask(db, id);
      });
      return { task };
    },

    "task.requeue": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ task: TaskRecord }> => {
      const { id, suppliedOwner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const owner = resolveBoundPrincipal(ctx, suppliedOwner, "owner", false);
      const explicitNotBefore = optionalNonNegativeInt(params.not_before_ms, "not_before_ms"), delayMs = optionalNonNegativeInt(params.delay_ms, "delay_ms");
      const reason = optionalString(params.reason, "reason");
      const handover = optionalBoolean(params.handover, "handover", false), resetAttempts = optionalBoolean(params.reset_attempts, "reset_attempts", false), force = optionalBoolean(params.force, "force", false);

      const task = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status === "completed" || row.status === "superseded" || row.status === "pending") throw new LoopdError("CONFLICT", `Cannot requeue task ${id} from status ${row.status}`, { id, status: row.status });
        if (row.status === "claimed" && (!force || (ctx.authMode === "enforce" && !ctx.identity?.isAdmin))) {
          assertClaimedOwner(row, owner, ctx);
          verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey, ctx);
        }
        if (row.status === "failed" && !force && !resetAttempts && row.last_failure_class === "fatal") {
          throw new LoopdError("CONFLICT", `Cannot requeue fatal failed task ${id} without force or reset_attempts`, { id, last_failure_class: row.last_failure_class, attempt_count: row.attempt_count, max_attempts: row.max_attempts });
        }
        const nextAttempt = resetAttempts ? 0 : handover ? Math.max(0, row.attempt_count - 1) : row.attempt_count;
        if (nextAttempt >= row.max_attempts) {
          throw new LoopdError("CONFLICT", "ATTEMPTS_EXHAUSTED", { reason: "ATTEMPTS_EXHAUSTED", task_id: id, attempt_count: row.attempt_count, max_attempts: row.max_attempts });
        }
        if (row.status === "claimed") {
          closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
            turnStatus: "failed", failureClass: "task_requeue", progressMade: false,
            reservationMode: "release", releaseReason: handover ? "task_requeue_handover" : "task_requeue", recordProgress: false, eventKind: "turn.settled",
          });
        }
        const nextNotBefore = explicitNotBefore ?? (delayMs !== undefined ? now + delayMs : 0), nextVersion = row.version + 1;
        assertOneChange(
          db.prepare("UPDATE tasks SET status = 'pending', last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, attempt_count = ?, not_before_ms = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
            .run(nextAttempt, nextNotBefore, nextVersion, now, id, row.version).changes,
          id,
        );
        if (row.status === "claimed") deactivateMatchingTaskLease(db, leaseResourceKey ?? `task:${id}`, row.owner, row.lease_fencing_token, now);
        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.requeued", created_at_ms: now,
          payload: { task_id: id, from_status: row.status, owner: owner ?? row.owner, reason, handover, reset_attempts: resetAttempts, force, attempt_count: nextAttempt, not_before_ms: nextNotBefore, version: nextVersion },
        });
        return reloadTask(db, id);
      });
      return { task };
    },
  };
}
