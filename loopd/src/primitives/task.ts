import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  LoopdError, normalizeStringList, optionalBoolean, optionalEnum, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, optionalStringArray, optionalTrimmedString, requireEnum, requireNonEmptyString,
} from "./errors.ts";
import {
  RUNNABLE_GOAL_STATUS_SQL, assertFreshLedger, assertGoalRunnable, assertNoCycleInTx,
  closeActiveTaskTurnsInTx, parseStoredWaitSpec, parseWaitSpec, supersedeTaskInTx,
} from "./tx_helpers.ts";
import {
  FAILURE_CLASSES, appendLedgerEvent, canonicalJson, codePointCompare, parseJsonObject, prepareCached, requireGoalExists,
  type Clock, type FailureClass, type StorageBackend, type TaskRecord, type TaskStatus,
} from "./types.ts";

export { assertNoCycleInTx as assertNoCycle } from "./tx_helpers.ts";

export const TASK_STATUSES: readonly TaskStatus[] = [
  "pending", "claimed", "waiting_external", "waiting_human", "completed", "failed", "superseded",
];
const WAIT_STATUSES = ["waiting_external", "waiting_human"] as const;

interface TaskRow {
  id: string; goal_id: string; title: string; payload_json: string; status: TaskStatus;
  owner: string | null; lease_fencing_token: number | null; superseded_by: string | null;
  version: number; created_at_ms: number; updated_at_ms: number;
  wait_spec_json: string | null; attempt_count: number; max_attempts: number;
  not_before_ms: number; last_failure_class: FailureClass | null;
  role: string; tags_json: string;
}
interface LeaseRow { resource_key: string; owner: string | null; fencing_token: number; expires_at_ms: number; }

function computeRetryBackoffMs(attemptCount: number, baseMs = 5_000): number {
  if (baseMs <= 0) return 0;
  return Math.min(300_000, baseMs * (2 ** Math.min(30, Math.max(0, attemptCount - 1))));
}

function getTaskDeps(db: DatabaseSync, taskId: string): string[] {
  const rows = prepareCached(db, "SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(taskId) as unknown as Array<{ depends_on_id: string }>;
  return rows.map((r) => r.depends_on_id).sort(codePointCompare);
}

function parseTagsJson(raw: string | null | undefined): string[] {
  if (!raw) return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.filter((v): v is string => typeof v === "string") : [];
  } catch {
    return [];
  }
}

function rowToTask(db: DatabaseSync, row: TaskRow): TaskRecord {
  return {
    id: row.id, goal_id: row.goal_id, title: row.title, payload: parseJsonObject(row.payload_json),
    status: row.status, owner: row.owner, lease_fencing_token: row.lease_fencing_token,
    superseded_by: row.superseded_by, depends_on: getTaskDeps(db, row.id),
    version: row.version, created_at_ms: row.created_at_ms, updated_at_ms: row.updated_at_ms,
    wait_spec: parseStoredWaitSpec(row.wait_spec_json), attempt_count: row.attempt_count ?? 0,
    max_attempts: row.max_attempts ?? 3, not_before_ms: row.not_before_ms ?? 0,
    last_failure_class: row.last_failure_class ?? null,
    role: row.role ?? "", tags: parseTagsJson(row.tags_json),
  };
}

function loadTaskOrThrow(db: DatabaseSync, id: string, expectedVersion?: number): TaskRow {
  const row = prepareCached(db, "SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Task not found: ${id}`, { id });
  if (expectedVersion !== undefined && row.version !== expectedVersion) {
    throw new LoopdError("CONFLICT", `Task version mismatch for ${id}: expected ${expectedVersion}, actual ${row.version}`, {
      id, expected_version: expectedVersion, actual_version: row.version,
    });
  }
  return row;
}

function getIncompleteDeps(db: DatabaseSync, taskId: string): string[] {
  const rows = prepareCached(
    db,
    "SELECT d.depends_on_id AS id FROM task_deps d JOIN tasks t ON t.id = d.depends_on_id WHERE d.task_id = ? AND t.status != 'completed' ORDER BY d.depends_on_id ASC",
  ).all(taskId) as unknown as Array<{ id: string }>;
  return rows.map((r) => r.id);
}

function getLeaseRow(db: DatabaseSync, resourceKey: string): LeaseRow | undefined {
  return prepareCached(db, "SELECT resource_key, owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = ?")
    .get(resourceKey) as LeaseRow | undefined;
}

function deactivateTaskLease(db: DatabaseSync, resourceKey: string, now: number): void {
  prepareCached(db, "UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner IS NOT NULL")
    .run(now, resourceKey);
}

function verifyLeasedMutation(
  db: DatabaseSync, task: TaskRow, now: number, owner: string | null,
  fencingToken: number | undefined, leaseResourceKey: string | null,
): void {
  const resourceKey = leaseResourceKey ?? `task:${task.id}`;
  const lease = getLeaseRow(db, resourceKey);

  if (task.lease_fencing_token !== null) {
    if (fencingToken === undefined || fencingToken !== task.lease_fencing_token) {
      throw new LoopdError("LEASE_EXPIRED", `Stale or missing fencing_token for leased task ${task.id}`, {
        task_id: task.id, fencing_token: fencingToken ?? null, expected_fencing_token: task.lease_fencing_token,
      });
    }
    if (lease) {
      if (lease.owner === null || lease.expires_at_ms <= now || lease.fencing_token !== fencingToken) {
        throw new LoopdError("LEASE_EXPIRED", `Lease ${resourceKey} for task ${task.id} is expired or superseded`, {
          task_id: task.id, resource_key: resourceKey, current_fencing_token: lease.fencing_token,
        });
      }
      if (owner !== null && lease.owner !== owner) {
        throw new LoopdError("CONFLICT", `Lease ${resourceKey} is held by ${lease.owner}, not ${owner}`, {
          task_id: task.id, owner, current_owner: lease.owner,
        });
      }
    }
    return;
  }

  if (lease && lease.owner !== null && lease.expires_at_ms > now) {
    if (fencingToken !== undefined && fencingToken !== lease.fencing_token) {
      throw new LoopdError("LEASE_EXPIRED", `Stale fencing_token ${fencingToken} for lease ${resourceKey}`, {
        task_id: task.id, resource_key: resourceKey, fencing_token: fencingToken, current_fencing_token: lease.fencing_token,
      });
    }
    if (owner !== null && lease.owner !== owner) {
      throw new LoopdError("CONFLICT", `Active lease ${resourceKey} is held by ${lease.owner}, not ${owner}`, {
        task_id: task.id, owner, current_owner: lease.owner,
      });
    }
  } else if (fencingToken !== undefined && lease) {
    throw new LoopdError("LEASE_EXPIRED", `Lease ${resourceKey} has expired or been released`, { task_id: task.id, resource_key: resourceKey });
  }
}

function parseMutationGuard(params: Record<string, unknown>) {
  return {
    id: requireNonEmptyString(params.id ?? params.task_id, "id"),
    owner: optionalString(params.owner ?? params.agent_id, "owner"),
    expectedVersion: optionalPositiveInt(params.expected_version, "expected_version"),
    fencingToken: optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token"),
    leaseResourceKey: optionalString(params.lease_resource_key, "lease_resource_key"),
    ifLedgerSeq: optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq"),
  };
}

function assertClaimedOwner(row: TaskRow, owner: string | null): void {
  if (row.status === "claimed" && owner !== null && row.owner !== null && row.owner !== owner) {
    throw new LoopdError("CONFLICT", `Task ${row.id} is claimed by ${row.owner}, not ${owner}`, {
      id: row.id, owner, current_owner: row.owner,
    });
  }
}

function reloadTask(db: DatabaseSync, id: string): TaskRecord {
  return rowToTask(db, prepareCached(db, "SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow);
}

const INSERT_TASK_SQL = `INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms, wait_spec_json, attempt_count, max_attempts, not_before_ms, last_failure_class, role, tags_json) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?, NULL, 0, ?, ?, NULL, ?, ?)`;

export function createTaskHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "task.add": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const title = requireNonEmptyString(params.title, "title");
      const id = optionalString(params.id, "id") ?? `task_${randomUUID()}`;
      const payloadObj = optionalObject(params.payload, "payload");
      const payloadJson = canonicalJson(payloadObj);
      const deps = optionalStringArray(params.depends_on ?? params.deps, "depends_on");
      const blocks = optionalStringArray(params.blocks, "blocks");
      const maxAttempts = optionalPositiveInt(params.max_attempts, "max_attempts") ?? 3;
      const notBeforeMs = optionalNonNegativeInt(params.not_before_ms, "not_before_ms") ?? 0;
      const role = optionalTrimmedString(params.role, "role");
      const tags = normalizeStringList(params.tags, "tags");
      const tagsJson = canonicalJson(tags);
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const sortedDeps = deps.length > 0 ? [...deps].sort(codePointCompare) : [];

      const task = await storage.enqueueWrite((db) => {
        requireGoalExists(db, goalId);
        assertFreshLedger(db, goalId, ifLedgerSeq);
        if (prepareCached(db, "SELECT id FROM tasks WHERE id = ?").get(id)) {
          throw new LoopdError("CONFLICT", `Task already exists: ${id}`, { id });
        }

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
            if (ref.goal_id !== goalId) throw new LoopdError("INVALID_ARGUMENT", `Dependency task ${depId} belongs to goal ${ref.goal_id}, not ${goalId}`, { task_id: depId });
            if (ref.status === "superseded") {
              throw new LoopdError("CONFLICT", `Cannot depend on superseded task ${depId}`, {
                task_id: depId, status: ref.status, superseded_by: ref.superseded_by,
              });
            }
          }
          for (const blkId of blocks) {
            const ref = checkStmt.get(blkId) as { id: string; goal_id: string; status: TaskStatus; superseded_by: string | null } | undefined;
            if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${blkId}`, { task_id: blkId });
            if (ref.goal_id !== goalId) throw new LoopdError("INVALID_ARGUMENT", `Dependency task ${blkId} belongs to goal ${ref.goal_id}, not ${goalId}`, { task_id: blkId });
            if (ref.status !== "pending") {
              throw new LoopdError("CONFLICT", `Cannot add blocking dependency to task ${blkId} in status ${ref.status}; only pending tasks can be blocked`, {
                task_id: blkId, status: ref.status,
              });
            }
          }
          assertNoCycleInTx(db, proposedEdges);
        }

        const now = clock();
        prepareCached(db, INSERT_TASK_SQL).run(id, goalId, title, payloadJson, now, now, maxAttempts, notBeforeMs, role, tagsJson);
        if (proposedEdges.length > 0) {
          const insertDep = prepareCached(db, "INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
          for (const [from, to] of proposedEdges) insertDep.run(from, to);
        }
        if (blocks.length > 0) {
          const bumpVersion = prepareCached(db, "UPDATE tasks SET version = version + 1, updated_at_ms = ? WHERE id = ?");
          for (const blkId of blocks) bumpVersion.run(now, blkId);
        }
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "task.added",
          payload: { task_id: id, title, depends_on: sortedDeps, max_attempts: maxAttempts, not_before_ms: notBeforeMs, role, tags },
          created_at_ms: now,
        });
        return {
          id, goal_id: goalId, title, payload: payloadObj, status: "pending" as const,
          owner: null, lease_fencing_token: null, superseded_by: null, depends_on: sortedDeps,
          version: 1, created_at_ms: now, updated_at_ms: now, wait_spec: null,
          attempt_count: 0, max_attempts: maxAttempts, not_before_ms: notBeforeMs, last_failure_class: null,
          role, tags,
        };
      });
      return { task };
    },

    "task.get": (params: Record<string, unknown>): { task: TaskRecord } => {
      const id = requireNonEmptyString(params.id ?? params.task_id, "id");
      return { task: storage.read((db) => rowToTask(db, loadTaskOrThrow(db, id))) };
    },

    "task.list": (params: Record<string, unknown>): { tasks: TaskRecord[] } => {
      const goalId = optionalString(params.goal_id, "goal_id");
      const status = optionalEnum(params.status, "status", TASK_STATUSES) ?? null;
      const owner = optionalString(params.owner, "owner");
      const role = optionalTrimmedString(params.role, "role");
      const tag = optionalTrimmedString(params.tag, "tag");
      const readyOnly = optionalBoolean(params.ready_only, "ready_only", false);
      const limit = optionalPositiveInt(params.limit, "limit") ?? 200;
      const offset = optionalNonNegativeInt(params.offset, "offset") ?? 0;

      const tasks = storage.read((db) => {
        const where: string[] = [];
        const args: Array<string | number> = [];
        if (goalId !== null) { where.push("goal_id = ?"); args.push(goalId); }
        if (status !== null) { where.push("status = ?"); args.push(status); }
        if (owner !== null) { where.push("owner = ?"); args.push(owner); }
        if (role.length > 0) { where.push("role = ?"); args.push(role); }
        if (tag.length > 0) {
          where.push("EXISTS (SELECT 1 FROM json_each(tasks.tags_json) WHERE json_each.value = ?)");
          args.push(tag);
        }
        if (readyOnly) {
          where.push("status = 'pending'");
          where.push(`EXISTS (SELECT 1 FROM goals g WHERE g.id = tasks.goal_id AND g.status IN ${RUNNABLE_GOAL_STATUS_SQL})`);
          where.push("not_before_ms <= ?");
          args.push(clock());
          where.push("attempt_count < max_attempts");
          where.push("NOT EXISTS (SELECT 1 FROM task_deps d JOIN tasks u ON u.id = d.depends_on_id WHERE d.task_id = tasks.id AND u.status != 'completed')");
        }
        const whereSql = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";
        const rows = db
          .prepare(`SELECT * FROM tasks ${whereSql} ORDER BY created_at_ms ASC, id ASC LIMIT ? OFFSET ?`)
          .all(...args, limit, offset) as unknown as TaskRow[];
        return rows.map((r) => rowToTask(db, r));
      });
      return { tasks };
    },

    "task.claim": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const id = requireNonEmptyString(params.id ?? params.task_id, "id");
      const owner = requireNonEmptyString(params.owner ?? params.agent_id, "owner");
      const callerRole = optionalTrimmedString(params.role, "role");
      const expectedVersion = optionalPositiveInt(params.expected_version, "expected_version");
      const fencingToken = optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token");
      const leaseResourceKey = optionalString(params.lease_resource_key, "lease_resource_key");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");

      const task = await storage.enqueueWrite((db) => {
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertGoalRunnable(db, row.goal_id);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        const taskRole = row.role ?? "";
        if (taskRole !== "" && callerRole !== "" && callerRole !== taskRole) {
          throw new LoopdError(
            "CONFLICT",
            `Role mismatch for task ${id}: requires role '${taskRole}', caller passed '${callerRole}'`,
            { id, required_role: taskRole, caller_role: callerRole },
          );
        }
        const incompleteDeps = getIncompleteDeps(db, id);
        if (incompleteDeps.length > 0) {
          throw new LoopdError("CONFLICT", `Cannot claim task ${id}: upstream dependencies not completed`, { id, incomplete_depends_on: incompleteDeps });
        }

        const resourceKey = leaseResourceKey ?? `task:${id}`;
        const lease = getLeaseRow(db, resourceKey);
        let effectiveToken: number | null = null;
        let hasActiveTakeoverLease = false;

        if (lease && lease.owner !== null && lease.expires_at_ms > now) {
          if (lease.owner !== owner) {
            throw new LoopdError("CONFLICT", `Task ${id} lease ${resourceKey} is held by ${lease.owner}`, { id, resource_key: resourceKey, current_owner: lease.owner });
          }
          if (fencingToken !== undefined && fencingToken !== lease.fencing_token) {
            throw new LoopdError("LEASE_EXPIRED", `Stale fencing_token ${fencingToken} for lease ${resourceKey}`, { id, fencing_token: fencingToken, current_fencing_token: lease.fencing_token });
          }
          effectiveToken = lease.fencing_token;
          hasActiveTakeoverLease = row.lease_fencing_token !== null && effectiveToken > row.lease_fencing_token;
        } else if (fencingToken !== undefined) {
          if (lease) throw new LoopdError("LEASE_EXPIRED", `Lease ${resourceKey} has expired or been released`, { id, resource_key: resourceKey });
          if (row.lease_fencing_token !== null && fencingToken <= row.lease_fencing_token) {
            throw new LoopdError("LEASE_EXPIRED", `fencing_token ${fencingToken} is not newer than ${row.lease_fencing_token}`, { id, fencing_token: fencingToken });
          }
          effectiveToken = fencingToken;
        }

        if (row.status !== "pending" && !(row.status === "claimed" && hasActiveTakeoverLease)) {
          throw new LoopdError("CONFLICT", `Cannot claim task ${id} in status ${row.status}`, {
            id, status: row.status, current_owner: row.owner,
            attempt_count: row.attempt_count, max_attempts: row.max_attempts,
          });
        }
        if (row.not_before_ms > now) {
          throw new LoopdError("CONFLICT", `Task ${id} is not runnable until ${row.not_before_ms}`, {
            id, not_before_ms: row.not_before_ms, now_ms: now,
          });
        }
        if (row.attempt_count >= row.max_attempts) {
          throw new LoopdError("CONFLICT", `Task ${id} exhausted max_attempts (${row.attempt_count}/${row.max_attempts})`, {
            id, attempt_count: row.attempt_count, max_attempts: row.max_attempts,
          });
        }

        const nextVersion = row.version + 1;
        const nextAttempt = row.attempt_count + 1;
        const res = db
          .prepare("UPDATE tasks SET status = 'claimed', owner = ?, lease_fencing_token = ?, attempt_count = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
          .run(owner, effectiveToken, nextAttempt, nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });

        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.claimed",
          payload: { task_id: id, owner, lease_fencing_token: effectiveToken, attempt_count: nextAttempt, version: nextVersion },
          created_at_ms: now,
        });
        return reloadTask(db, id);
      });
      return { task };
    },

    "task.complete": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const { id, owner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const result = params.result !== undefined && params.result !== null ? optionalObject(params.result, "result") : null;
      const task = await storage.enqueueWrite((db) => {
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status !== "claimed" && row.status !== "pending") {
          throw new LoopdError("CONFLICT", `Cannot mark task ${id} completed from status ${row.status}`, { id, status: row.status });
        }
        const incomplete = getIncompleteDeps(db, id);
        if (incomplete.length > 0) {
          throw new LoopdError("CONFLICT", `Cannot complete task ${id}: upstream dependencies not completed`, { id, incomplete_depends_on: incomplete });
        }
        assertClaimedOwner(row, owner);
        verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey);

        if (row.status === "claimed") {
          closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
            turnStatus: "completed",
            failureClass: null,
            progressMade: true,
            releaseReservations: false,
            releaseReason: "task_completed",
            recordProgress: false,
            eventKind: "turn.settled",
          });
        }

        const nextVersion = row.version + 1;
        const res = db
          .prepare("UPDATE tasks SET status = 'completed', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
          .run(nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });

        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.completed",
          payload: { task_id: id, owner: owner ?? row.owner, version: nextVersion, result },
          created_at_ms: now,
        });
        return reloadTask(db, id);
      });
      return { task };
    },

    "task.fail": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const { id, owner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      let failureInfo: unknown = null;
      if (params.error !== undefined && params.error !== null) {
        if (typeof params.error === "string" || (typeof params.error === "object" && !Array.isArray(params.error))) {
          failureInfo = params.error;
        } else {
          throw new LoopdError("INVALID_ARGUMENT", "error must be a string or plain object", { field: "error" });
        }
      } else if (params.reason !== undefined && params.reason !== null) {
        failureInfo = requireNonEmptyString(params.reason, "reason");
      }
      const failureClass = optionalEnum(params.failure_class, "failure_class", FAILURE_CLASSES) ?? null;
      const autoRequeue = optionalBoolean(params.auto_requeue, "auto_requeue", false);
      const delayMs = optionalNonNegativeInt(params.delay_ms, "delay_ms");
      const explicitNotBefore = optionalNonNegativeInt(params.not_before_ms, "not_before_ms");

      const task = await storage.enqueueWrite((db) => {
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status !== "claimed" && row.status !== "pending") {
          throw new LoopdError("CONFLICT", `Cannot mark task ${id} failed from status ${row.status}`, { id, status: row.status });
        }
        assertClaimedOwner(row, owner);
        verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey);

        const nextVersion = row.version + 1;
        if (autoRequeue && failureClass === "retryable" && row.attempt_count < row.max_attempts) {
          if (row.status === "claimed") {
            closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
              turnStatus: "failed",
              failureClass,
              progressMade: false,
              releaseReservations: true,
              releaseReason: "task_fail_requeue",
              recordProgress: false,
              eventKind: "turn.settled",
            });
          }
          const nextNotBefore = explicitNotBefore ?? (now + (delayMs ?? computeRetryBackoffMs(row.attempt_count)));
          const res = db
            .prepare(
              `UPDATE tasks
               SET status = 'pending', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL,
                   not_before_ms = ?, last_failure_class = ?, version = ?, updated_at_ms = ?
               WHERE id = ? AND version = ?`,
            )
            .run(nextNotBefore, failureClass, nextVersion, now, id, row.version);
          if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });
          deactivateTaskLease(db, leaseResourceKey ?? `task:${id}`, now);
          appendLedgerEvent(db, {
            goal_id: row.goal_id, turn_id: null, kind: "task.requeued",
            payload: {
              task_id: id, from_status: row.status, owner: owner ?? row.owner, failure_class: failureClass,
              auto_requeue: true, not_before_ms: nextNotBefore, attempt_count: row.attempt_count,
              max_attempts: row.max_attempts, version: nextVersion, error: failureInfo,
            },
            created_at_ms: now,
          });
          return reloadTask(db, id);
        }

        if (row.status === "claimed") {
          closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
            turnStatus: failureClass === "outcome_unknown" ? "outcome_unknown" : "failed",
            failureClass,
            progressMade: false,
            releaseReservations: true,
            releaseReason: "task_failed",
            recordProgress: false,
            eventKind: "turn.settled",
          });
        }

        const res = db
          .prepare("UPDATE tasks SET status = 'failed', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, last_failure_class = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
          .run(failureClass, nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });
        deactivateTaskLease(db, leaseResourceKey ?? `task:${id}`, now);

        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.failed",
          payload: { task_id: id, owner: owner ?? row.owner, failure_class: failureClass, version: nextVersion, error: failureInfo },
          created_at_ms: now,
        });
        return reloadTask(db, id);
      });
      return { task };
    },

    "task.supersede": async (params: Record<string, unknown>): Promise<{ superseded: TaskRecord; replacement: TaskRecord; rewired_dependents: string[] }> => {
      const { id, owner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const rewireDependents = optionalBoolean(params.rewire_dependents, "rewire_dependents", true);
      const releaseLease = optionalBoolean(params.release_lease, "release_lease", false);
      const nested = params.new_task !== undefined && params.new_task !== null ? optionalObject(params.new_task, "new_task") : null;
      const requestedNewId = optionalString(nested?.id ?? params.new_task_id ?? params.superseded_by, "new_task_id");
      const requestedTitle = optionalString(nested?.title ?? params.title, "title");
      const requestedPayload =
        nested?.payload !== undefined || params.payload !== undefined ? optionalObject(nested?.payload ?? params.payload, "payload") : null;
      const requestedDeps =
        nested?.depends_on !== undefined || nested?.deps !== undefined || params.depends_on !== undefined || params.deps !== undefined
          ? optionalStringArray(nested?.depends_on ?? nested?.deps ?? params.depends_on ?? params.deps, "depends_on")
          : null;
      const maxAttempts = optionalPositiveInt(nested?.max_attempts ?? params.max_attempts, "max_attempts");
      const notBeforeMs = optionalNonNegativeInt(nested?.not_before_ms ?? params.not_before_ms, "not_before_ms");

      return storage.enqueueWrite((db) => {
        const now = clock();
        const oldRow = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, oldRow.goal_id, ifLedgerSeq);
        if (oldRow.status === "completed" || oldRow.status === "superseded") {
          throw new LoopdError("CONFLICT", `Cannot supersede task ${id} in status ${oldRow.status}`, { id, status: oldRow.status });
        }
        verifyLeasedMutation(db, oldRow, now, owner, fencingToken, leaseResourceKey);
        const out = supersedeTaskInTx(db, {
          task_id: id, expected_version: expectedVersion, rewire_dependents: rewireDependents,
          new_task_id: requestedNewId, title: requestedTitle, payload: requestedPayload,
          depends_on: requestedDeps, max_attempts: maxAttempts, not_before_ms: notBeforeMs,
          require_new: nested !== null, release_lease: releaseLease,
        }, now);
        if (releaseLease && leaseResourceKey && leaseResourceKey !== `task:${id}`) {
          deactivateTaskLease(db, leaseResourceKey, now);
        }
        return out;
      });
    },

    "task.wait": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const { id, owner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const targetStatus = requireEnum(params.status ?? params.to_status, "status", WAIT_STATUSES);
      const waitSpec = parseWaitSpec(params.wait_spec, targetStatus === "waiting_external");
      const releaseLease = optionalBoolean(params.release_lease, "release_lease", true);

      const task = await storage.enqueueWrite((db) => {
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status !== "pending" && row.status !== "claimed") {
          throw new LoopdError("CONFLICT", `Cannot move task ${id} to ${targetStatus} from status ${row.status}`, {
            id, status: row.status, to_status: targetStatus,
          });
        }
        assertClaimedOwner(row, owner);
        verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey);

        if (row.status === "claimed") {
          closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
            turnStatus: "handover",
            failureClass: null,
            progressMade: false,
            releaseReservations: true,
            releaseReason: "task_wait",
            recordProgress: false,
            eventKind: "turn.settled",
          });
        }

        const waitSpecJson = waitSpec !== null ? canonicalJson(waitSpec) : null;
        const nextNotBefore = waitSpec?.resume_at_ms ?? row.not_before_ms;
        const nextOwner = releaseLease ? null : row.owner;
        const nextToken = releaseLease ? null : row.lease_fencing_token;
        const nextAttempt = row.status === "claimed" ? Math.max(0, row.attempt_count - 1) : row.attempt_count;
        const nextVersion = row.version + 1;
        const res = db
          .prepare(
            `UPDATE tasks
             SET status = ?, wait_spec_json = ?, not_before_ms = ?, owner = ?, lease_fencing_token = ?, attempt_count = ?, version = ?, updated_at_ms = ?
             WHERE id = ? AND version = ?`,
          )
          .run(targetStatus, waitSpecJson, nextNotBefore, nextOwner, nextToken, nextAttempt, nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });

        if (releaseLease) deactivateTaskLease(db, leaseResourceKey ?? `task:${id}`, now);
        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.waiting",
          payload: {
            task_id: id, from_status: row.status, status: targetStatus, wait_spec: waitSpec,
            not_before_ms: nextNotBefore, released_lease: releaseLease, attempt_count: nextAttempt,
            owner: owner ?? row.owner, version: nextVersion,
          },
          created_at_ms: now,
        });
        return reloadTask(db, id);
      });
      return { task };
    },

    "task.requeue": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const { id, owner, expectedVersion, fencingToken, leaseResourceKey, ifLedgerSeq } = parseMutationGuard(params);
      const explicitNotBefore = optionalNonNegativeInt(params.not_before_ms, "not_before_ms");
      const delayMs = optionalNonNegativeInt(params.delay_ms, "delay_ms");
      const reason = optionalString(params.reason, "reason");
      const handover = optionalBoolean(params.handover, "handover", false);
      const resetAttempts = optionalBoolean(params.reset_attempts, "reset_attempts", false);
      const force = optionalBoolean(params.force, "force", false);

      const task = await storage.enqueueWrite((db) => {
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
        assertFreshLedger(db, row.goal_id, ifLedgerSeq);
        if (row.status === "completed" || row.status === "superseded" || row.status === "pending") {
          throw new LoopdError("CONFLICT", `Cannot requeue task ${id} from status ${row.status}`, { id, status: row.status });
        }
        if (row.status === "claimed" && !force) {
          assertClaimedOwner(row, owner);
          verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey);
        }
        if (row.status === "failed" && !force && !resetAttempts) {
          if (row.last_failure_class === "fatal" || row.attempt_count >= row.max_attempts) {
            throw new LoopdError("CONFLICT", `Cannot requeue failed task ${id} without force or reset_attempts`, {
              id, last_failure_class: row.last_failure_class, attempt_count: row.attempt_count, max_attempts: row.max_attempts,
            });
          }
        }

        const nextAttempt = resetAttempts
          ? 0
          : handover
            ? Math.max(0, row.attempt_count - 1)
            : force && row.attempt_count >= row.max_attempts
              ? Math.max(0, row.max_attempts - 1)
              : row.attempt_count;
        if (nextAttempt >= row.max_attempts) {
          throw new LoopdError(
            "CONFLICT",
            `Cannot requeue task ${id} to pending: attempt_count (${nextAttempt}) reached max_attempts (${row.max_attempts}); pass handover=true, reset_attempts=true, or force=true`,
            {
              id, status: row.status, attempt_count: row.attempt_count,
              next_attempt_count: nextAttempt, max_attempts: row.max_attempts,
            },
          );
        }
        if (row.status === "claimed") {
          closeActiveTaskTurnsInTx(db, id, row.goal_id, now, {
            turnStatus: handover ? "handover" : "outcome_unknown",
            failureClass: handover ? null : "outcome_unknown",
            progressMade: false,
            releaseReservations: true,
            releaseReason: handover ? "task_requeue_handover" : "task_requeue",
            recordProgress: false,
            eventKind: "turn.settled",
          });
        }
        const nextNotBefore = explicitNotBefore ?? (delayMs !== undefined ? now + delayMs : 0);
        const nextVersion = row.version + 1;
        const res = db
          .prepare(
            `UPDATE tasks
             SET status = 'pending', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL,
                 attempt_count = ?, not_before_ms = ?, version = ?, updated_at_ms = ?
             WHERE id = ? AND version = ?`,
          )
          .run(nextAttempt, nextNotBefore, nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });

        deactivateTaskLease(db, leaseResourceKey ?? `task:${id}`, now);
        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.requeued",
          payload: {
            task_id: id, from_status: row.status, owner: owner ?? row.owner, reason,
            handover, reset_attempts: resetAttempts, force,
            attempt_count: nextAttempt, not_before_ms: nextNotBefore, version: nextVersion,
          },
          created_at_ms: now,
        });
        return reloadTask(db, id);
      });
      return { task };
    },
  };
}
