import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  LoopdError, optionalBoolean, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, optionalStringArray, requireNonEmptyString,
} from "./errors.ts";
import {
  appendLedgerEvent, canonicalJson, codePointCompare, parseJsonObject, requireGoalExists,
  type Clock, type StorageBackend, type TaskRecord, type TaskStatus,
} from "./types.ts";

export const TASK_STATUSES: readonly TaskStatus[] = ["pending", "claimed", "completed", "failed", "superseded"];

interface TaskRow {
  id: string; goal_id: string; title: string; payload_json: string; status: TaskStatus;
  owner: string | null; lease_fencing_token: number | null; superseded_by: string | null;
  version: number; created_at_ms: number; updated_at_ms: number;
}
interface LeaseRow { resource_key: string; owner: string | null; fencing_token: number; expires_at_ms: number; }

function parseTaskStatus(value: unknown, field: string): TaskStatus {
  const str = requireNonEmptyString(value, field);
  if (!TASK_STATUSES.includes(str as TaskStatus)) {
    throw new LoopdError("INVALID_ARGUMENT", `${field} must be one of: ${TASK_STATUSES.join(", ")}`, { field, value: str });
  }
  return str as TaskStatus;
}

function getTaskDeps(db: DatabaseSync, taskId: string): string[] {
  const rows = db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?").all(taskId) as unknown as Array<{ depends_on_id: string }>;
  return rows.map((r) => r.depends_on_id).sort(codePointCompare);
}

function rowToTask(db: DatabaseSync, row: TaskRow): TaskRecord {
  return {
    id: row.id, goal_id: row.goal_id, title: row.title, payload: parseJsonObject(row.payload_json),
    status: row.status, owner: row.owner, lease_fencing_token: row.lease_fencing_token,
    superseded_by: row.superseded_by, depends_on: getTaskDeps(db, row.id),
    version: row.version, created_at_ms: row.created_at_ms, updated_at_ms: row.updated_at_ms,
  };
}

function loadTaskOrThrow(db: DatabaseSync, id: string, expectedVersion?: number): TaskRow {
  const row = db.prepare("SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow | undefined;
  if (!row) throw new LoopdError("NOT_FOUND", `Task not found: ${id}`, { id });
  if (expectedVersion !== undefined && row.version !== expectedVersion) {
    throw new LoopdError("CONFLICT", `Task version mismatch for ${id}: expected ${expectedVersion}, actual ${row.version}`, {
      id, expected_version: expectedVersion, actual_version: row.version,
    });
  }
  return row;
}

/** DFS cycle detector over `task_deps` + proposed edge additions (minus optional removals). */
export function assertNoCycle(
  db: DatabaseSync,
  proposedEdges: ReadonlyArray<readonly [string, string]>,
  removedEdgeKeys?: ReadonlySet<string>,
): void {
  if (proposedEdges.length === 0) return;

  const extraAdj = new Map<string, string[]>();
  for (const [from, to] of proposedEdges) {
    if (from === to) {
      throw new LoopdError("CYCLE_DETECTED", `Task ${from} cannot depend on itself`, { task_id: from, depends_on_id: to, cycle: [from, to] });
    }
    const list = extraAdj.get(from);
    if (list) list.push(to); else extraAdj.set(from, [to]);
  }

  const dbDepsStmt = db.prepare("SELECT depends_on_id FROM task_deps WHERE task_id = ?");
  for (const [startFrom, startTo] of proposedEdges) {
    const visited = new Set<string>();
    const stack: Array<{ node: string; path: string[] }> = [{ node: startTo, path: [startFrom, startTo] }];
    while (stack.length > 0) {
      const { node, path } = stack.pop()!;
      if (node === startFrom) {
        throw new LoopdError("CYCLE_DETECTED", `Dependency cycle detected: ${path.join(" -> ")}`, { cycle: path });
      }
      if (visited.has(node)) continue;
      visited.add(node);

      const dbRows = dbDepsStmt.all(node) as unknown as Array<{ depends_on_id: string }>;
      const neighbors: string[] = [];
      for (const r of dbRows) {
        if (!removedEdgeKeys?.has(`${node}\0${r.depends_on_id}`)) neighbors.push(r.depends_on_id);
      }
      const added = extraAdj.get(node);
      if (added) neighbors.push(...added);

      for (const next of neighbors) {
        if (next === startFrom) {
          throw new LoopdError("CYCLE_DETECTED", `Dependency cycle detected: ${[...path, startFrom].join(" -> ")}`, { cycle: [...path, startFrom] });
        }
        if (!visited.has(next)) stack.push({ node: next, path: [...path, next] });
      }
    }
  }
}

function getIncompleteDeps(db: DatabaseSync, taskId: string): string[] {
  const rows = db
    .prepare(
      "SELECT d.depends_on_id AS id FROM task_deps d JOIN tasks t ON t.id = d.depends_on_id WHERE d.task_id = ? AND t.status != 'completed' ORDER BY d.depends_on_id ASC",
    )
    .all(taskId) as unknown as Array<{ id: string }>;
  return rows.map((r) => r.id);
}

function getLeaseRow(db: DatabaseSync, resourceKey: string): LeaseRow | undefined {
  return db.prepare("SELECT resource_key, owner, fencing_token, expires_at_ms FROM leases WHERE resource_key = ?").get(resourceKey) as
    | LeaseRow | undefined;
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
    if (owner !== null && lease.owner !== owner) {
      throw new LoopdError("CONFLICT", `Active lease ${resourceKey} is held by ${lease.owner}, not ${owner}`, {
        task_id: task.id, owner, current_owner: lease.owner,
      });
    }
    if (fencingToken !== undefined && fencingToken !== lease.fencing_token) {
      throw new LoopdError("LEASE_EXPIRED", `Stale fencing_token ${fencingToken} for lease ${resourceKey}`, {
        task_id: task.id, resource_key: resourceKey, fencing_token: fencingToken, current_fencing_token: lease.fencing_token,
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
  };
}

async function transitionTerminalTask(
  storage: StorageBackend, clock: Clock, params: Record<string, unknown>,
  targetStatus: "completed" | "failed", extraKey: "result" | "error", extraVal: unknown,
): Promise<{ task: TaskRecord }> {
  const { id, owner, expectedVersion, fencingToken, leaseResourceKey } = parseMutationGuard(params);
  const task = await storage.enqueueWrite((db) => {
    const now = clock();
    const row = loadTaskOrThrow(db, id, expectedVersion);
    if (row.status !== "claimed" && row.status !== "pending") {
      throw new LoopdError("CONFLICT", `Cannot mark task ${id} ${targetStatus} from status ${row.status}`, { id, status: row.status });
    }
    if (targetStatus === "completed" && row.status === "pending") {
      const incomplete = getIncompleteDeps(db, id);
      if (incomplete.length > 0) {
        throw new LoopdError("CONFLICT", `Cannot complete task ${id}: upstream dependencies not completed`, { id, incomplete_depends_on: incomplete });
      }
    }
    if (row.status === "claimed" && owner !== null && row.owner !== null && row.owner !== owner) {
      throw new LoopdError("CONFLICT", `Task ${id} is claimed by ${row.owner}, not ${owner}`, { id, owner, current_owner: row.owner });
    }
    verifyLeasedMutation(db, row, now, owner, fencingToken, leaseResourceKey);

    const nextVersion = row.version + 1;
    const res = db
      .prepare("UPDATE tasks SET status = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
      .run(targetStatus, nextVersion, now, id, row.version);
    if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });

    appendLedgerEvent(db, {
      goal_id: row.goal_id, turn_id: null, kind: `task.${targetStatus}`,
      payload: { task_id: id, owner: owner ?? row.owner, version: nextVersion, [extraKey]: extraVal },
      created_at_ms: now,
    });
    return rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow);
  });
  return { task };
}

export function createTaskHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "task.add": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const title = requireNonEmptyString(params.title, "title");
      const id = optionalString(params.id, "id") ?? `task_${randomUUID()}`;
      const payloadJson = canonicalJson(optionalObject(params.payload, "payload"));
      const deps = optionalStringArray(params.depends_on ?? params.deps, "depends_on");
      const blocks = optionalStringArray(params.blocks, "blocks");

      const task = await storage.enqueueWrite((db) => {
        requireGoalExists(db, goalId);
        if (db.prepare("SELECT id FROM tasks WHERE id = ?").get(id)) {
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

        const checkStmt = db.prepare("SELECT id, goal_id FROM tasks WHERE id = ?");
        for (const refId of [...deps, ...blocks]) {
          const ref = checkStmt.get(refId) as { id: string; goal_id: string } | undefined;
          if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${refId}`, { task_id: refId });
          if (ref.goal_id !== goalId) {
            throw new LoopdError("INVALID_ARGUMENT", `Dependency task ${refId} belongs to goal ${ref.goal_id}, not ${goalId}`, { task_id: refId });
          }
        }
        assertNoCycle(db, proposedEdges);

        const now = clock();
        db.prepare(
          "INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?)",
        ).run(id, goalId, title, payloadJson, now, now);
        const insertDep = db.prepare("INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
        for (const [from, to] of proposedEdges) insertDep.run(from, to);

        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "task.added",
          payload: { task_id: id, title, depends_on: [...deps].sort(codePointCompare) }, created_at_ms: now,
        });
        return rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow);
      });
      return { task };
    },

    "task.get": (params: Record<string, unknown>): { task: TaskRecord } => {
      const id = requireNonEmptyString(params.id ?? params.task_id, "id");
      return { task: storage.read((db) => rowToTask(db, loadTaskOrThrow(db, id))) };
    },

    "task.list": (params: Record<string, unknown>): { tasks: TaskRecord[] } => {
      const goalId = optionalString(params.goal_id, "goal_id");
      const status = params.status !== undefined && params.status !== null ? parseTaskStatus(params.status, "status") : null;
      const owner = optionalString(params.owner, "owner");
      const readyOnly = optionalBoolean(params.ready_only, "ready_only", false);
      const limit = optionalPositiveInt(params.limit, "limit") ?? 200;
      const offset = optionalNonNegativeInt(params.offset, "offset") ?? 0;

      const tasks = storage.read((db) => {
        const where: string[] = [];
        const args: Array<string | number> = [];
        if (goalId !== null) { where.push("goal_id = ?"); args.push(goalId); }
        if (status !== null) { where.push("status = ?"); args.push(status); }
        if (owner !== null) { where.push("owner = ?"); args.push(owner); }
        if (readyOnly) {
          where.push("status = 'pending'");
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
      const expectedVersion = optionalPositiveInt(params.expected_version, "expected_version");
      const fencingToken = optionalPositiveInt(params.fencing_token ?? params.lease_fencing_token, "fencing_token");
      const leaseResourceKey = optionalString(params.lease_resource_key, "lease_resource_key");

      const task = await storage.enqueueWrite((db) => {
        const now = clock();
        const row = loadTaskOrThrow(db, id, expectedVersion);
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
          throw new LoopdError("CONFLICT", `Cannot claim task ${id} in status ${row.status}`, { id, status: row.status, current_owner: row.owner });
        }

        const nextVersion = row.version + 1;
        const res = db
          .prepare("UPDATE tasks SET status = 'claimed', owner = ?, lease_fencing_token = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
          .run(owner, effectiveToken, nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });

        appendLedgerEvent(db, {
          goal_id: row.goal_id, turn_id: null, kind: "task.claimed",
          payload: { task_id: id, owner, lease_fencing_token: effectiveToken, version: nextVersion }, created_at_ms: now,
        });
        return rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow);
      });
      return { task };
    },

    "task.complete": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      const result = params.result !== undefined && params.result !== null ? optionalObject(params.result, "result") : null;
      return transitionTerminalTask(storage, clock, params, "completed", "result", result);
    },

    "task.fail": async (params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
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
      return transitionTerminalTask(storage, clock, params, "failed", "error", failureInfo);
    },

    "task.supersede": async (params: Record<string, unknown>): Promise<{ superseded: TaskRecord; replacement: TaskRecord }> => {
      const { id, owner, expectedVersion, fencingToken, leaseResourceKey } = parseMutationGuard(params);
      const rewireDependents = optionalBoolean(params.rewire_dependents, "rewire_dependents", true);
      const nested = params.new_task !== undefined && params.new_task !== null ? optionalObject(params.new_task, "new_task") : null;
      const requestedNewId = optionalString(nested?.id ?? params.new_task_id ?? params.superseded_by, "new_task_id");
      const requestedTitle = optionalString(nested?.title ?? params.title, "title");
      const requestedPayload =
        nested?.payload !== undefined || params.payload !== undefined ? optionalObject(nested?.payload ?? params.payload, "payload") : null;
      const requestedDeps =
        nested?.depends_on !== undefined || nested?.deps !== undefined || params.depends_on !== undefined || params.deps !== undefined
          ? optionalStringArray(nested?.depends_on ?? nested?.deps ?? params.depends_on ?? params.deps, "depends_on")
          : null;

      return storage.enqueueWrite((db) => {
        const now = clock();
        const oldRow = loadTaskOrThrow(db, id, expectedVersion);
        if (oldRow.status === "completed" || oldRow.status === "superseded") {
          throw new LoopdError("CONFLICT", `Cannot supersede task ${id} in status ${oldRow.status}`, { id, status: oldRow.status });
        }
        verifyLeasedMutation(db, oldRow, now, owner, fencingToken, leaseResourceKey);

        const replacementId = requestedNewId ?? `task_${randomUUID()}`;
        if (replacementId === id) throw new LoopdError("CYCLE_DETECTED", `Task ${id} cannot supersede itself`, { task_id: id });

        const existingRepl = db.prepare("SELECT * FROM tasks WHERE id = ?").get(replacementId) as unknown as TaskRow | undefined;
        const isLinkingExisting = existingRepl !== undefined && requestedTitle === null && nested === null;
        if (existingRepl && !isLinkingExisting) throw new LoopdError("CONFLICT", `Replacement task already exists: ${replacementId}`, { id: replacementId });
        if (isLinkingExisting) {
          if (existingRepl.goal_id !== oldRow.goal_id) throw new LoopdError("INVALID_ARGUMENT", `Replacement task ${replacementId} belongs to a different goal`, { task_id: replacementId });
          if (existingRepl.status === "superseded") throw new LoopdError("CONFLICT", `Replacement task ${replacementId} is already superseded`, { task_id: replacementId });
        } else if (requestedTitle === null) {
          throw new LoopdError("INVALID_ARGUMENT", "title is required when creating a replacement task", { field: "title" });
        }

        const newTaskDeps = isLinkingExisting ? [] : (requestedDeps ?? getTaskDeps(db, id));
        if (!isLinkingExisting) {
          const checkStmt = db.prepare("SELECT id, goal_id FROM tasks WHERE id = ?");
          for (const depId of newTaskDeps) {
            if (depId === replacementId || depId === id) {
              throw new LoopdError("CYCLE_DETECTED", `Replacement task ${replacementId} cannot depend on ${depId}`, { task_id: replacementId, depends_on_id: depId });
            }
            const ref = checkStmt.get(depId) as { id: string; goal_id: string } | undefined;
            if (!ref) throw new LoopdError("NOT_FOUND", `Dependency task not found: ${depId}`, { task_id: depId });
            if (ref.goal_id !== oldRow.goal_id) throw new LoopdError("INVALID_ARGUMENT", `Dependency task ${depId} belongs to different goal`, { task_id: depId });
          }
        }

        const dependents = rewireDependents
          ? (db.prepare("SELECT task_id FROM task_deps WHERE depends_on_id = ?").all(id) as unknown as Array<{ task_id: string }>).map((r) => r.task_id)
          : [];
        const proposedEdges: Array<[string, string]> = [];
        const removedEdges = new Set<string>();
        if (!isLinkingExisting) { for (const depId of newTaskDeps) proposedEdges.push([replacementId, depId]); }
        for (const dep of dependents) { removedEdges.add(`${dep}\0${id}`); proposedEdges.push([dep, replacementId]); }
        assertNoCycle(db, proposedEdges, removedEdges);

        const insertDep = db.prepare("INSERT OR IGNORE INTO task_deps (task_id, depends_on_id) VALUES (?, ?)");
        if (!isLinkingExisting) {
          const newPayloadJson = canonicalJson(requestedPayload ?? parseJsonObject(oldRow.payload_json));
          db.prepare(
            "INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, superseded_by, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, 'pending', NULL, NULL, NULL, 1, ?, ?)",
          ).run(replacementId, oldRow.goal_id, requestedTitle!, newPayloadJson, now, now);
          for (const depId of newTaskDeps) insertDep.run(replacementId, depId);
        }
        if (dependents.length > 0) {
          const deleteDep = db.prepare("DELETE FROM task_deps WHERE task_id = ? AND depends_on_id = ?");
          for (const dep of dependents) { insertDep.run(dep, replacementId); deleteDep.run(dep, id); }
        }

        const nextVersion = oldRow.version + 1;
        const res = db
          .prepare("UPDATE tasks SET status = 'superseded', superseded_by = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
          .run(replacementId, nextVersion, now, id, oldRow.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on task ${id}`, { id });

        appendLedgerEvent(db, {
          goal_id: oldRow.goal_id, turn_id: null, kind: "task.superseded",
          payload: { task_id: id, superseded_by: replacementId, rewired_dependents: dependents.sort(codePointCompare), version: nextVersion },
          created_at_ms: now,
        });

        return {
          superseded: rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(id) as unknown as TaskRow),
          replacement: rowToTask(db, db.prepare("SELECT * FROM tasks WHERE id = ?").get(replacementId) as unknown as TaskRow),
        };
      });
    },

    "task.wait": async (_params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      throw new LoopdError("INTERNAL_ERROR", "task.wait not yet implemented in Wave 1");
    },

    "task.requeue": async (_params: Record<string, unknown>): Promise<{ task: TaskRecord }> => {
      throw new LoopdError("INTERNAL_ERROR", "task.requeue not yet implemented in Wave 1");
    },
  };
}
