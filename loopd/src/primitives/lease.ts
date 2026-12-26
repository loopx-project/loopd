import type { DatabaseSync } from "node:sqlite";

import { LoopdError, optionalNonNegativeInt, requireNonEmptyString, requirePositiveInt } from "./errors.ts";
import { parseStoredWaitSpec, recordTurnProgress, releaseTurnReservations } from "./tx_helpers.ts";
import { appendLedgerEvent, prepareCached, type Clock, type LeaseRecord, type StorageBackend, type TaskStatus } from "./types.ts";

interface LeaseRow {
  resource_key: string; owner: string | null; fencing_token: number;
  expires_at_ms: number; updated_at_ms: number;
}
interface SweepTaskRow {
  id: string; goal_id: string; status: TaskStatus; owner: string | null;
  lease_fencing_token: number | null; version: number; attempt_count: number; max_attempts: number;
}

export interface SweepExpiredResult {
  swept: number;
  resource_keys: string[];
  reclaimed_tasks: string[];
  orphaned_turns: string[];
  released_reservations: number;
  resumed_tasks: string[];
  resumed_goals: string[];
}

const UPSERT_LEASE_SQL = `INSERT INTO leases (resource_key, owner, fencing_token, expires_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?) ON CONFLICT(resource_key) DO UPDATE SET owner = excluded.owner, fencing_token = excluded.fencing_token, expires_at_ms = excluded.expires_at_ms, updated_at_ms = excluded.updated_at_ms`;

function loadLease(db: DatabaseSync, resourceKey: string): LeaseRow | undefined {
  return prepareCached(db, "SELECT resource_key, owner, fencing_token, expires_at_ms, updated_at_ms FROM leases WHERE resource_key = ?")
    .get(resourceKey) as LeaseRow | undefined;
}

function computeSweepBackoffMs(attemptCount: number, baseMs: number): number {
  if (baseMs <= 0) return 0;
  return Math.min(300_000, baseMs * (2 ** Math.min(30, Math.max(0, attemptCount - 1))));
}

function timerOnlyResumeAt(waitSpecJson: string | null, cutoff: number): number | null {
  const spec = parseStoredWaitSpec(waitSpecJson);
  if (!spec || spec.resume_at_ms === undefined || spec.resume_at_ms > cutoff || spec.condition) return null;
  return spec.resume_at_ms;
}

export function createLeaseHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "lease.acquire": async (params: Record<string, unknown>): Promise<{ lease: LeaseRecord }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = requireNonEmptyString(params.owner, "owner");
      const ttlMs = requirePositiveInt(params.ttl_ms, "ttl_ms");

      const lease = await storage.enqueueWrite((db) => {
        const now = clock();
        const existing = loadLease(db, resourceKey);
        if (existing && existing.owner !== null && existing.expires_at_ms > now) {
          throw new LoopdError("CONFLICT", `Lease for ${resourceKey} is already held by ${existing.owner}`, {
            resource_key: resourceKey, current_owner: existing.owner,
            fencing_token: existing.fencing_token, expires_at_ms: existing.expires_at_ms,
          });
        }

        const nextToken = (existing ? existing.fencing_token : 0) + 1;
        const expiresAt = now + ttlMs;
        prepareCached(db, UPSERT_LEASE_SQL).run(resourceKey, owner, nextToken, expiresAt, now);

        return { resource_key: resourceKey, owner, fencing_token: nextToken, expires_at_ms: expiresAt, updated_at_ms: now };
      });
      return { lease };
    },

    "lease.renew": async (params: Record<string, unknown>): Promise<{ lease: LeaseRecord }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = requireNonEmptyString(params.owner, "owner");
      const fencingToken = requirePositiveInt(params.fencing_token, "fencing_token");
      const ttlMs = requirePositiveInt(params.ttl_ms, "ttl_ms");

      const lease = await storage.enqueueWrite((db) => {
        const now = clock();
        const existing = loadLease(db, resourceKey);
        if (!existing) throw new LoopdError("NOT_FOUND", `Lease not found for ${resourceKey}`, { resource_key: resourceKey });
        if (existing.owner === null || existing.expires_at_ms <= now) {
          throw new LoopdError("LEASE_EXPIRED", `Lease for ${resourceKey} has expired or been released`, {
            resource_key: resourceKey, expires_at_ms: existing.expires_at_ms, now_ms: now,
          });
        }
        if (existing.owner !== owner || existing.fencing_token !== fencingToken) {
          throw new LoopdError("CONFLICT", `Lease renew rejected: owner or fencing_token mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
          });
        }

        // In-place renewal preserves single row & fencing_token (zero lease leak: INV-9).
        const expiresAt = now + ttlMs;
        db.prepare("UPDATE leases SET expires_at_ms = ?, updated_at_ms = ? WHERE resource_key = ? AND owner = ? AND fencing_token = ?")
          .run(expiresAt, now, resourceKey, owner, fencingToken);
        return { resource_key: resourceKey, owner, fencing_token: fencingToken, expires_at_ms: expiresAt, updated_at_ms: now };
      });
      return { lease };
    },

    "lease.release": async (params: Record<string, unknown>): Promise<{ released: true; resource_key: string; fencing_token: number }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = requireNonEmptyString(params.owner, "owner");
      const fencingToken = requirePositiveInt(params.fencing_token, "fencing_token");

      return storage.enqueueWrite((db) => {
        const now = clock();
        const existing = loadLease(db, resourceKey);
        if (!existing) throw new LoopdError("NOT_FOUND", `Lease not found for ${resourceKey}`, { resource_key: resourceKey });
        if (existing.owner === null) {
          throw new LoopdError("LEASE_EXPIRED", `Lease for ${resourceKey} already released or expired`, { resource_key: resourceKey });
        }
        if (existing.owner !== owner || existing.fencing_token !== fencingToken) {
          throw new LoopdError("CONFLICT", `Lease release rejected: owner or fencing_token mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
          });
        }

        db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner = ? AND fencing_token = ?")
          .run(now, resourceKey, owner, fencingToken);
        return { released: true, resource_key: resourceKey, fencing_token: fencingToken };
      });
    },

    "lease.sweep_expired": async (params: Record<string, unknown>): Promise<SweepExpiredResult> => {
      const explicitNow = optionalNonNegativeInt(params.now_ms, "now_ms");
      const baseBackoff = optionalNonNegativeInt(params.backoff_ms, "backoff_ms") ?? 5_000;

      return storage.enqueueWrite((db) => {
        const cutoff = explicitNow ?? clock();
        const expired = db
          .prepare("SELECT resource_key, owner, fencing_token FROM leases WHERE owner IS NOT NULL AND expires_at_ms <= ? ORDER BY resource_key ASC")
          .all(cutoff) as unknown as Array<{ resource_key: string; owner: string; fencing_token: number }>;
        const resourceKeys = expired.map((r) => r.resource_key);
        if (resourceKeys.length > 0) {
          db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE owner IS NOT NULL AND expires_at_ms <= ?")
            .run(cutoff, cutoff);
        }

        const reclaimedTasks: string[] = [];
        const orphanedTurns: string[] = [];
        let releasedReservations = 0;

        const selectTask = db.prepare("SELECT id, goal_id, status, owner, lease_fencing_token, version, attempt_count, max_attempts FROM tasks WHERE id = ?");
        const selectActiveTurns = db.prepare("SELECT id, goal_id, agent_id FROM turns WHERE task_id = ? AND status IN ('running', 'active') ORDER BY started_at_ms ASC, id ASC");
        const settleOrphanTurn = db.prepare("UPDATE turns SET status = 'outcome_unknown', failure_class = 'outcome_unknown', progress_made = 0, settled_at_ms = ? WHERE id = ? AND status IN ('running', 'active')");
        const failTaskStmt = db.prepare("UPDATE tasks SET status = 'failed', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, last_failure_class = 'outcome_unknown', version = ?, updated_at_ms = ? WHERE id = ? AND version = ?");
        const requeueTaskStmt = db.prepare("UPDATE tasks SET status = 'pending', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, not_before_ms = ?, last_failure_class = 'outcome_unknown', version = ?, updated_at_ms = ? WHERE id = ? AND version = ?");

        for (const lease of expired) {
          if (!lease.resource_key.startsWith("task:") || lease.resource_key.length <= 5) continue;
          const taskId = lease.resource_key.slice(5);
          const task = selectTask.get(taskId) as SweepTaskRow | undefined;
          if (!task || task.status !== "claimed") continue;
          if (task.lease_fencing_token !== null && task.lease_fencing_token > lease.fencing_token) continue;

          for (const turn of selectActiveTurns.all(taskId) as unknown as Array<{ id: string; goal_id: string; agent_id: string }>) {
            settleOrphanTurn.run(cutoff, turn.id);
            appendLedgerEvent(db, {
              goal_id: turn.goal_id, turn_id: turn.id, kind: "turn.orphaned",
              payload: {
                turn_id: turn.id, task_id: taskId, agent_id: turn.agent_id,
                resource_key: lease.resource_key, fencing_token: lease.fencing_token,
                status: "outcome_unknown", failure_class: "outcome_unknown",
              },
              created_at_ms: cutoff,
            });
            releasedReservations += releaseTurnReservations(db, turn.id, cutoff, "lease_expired").releasedCount;
            recordTurnProgress(db, task.goal_id, turn.id, false, cutoff);
            orphanedTurns.push(turn.id);
          }

          const nextVersion = task.version + 1;
          const exhausted = task.attempt_count >= task.max_attempts;
          const notBeforeMs = exhausted ? 0 : cutoff + computeSweepBackoffMs(task.attempt_count, baseBackoff);
          if (exhausted) failTaskStmt.run(nextVersion, cutoff, taskId, task.version);
          else requeueTaskStmt.run(notBeforeMs, nextVersion, cutoff, taskId, task.version);
          appendLedgerEvent(db, {
            goal_id: task.goal_id, turn_id: null, kind: "task.reclaimed",
            payload: {
              task_id: taskId, action: exhausted ? "failed" : "requeued", previous_owner: task.owner,
              fencing_token: lease.fencing_token, last_failure_class: "outcome_unknown",
              ...(exhausted ? {} : { not_before_ms: notBeforeMs }),
              attempt_count: task.attempt_count, max_attempts: task.max_attempts, version: nextVersion,
            },
            created_at_ms: cutoff,
          });
          reclaimedTasks.push(taskId);
        }

        const resumedTasks: string[] = [];
        const resumeTaskStmt = db.prepare(
          "UPDATE tasks SET status = 'pending', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, not_before_ms = 0, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?",
        );
        const deactivateLeaseStmt = db.prepare(
          "UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner IS NOT NULL",
        );
        for (const task of db.prepare("SELECT id, goal_id, version, wait_spec_json FROM tasks WHERE status = 'waiting_external' ORDER BY id ASC").all() as unknown as Array<{ id: string; goal_id: string; version: number; wait_spec_json: string | null }>) {
          const resumeAt = timerOnlyResumeAt(task.wait_spec_json, cutoff);
          if (resumeAt === null) continue;
          const nextVersion = task.version + 1;
          resumeTaskStmt.run(nextVersion, cutoff, task.id, task.version);
          deactivateLeaseStmt.run(cutoff, `task:${task.id}`);
          appendLedgerEvent(db, {
            goal_id: task.goal_id, turn_id: null, kind: "task.resumed",
            payload: { task_id: task.id, from_status: "waiting_external", status: "pending", resume_at_ms: resumeAt, version: nextVersion },
            created_at_ms: cutoff,
          });
          resumedTasks.push(task.id);
        }

        const resumedGoals: string[] = [];
        const resumeGoalStmt = db.prepare("UPDATE goals SET status = 'active', wait_spec_json = NULL, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?");
        for (const goal of db.prepare("SELECT id, version, wait_spec_json FROM goals WHERE status = 'waiting_external' ORDER BY id ASC").all() as unknown as Array<{ id: string; version: number; wait_spec_json: string | null }>) {
          const resumeAt = timerOnlyResumeAt(goal.wait_spec_json, cutoff);
          if (resumeAt === null) continue;
          const nextVersion = goal.version + 1;
          resumeGoalStmt.run(nextVersion, cutoff, goal.id, goal.version);
          appendLedgerEvent(db, {
            goal_id: goal.id, turn_id: null, kind: "goal.resumed",
            payload: { goal_id: goal.id, from_status: "waiting_external", status: "active", resume_at_ms: resumeAt, version: nextVersion },
            created_at_ms: cutoff,
          });
          resumedGoals.push(goal.id);
        }

        return {
          swept: resourceKeys.length, resource_keys: resourceKeys,
          reclaimed_tasks: reclaimedTasks, orphaned_turns: orphanedTurns,
          released_reservations: releasedReservations, resumed_tasks: resumedTasks, resumed_goals: resumedGoals,
        };
      });
    },
  };
}
