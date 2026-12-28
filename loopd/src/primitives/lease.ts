import type { DatabaseSync } from "node:sqlite";

import { assertPersistedOwnership, resolveBoundPrincipal } from "./auth.ts";
import { LoopdError, optionalNonNegativeInt, optionalString, requireNonEmptyString, requirePositiveInt } from "./errors.ts";
import { parseStoredWaitSpec, reclaimExpiredTaskLease } from "./tx_helpers.ts";
import {
  TRUSTED_LOCAL_CTX, appendLedgerEvent, prepareCached,
  type Clock, type LeaseRecord, type RpcExecContext, type StorageBackend,
} from "./types.ts";

interface LeaseRow {
  resource_key: string; owner: string | null; fencing_token: number;
  expires_at_ms: number; updated_at_ms: number;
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

function timerOnlyResumeAt(waitSpecJson: string | null, cutoff: number): number | null {
  const spec = parseStoredWaitSpec(waitSpecJson);
  if (!spec || spec.resume_at_ms === undefined || spec.resume_at_ms > cutoff || spec.condition) return null;
  return spec.resume_at_ms;
}

export function createLeaseHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "lease.acquire": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ lease: LeaseRecord }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = resolveBoundPrincipal(ctx, optionalString(params.owner, "owner"), "owner", true)!;
      const ttlMs = requirePositiveInt(params.ttl_ms, "ttl_ms");
      const backoffMs = optionalNonNegativeInt(params.backoff_ms, "backoff_ms") ?? 5_000;

      const lease = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const existing = loadLease(db, resourceKey);
        if (existing && existing.owner !== null && existing.expires_at_ms > now) {
          throw new LoopdError("CONFLICT", `Lease for ${resourceKey} is already held by ${existing.owner}`, {
            resource_key: resourceKey, current_owner: existing.owner,
            fencing_token: existing.fencing_token, expires_at_ms: existing.expires_at_ms,
          });
        }

        if (existing && existing.owner !== null && existing.expires_at_ms <= now) {
          reclaimExpiredTaskLease(db, existing, now, backoffMs);
        }

        const nextToken = (existing ? existing.fencing_token : 0) + 1;
        const expiresAt = now + ttlMs;
        prepareCached(db, UPSERT_LEASE_SQL).run(resourceKey, owner, nextToken, expiresAt, now);

        return { resource_key: resourceKey, owner, fencing_token: nextToken, expires_at_ms: expiresAt, updated_at_ms: now };
      });
      return { lease };
    },

    "lease.renew": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ lease: LeaseRecord }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = resolveBoundPrincipal(ctx, optionalString(params.owner, "owner"), "owner", true)!;
      const fencingToken = requirePositiveInt(params.fencing_token, "fencing_token");
      const ttlMs = requirePositiveInt(params.ttl_ms, "ttl_ms");

      const lease = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const existing = loadLease(db, resourceKey);
        if (!existing) throw new LoopdError("NOT_FOUND", `Lease not found for ${resourceKey}`, { resource_key: resourceKey });
        if (existing.owner === null || existing.expires_at_ms <= now) {
          throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
            reason: "LEASE_NOT_CURRENT", resource_key: resourceKey, expires_at_ms: existing.expires_at_ms, now_ms: now,
          });
        }
        if (existing.owner !== owner) {
          assertPersistedOwnership(ctx, existing.owner, resourceKey);
          throw new LoopdError("CONFLICT", `Lease renew rejected: owner mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
          });
        }
        if (existing.fencing_token !== fencingToken) {
          if (fencingToken < existing.fencing_token) {
            throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
              reason: "LEASE_NOT_CURRENT", resource_key: resourceKey, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
            });
          }
          throw new LoopdError("CONFLICT", `Lease renew rejected: fencing_token mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
          });
        }

        const expiresAt = now + ttlMs;
        db.prepare("UPDATE leases SET expires_at_ms = ?, updated_at_ms = ? WHERE resource_key = ? AND owner = ? AND fencing_token = ?")
          .run(expiresAt, now, resourceKey, owner, fencingToken);
        return { resource_key: resourceKey, owner, fencing_token: fencingToken, expires_at_ms: expiresAt, updated_at_ms: now };
      });
      return { lease };
    },

    "lease.release": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ released: true; resource_key: string; fencing_token: number }> => {
      const resourceKey = requireNonEmptyString(params.resource_key, "resource_key");
      const owner = resolveBoundPrincipal(ctx, optionalString(params.owner, "owner"), "owner", true)!;
      const fencingToken = requirePositiveInt(params.fencing_token, "fencing_token");

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const now = clock();
        const existing = loadLease(db, resourceKey);
        if (!existing) throw new LoopdError("NOT_FOUND", `Lease not found for ${resourceKey}`, { resource_key: resourceKey });
        if (existing.owner === null || existing.expires_at_ms <= now) {
          throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", { reason: "LEASE_NOT_CURRENT", resource_key: resourceKey });
        }
        if (existing.owner !== owner) {
          assertPersistedOwnership(ctx, existing.owner, resourceKey);
          throw new LoopdError("CONFLICT", `Lease release rejected: owner mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
          });
        }
        if (existing.fencing_token !== fencingToken) {
          if (fencingToken < existing.fencing_token) {
            throw new LoopdError("LEASE_EXPIRED", "LEASE_NOT_CURRENT", {
              reason: "LEASE_NOT_CURRENT", resource_key: resourceKey, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
            });
          }
          throw new LoopdError("CONFLICT", `Lease release rejected: fencing_token mismatch for ${resourceKey}`, {
            resource_key: resourceKey, expected_owner: owner, expected_fencing_token: fencingToken, actual_fencing_token: existing.fencing_token,
          });
        }

        if (resourceKey.startsWith("task:") && resourceKey.length > 5) {
          const taskId = resourceKey.slice(5);
          const taskRow = db
            .prepare("SELECT status, owner, lease_fencing_token FROM tasks WHERE id = ?")
            .get(taskId) as { status: string; owner: string | null; lease_fencing_token: number | null } | undefined;
          if (taskRow && taskRow.status === "claimed" && taskRow.owner === owner && taskRow.lease_fencing_token === fencingToken) {
            throw new LoopdError("CONFLICT", "CLAIM_ACTIVE", {
              reason: "CLAIM_ACTIVE", resource_key: resourceKey, task_id: taskId,
            });
          }
        }

        db.prepare("UPDATE leases SET owner = NULL, expires_at_ms = 0, updated_at_ms = ? WHERE resource_key = ? AND owner = ? AND fencing_token = ?")
          .run(now, resourceKey, owner, fencingToken);
        if (resourceKey.startsWith("task:") && resourceKey.length > 5) {
          const taskId = resourceKey.slice(5);
          db.prepare(
            "UPDATE tasks SET last_owner = COALESCE(last_owner, owner), owner = NULL, lease_fencing_token = NULL, updated_at_ms = ? WHERE id = ? AND status IN ('failed', 'superseded', 'completed') AND lease_fencing_token = ?",
          ).run(now, taskId, fencingToken);
        }
        return { released: true, resource_key: resourceKey, fencing_token: fencingToken };
      });
    },

    "lease.sweep_expired": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<SweepExpiredResult> => {
      const explicitNow = optionalNonNegativeInt(params.now_ms, "now_ms");
      const baseBackoff = optionalNonNegativeInt(params.backoff_ms, "backoff_ms") ?? 5_000;

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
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

        for (const lease of expired) {
          const res = reclaimExpiredTaskLease(db, lease, cutoff, baseBackoff);
          if (res.reclaimedTaskId !== null) reclaimedTasks.push(res.reclaimedTaskId);
          if (res.orphanedTurnIds.length > 0) orphanedTurns.push(...res.orphanedTurnIds);
          releasedReservations += res.releasedReservations;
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
