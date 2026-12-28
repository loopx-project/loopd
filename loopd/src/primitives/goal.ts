import { randomUUID } from "node:crypto";

import {
  LoopdError, optionalEnum, optionalNonNegativeInt, optionalObject,
  optionalPositiveInt, optionalString, requireEnum, requireNonEmptyString,
} from "./errors.ts";
import {
  GOAL_STATUSES, GOAL_TRANSITIONS, assertFreshLedger, assertLegalGoalTransition,
  parseStoredWaitSpec, parseWaitSpec,
} from "./tx_helpers.ts";
import {
  CIRCUIT_BREAKER_ACTIONS, TRUSTED_LOCAL_CTX, appendLedgerEvent, canonicalJson, parseJsonObject,
  type CandidateManifest, type Clock, type GoalRecord, type GoalStatus, type RpcExecContext, type StorageBackend,
} from "./types.ts";
import {
  evaluateDeliveryBarrierInTx, evaluateGoalGates, getGoalDeliveryState, parseCandidateManifest,
} from "./verify.ts";

export { GOAL_STATUSES, GOAL_TRANSITIONS };

const GOAL_COLS =
  "id, title, spec_json, status, version, created_at_ms, updated_at_ms, wait_spec_json, max_no_progress_turns, no_progress_streak, candidate_json";

interface GoalRow {
  id: string; title: string; spec_json: string; status: GoalStatus;
  version: number; created_at_ms: number; updated_at_ms: number;
  wait_spec_json: string | null; max_no_progress_turns: number; no_progress_streak: number;
  candidate_json?: string | null;
}

function rowToGoal(row: GoalRow): GoalRecord {
  const rec: GoalRecord = {
    id: row.id, title: row.title, spec: parseJsonObject(row.spec_json), status: row.status,
    version: row.version, created_at_ms: row.created_at_ms, updated_at_ms: row.updated_at_ms,
    wait_spec: parseStoredWaitSpec(row.wait_spec_json),
    max_no_progress_turns: row.max_no_progress_turns ?? 0,
    no_progress_streak: row.no_progress_streak ?? 0,
  };
  if (row.candidate_json) rec.candidate = JSON.parse(row.candidate_json) as CandidateManifest;
  return rec;
}

export function createGoalHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "goal.create": async (params: Record<string, unknown>, ctx: RpcExecContext = TRUSTED_LOCAL_CTX): Promise<{ goal: GoalRecord }> => {
      const title = requireNonEmptyString(params.title, "title");
      const id = optionalString(params.id, "id") ?? `goal_${randomUUID()}`;
      const rawSpec = optionalObject(params.spec, "spec");
      const specMax = optionalNonNegativeInt(rawSpec.max_no_progress_turns, "spec.max_no_progress_turns");
      const paramMax = optionalNonNegativeInt(params.max_no_progress_turns, "max_no_progress_turns");
      const maxNoProgressTurns = paramMax ?? specMax ?? 0;

      optionalEnum(rawSpec.circuit_breaker_action, "spec.circuit_breaker_action", CIRCUIT_BREAKER_ACTIONS);
      const paramAction = optionalEnum(params.circuit_breaker_action, "circuit_breaker_action", CIRCUIT_BREAKER_ACTIONS);
      const effectiveSpec = paramAction !== undefined ? { ...rawSpec, circuit_breaker_action: paramAction } : rawSpec;
      const specJson = canonicalJson(effectiveSpec);

      const status = params.status === undefined || params.status === null
        ? "draft"
        : requireEnum(params.status, "status", GOAL_STATUSES);
      if (status !== "draft" && status !== "active") {
        throw new LoopdError("INVALID_ARGUMENT", `Initial goal status must be draft or active, got ${status}`, { status });
      }

      const goal = await storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        if (db.prepare("SELECT id FROM goals WHERE id = ?").get(id)) {
          throw new LoopdError("CONFLICT", `Goal already exists: ${id}`, { id });
        }
        const now = clock();
        db.prepare(
          "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms, wait_spec_json, max_no_progress_turns, no_progress_streak) VALUES (?, ?, ?, ?, 1, ?, ?, NULL, ?, 0)",
        ).run(id, title, specJson, status, now, now, maxNoProgressTurns);
        appendLedgerEvent(db, {
          goal_id: id, turn_id: null, kind: "goal.created",
          payload: { title, status, version: 1, max_no_progress_turns: maxNoProgressTurns },
          created_at_ms: now,
        });
        return {
          id, title, spec: parseJsonObject(specJson), status, version: 1,
          created_at_ms: now, updated_at_ms: now,
          wait_spec: null, max_no_progress_turns: maxNoProgressTurns, no_progress_streak: 0,
        };
      });
      return { goal };
    },

    "goal.get": (params: Record<string, unknown>): { goal: GoalRecord } => {
      const id = requireNonEmptyString(params.id ?? params.goal_id, "id");
      const goal = storage.read((db) => {
        const row = db.prepare(`SELECT ${GOAL_COLS} FROM goals WHERE id = ?`).get(id) as GoalRow | undefined;
        if (!row) throw new LoopdError("NOT_FOUND", `Goal not found: ${id}`, { id });
        return rowToGoal(row);
      });
      return { goal };
    },

    "goal.list": (params: Record<string, unknown>): { goals: GoalRecord[] } => {
      const status = params.status !== undefined && params.status !== null
        ? requireEnum(params.status, "status", GOAL_STATUSES)
        : null;
      const limit = optionalPositiveInt(params.limit, "limit") ?? 200;
      const offset = optionalNonNegativeInt(params.offset, "offset") ?? 0;

      const goals = storage.read((db) => {
        const rows = status !== null
          ? (db.prepare(`SELECT ${GOAL_COLS} FROM goals WHERE status = ? ORDER BY created_at_ms ASC, id ASC LIMIT ? OFFSET ?`).all(status, limit, offset) as unknown as GoalRow[])
          : (db.prepare(`SELECT ${GOAL_COLS} FROM goals ORDER BY created_at_ms ASC, id ASC LIMIT ? OFFSET ?`).all(limit, offset) as unknown as GoalRow[]);
        return rows.map(rowToGoal);
      });
      return { goals };
    },

    "goal.transition": async (
      params: Record<string, unknown>,
      ctx: RpcExecContext = TRUSTED_LOCAL_CTX,
    ): Promise<{ goal: GoalRecord; candidate?: CandidateManifest }> => {
      const id = requireNonEmptyString(params.id ?? params.goal_id, "id");
      const toStatus = requireEnum(params.to_status ?? params.status, "to_status", GOAL_STATUSES);
      const expectedVersion = optionalPositiveInt(params.expected_version, "expected_version");
      const ifLedgerSeq = optionalNonNegativeInt(params.if_ledger_seq, "if_ledger_seq");
      const reason = optionalString(params.reason, "reason");
      const expectedBaseSha = optionalString(params.expected_base_sha, "expected_base_sha")?.trim() ?? null;
      const expectedSubjectSha = optionalString(params.expected_subject_sha, "expected_subject_sha")?.trim() ?? null;
      const hasDeliveryParam =
        expectedBaseSha !== null || expectedSubjectSha !== null ||
        (params.candidate !== undefined && params.candidate !== null);
      if (toStatus !== "completed" && hasDeliveryParam) {
        throw new LoopdError("INVALID_ARGUMENT", "Delivery completion fields are only accepted when to_status='completed'");
      }
      const candidate = params.candidate !== undefined && params.candidate !== null
        ? parseCandidateManifest(params.candidate, "integrated", "candidate")
        : null;
      const waitSpec = toStatus === "waiting_external"
        ? parseWaitSpec(params.wait_spec, true)
        : toStatus === "waiting_human"
          ? parseWaitSpec(params.wait_spec, false)
          : null;
      const waitSpecJson = waitSpec !== null ? canonicalJson(waitSpec) : null;

      return storage.enqueueWrite((db) => {
        ctx.verifyInTx?.(db);
        const row = db.prepare(`SELECT ${GOAL_COLS} FROM goals WHERE id = ?`).get(id) as GoalRow | undefined;
        if (!row) throw new LoopdError("NOT_FOUND", `Goal not found: ${id}`, { id });
        assertFreshLedger(db, id, ifLedgerSeq);
        if (expectedVersion !== undefined && row.version !== expectedVersion) {
          throw new LoopdError("CONFLICT", `Goal version mismatch for ${id}: expected ${expectedVersion}, actual ${row.version}`, {
            id, expected_version: expectedVersion, actual_version: row.version,
          });
        }
        assertLegalGoalTransition(id, row.status, toStatus);

        let completedCandidate: CandidateManifest | null = null;
        if (toStatus === "completed") {
          const delivery = getGoalDeliveryState(db, id);
          if (delivery.isDeliveryGoal || hasDeliveryParam) {
            evaluateDeliveryBarrierInTx(db, id, {
              expectedBaseSha, expectedSubjectSha, candidate, authMode: ctx.authMode,
            });
            completedCandidate = candidate!;
          } else {
            const evalResult = evaluateGoalGates(db, id);
            if (evalResult.required_total > 0 && !evalResult.passed) {
              throw new LoopdError("GATE_FAILED", `Cannot complete goal ${id}: required verifier gates have not passed`, {
                id, missing_gates: evalResult.missing_gates, failed_gates: evalResult.failed_gates,
              });
            }
          }
        }
        const now = clock();
        const nextVersion = row.version + 1;
        const nextStreak = (row.status === "waiting_human" || row.status === "paused") && toStatus === "active"
          ? 0
          : (row.no_progress_streak ?? 0);
        const candidateJson = completedCandidate !== null ? canonicalJson(completedCandidate) : (row.candidate_json ?? null);
        const res = db
          .prepare("UPDATE goals SET status = ?, wait_spec_json = ?, no_progress_streak = ?, candidate_json = ?, version = ?, updated_at_ms = ? WHERE id = ? AND version = ?")
          .run(toStatus, waitSpecJson, nextStreak, candidateJson, nextVersion, now, id, row.version);
        if (Number(res.changes) !== 1) throw new LoopdError("CONFLICT", `Concurrent modification on goal ${id}`, { id });

        const eventPayload: Record<string, unknown> = {
          from_status: row.status, to_status: toStatus, version: nextVersion, reason,
          ...(completedCandidate !== null ? { candidate: completedCandidate } : {}),
        };
        if (waitSpec !== null) eventPayload.wait_spec = waitSpec;
        appendLedgerEvent(db, {
          goal_id: id, turn_id: null, kind: "goal.transitioned",
          payload: eventPayload, created_at_ms: now,
        });
        const goal: GoalRecord = {
          ...rowToGoal(row),
          status: toStatus, version: nextVersion, updated_at_ms: now,
          wait_spec: waitSpec, no_progress_streak: nextStreak,
          ...(completedCandidate !== null ? { candidate: completedCandidate } : {}),
        };
        return completedCandidate !== null ? { goal, candidate: completedCandidate } : { goal };
      });
    },
  };
}
