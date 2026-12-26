import { randomUUID } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";

import {
  LoopdError, optionalBoolean, optionalObject, optionalString,
  requireBoolean, requireNonEmptyString,
} from "./errors.ts";
import {
  appendLedgerEvent, canonicalJson, parseJsonObject, requireGoalExists,
  type Clock, type StorageBackend, type VerifierEvaluationRecord,
  type VerifierGateEvaluation, type VerifierGateRecord, type VerifierResultRecord,
} from "./types.ts";

interface GateRow { id: string; goal_id: string; name: string; required: number; spec_json: string; created_at_ms: number; }
interface ResultRow { id: string; gate_id: string; goal_id: string; turn_id: string | null; passed: number; evidence_json: string; created_at_ms: number; }

export function evaluateGoalGates(db: DatabaseSync, goalId: string): VerifierEvaluationRecord {
  requireGoalExists(db, goalId);
  const gateRows = db
    .prepare("SELECT id, goal_id, name, required, spec_json, created_at_ms FROM verifier_gates WHERE goal_id = ? ORDER BY created_at_ms ASC, id ASC")
    .all(goalId) as unknown as GateRow[];
  const latestStmt = db.prepare(
    "SELECT id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms FROM verifier_results WHERE gate_id = ? ORDER BY created_at_ms DESC, rowid DESC LIMIT 1",
  );

  const gates: VerifierGateEvaluation[] = [];
  const missingGates: string[] = [];
  const failedGates: string[] = [];
  let requiredTotal = 0;
  let requiredPassed = 0;

  for (const gate of gateRows) {
    const required = gate.required === 1;
    const latest = latestStmt.get(gate.id) as ResultRow | undefined;
    const status: "passed" | "failed" | "missing" = !latest ? "missing" : latest.passed === 1 ? "passed" : "failed";
    if (required) {
      requiredTotal += 1;
      if (status === "passed") requiredPassed += 1;
      else if (status === "missing") missingGates.push(gate.id);
      else failedGates.push(gate.id);
    }
    gates.push({
      gate_id: gate.id,
      name: gate.name,
      required,
      status,
      latest_result_id: latest ? latest.id : null,
      latest_passed: latest ? latest.passed === 1 : null,
      latest_recorded_at_ms: latest ? latest.created_at_ms : null,
    });
  }

  return {
    goal_id: goalId,
    passed: requiredTotal > 0 && missingGates.length === 0 && failedGates.length === 0,
    required_total: requiredTotal,
    required_passed: requiredPassed,
    missing_gates: missingGates,
    failed_gates: failedGates,
    gates,
  };
}

export function createVerifyHandlers(storage: StorageBackend, clock: Clock) {
  return {
    "verify.register_gate": async (params: Record<string, unknown>): Promise<{ gate: VerifierGateRecord }> => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const name = requireNonEmptyString(params.name, "name");
      const id = optionalString(params.id, "id") ?? `gate_${randomUUID()}`;
      const required = optionalBoolean(params.required, "required", true);
      const specJson = canonicalJson(optionalObject(params.spec, "spec"));

      const gate = await storage.enqueueWrite((db) => {
        requireGoalExists(db, goalId);
        if (db.prepare("SELECT id FROM verifier_gates WHERE id = ?").get(id)) {
          throw new LoopdError("CONFLICT", `Verifier gate already exists: ${id}`, { id });
        }
        const now = clock();
        db.prepare("INSERT INTO verifier_gates (id, goal_id, name, required, spec_json, created_at_ms) VALUES (?, ?, ?, ?, ?, ?)")
          .run(id, goalId, name, required ? 1 : 0, specJson, now);
        appendLedgerEvent(db, {
          goal_id: goalId, turn_id: null, kind: "verify.gate_registered",
          payload: { gate_id: id, name, required }, created_at_ms: now,
        });
        return { id, goal_id: goalId, name, required, spec: parseJsonObject(specJson), created_at_ms: now };
      });
      return { gate };
    },

    "verify.record_result": async (params: Record<string, unknown>): Promise<{ result: VerifierResultRecord }> => {
      const gateId = requireNonEmptyString(params.gate_id, "gate_id");
      const explicitGoalId = optionalString(params.goal_id, "goal_id");
      const turnId = optionalString(params.turn_id, "turn_id");
      const passed = requireBoolean(params.passed, "passed");
      const id = optionalString(params.id, "id") ?? `vres_${randomUUID()}`;
      const evidenceJson = canonicalJson(optionalObject(params.evidence, "evidence"));

      const result = await storage.enqueueWrite((db) => {
        const gate = db.prepare("SELECT id, goal_id FROM verifier_gates WHERE id = ?").get(gateId) as
          | { id: string; goal_id: string } | undefined;
        if (!gate) throw new LoopdError("NOT_FOUND", `Verifier gate not found: ${gateId}`, { gate_id: gateId });
        if (explicitGoalId !== null && explicitGoalId !== gate.goal_id) {
          throw new LoopdError("INVALID_ARGUMENT", `goal_id ${explicitGoalId} does not match gate goal_id ${gate.goal_id}`, { gate_id: gateId });
        }
        if (db.prepare("SELECT id FROM verifier_results WHERE id = ?").get(id)) {
          throw new LoopdError("CONFLICT", `Verifier result already exists: ${id}`, { id });
        }
        const now = clock();
        db.prepare("INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)")
          .run(id, gateId, gate.goal_id, turnId, passed ? 1 : 0, evidenceJson, now);
        appendLedgerEvent(db, {
          goal_id: gate.goal_id, turn_id: turnId, kind: "verify.result_recorded",
          payload: { result_id: id, gate_id: gateId, turn_id: turnId, passed }, created_at_ms: now,
        });
        return { id, gate_id: gateId, goal_id: gate.goal_id, turn_id: turnId, passed, evidence: parseJsonObject(evidenceJson), created_at_ms: now };
      });
      return { result };
    },

    "verify.evaluate": (params: Record<string, unknown>): VerifierEvaluationRecord => {
      const goalId = requireNonEmptyString(params.goal_id, "goal_id");
      const strict = optionalBoolean(params.strict ?? params.enforce, "strict", false);
      const evaluation = storage.read((db) => evaluateGoalGates(db, goalId));
      if (strict && !evaluation.passed) {
        throw new LoopdError("GATE_FAILED", `Verification failed for goal ${goalId}`, {
          goal_id: goalId, required_total: evaluation.required_total,
          missing_gates: evaluation.missing_gates, failed_gates: evaluation.failed_gates,
        });
      }
      return evaluation;
    },

    "verify.decide_human": async (
      _params: Record<string, unknown>,
    ): Promise<Record<string, unknown>> => {
      throw new LoopdError("INTERNAL_ERROR", "verify.decide_human not yet implemented in Wave 1");
    },
  };
}
