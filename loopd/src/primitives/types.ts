import { createHash } from "node:crypto";
import type { DatabaseSync, StatementSync } from "node:sqlite";

import { LoopdError } from "./errors.ts";

export interface StorageBackend {
  enqueueWrite<T>(fn: (db: DatabaseSync) => T extends PromiseLike<unknown> ? never : T): Promise<T>;
  read<T>(fn: (db: DatabaseSync) => T): T;
  stats(): Record<string, unknown>;
  recordCommitNotice?(notice: unknown): void;
  subscribeCommit?(
    listener: (maxSeq: number, notices?: readonly unknown[]) => void, onClose?: () => void,
    options?: (() => boolean) | { shouldNotify?: (notices: readonly unknown[]) => boolean; needsLedgerSeq?: () => boolean },
  ): () => void;
}

const STMT_CACHE = new WeakMap<DatabaseSync, Map<string, StatementSync>>();

/** Per-connection prepared-statement cache (GC-safe via WeakMap, zero leaks). */
export function prepareCached(db: DatabaseSync, sql: string): StatementSync {
  let map = STMT_CACHE.get(db);
  if (!map) { map = new Map(); STMT_CACHE.set(db, map); }
  let stmt = map.get(sql);
  if (!stmt) { stmt = db.prepare(sql); map.set(sql, stmt); }
  return stmt;
}

export type Clock = () => number;
export type GoalStatus =
  | "draft" | "active" | "paused" | "waiting_external" | "waiting_human"
  | "verifying" | "completed" | "failed" | "canceled";
export type TaskStatus =
  | "pending" | "claimed" | "waiting_external" | "waiting_human"
  | "completed" | "failed" | "superseded";
export type TurnStatus =
  | "running" | "active" | "completed" | "settled" | "failed"
  | "canceled" | "aborted" | "handover" | "outcome_unknown";

export type FailureClass =
  | "retryable" | "fatal" | "outcome_unknown"
  | "preserve_failed" | "lease_lost" | "subject_unresolved" | "subject_mismatch"
  | "artifact_invalid" | "invalid_verdict" | "review_rejected" | "review_exec_failed"
  | "task_timeout" | "task_wait" | "task_requeue" | "task_fail" | "lease_expired"
  | "begin_rejected" | "admit_rejected" | "spend_rejected" | "settle_rejected"
  | "verification_rejected" | "rpc_outcome_unknown";
export const FAILURE_CLASSES: readonly FailureClass[] = [
  "retryable", "fatal", "outcome_unknown",
  "preserve_failed", "lease_lost", "subject_unresolved", "subject_mismatch",
  "artifact_invalid", "invalid_verdict", "review_rejected", "review_exec_failed",
  "task_timeout", "task_wait", "task_requeue", "task_fail", "lease_expired",
  "begin_rejected", "admit_rejected", "spend_rejected", "settle_rejected",
  "verification_rejected", "rpc_outcome_unknown",
] as const;

export type AuthMode = "trusted_local" | "enforce";
export const AUTH_MODES: readonly AuthMode[] = ["trusted_local", "enforce"] as const;

export interface VerifiedIdentity {
  principal: string;
  scopes: ReadonlySet<string>;
  isAdmin: boolean;
  generation?: number;
}

export interface RpcExecContext {
  authMode: AuthMode;
  identity: VerifiedIdentity | null;
  verifyInTx?: (db: DatabaseSync) => VerifiedIdentity;
}

export const TRUSTED_LOCAL_CTX: RpcExecContext = Object.freeze({
  authMode: "trusted_local",
  identity: null,
});

export interface ReceiptBinding {
  method: string;
  principal: string | null;
  authMode: AuthMode;
}

export interface IntegrationSourceRef {
  task_id: string;
  candidate_sha: string;
}

export interface CandidateManifest {
  repo_id: string;
  base_sha: string;
  candidate_sha: string;
  artifact_digest: string;
  verifier_version: string;
  integration_of?: IntegrationSourceRef[];
}

export interface DeliveryGatePolicy {
  scope: "task" | "integration";
  repo_id: string;
  expected_base_sha: string;
  verifier_version?: string;
}

export type CircuitBreakerAction = "waiting_human" | "paused" | "failed";
export const CIRCUIT_BREAKER_ACTIONS: readonly CircuitBreakerAction[] = ["waiting_human", "paused", "failed"] as const;

export type GateKind = "automated" | "human";
export const GATE_KINDS: readonly GateKind[] = ["automated", "human"] as const;

export type HumanDecision = "approve" | "reject" | "redirect";
export const HUMAN_DECISIONS: readonly HumanDecision[] = ["approve", "reject", "redirect"] as const;

export type BoardMemberState = "working" | "waiting" | "stopped" | "killed";
export const BOARD_MEMBER_STATES: readonly BoardMemberState[] = ["working", "waiting", "stopped", "killed"] as const;
export type BoardMessageKind = "brief" | "update" | "review" | "blocker" | "handoff" | "done" | "decision";
export const BOARD_MESSAGE_KINDS: readonly BoardMessageKind[] = ["brief", "update", "review", "blocker", "handoff", "done", "decision"] as const;
export type BoardVisibility = "public" | "agent_only" | "quiet_for_people";
export const BOARD_VISIBILITIES: readonly BoardVisibility[] = ["public", "agent_only", "quiet_for_people"] as const;
export type BoardVisibilityFilter = "all" | "human" | "agent";
export const BOARD_VISIBILITY_FILTERS: readonly BoardVisibilityFilter[] = ["all", "human", "agent"] as const;

export type RunawaySignalKind =
  | "exact_action_repeat" | "exact_result_repeat" | "same_error_family"
  | "abab_action_cycle" | "polling_repeat" | "unchanged_progress_repeat";

export interface ProgressProbe {
  action_key?: string;
  result_key?: string;
  error_family?: string;
  polling?: boolean;
  cursor?: number;
  state_changed?: boolean;
  artifact_changed?: boolean;
}

export interface RunawaySignal {
  triggered: boolean;
  kind?: RunawaySignalKind;
  streak?: number;
}

export type AuthLeaseStatus = "active" | "revoked" | "expired" | "none";

export interface AuthStatusResult {
  principal: string;
  status: AuthLeaseStatus;
  generation: number;
  expires_at_ms: number | null;
  scopes: string[];
}

export interface AuthLeaseResult {
  principal: string;
  lease_token: string;
  generation: number;
  expires_at_ms: number;
  scopes: string[];
}

export interface AuthRevokeResult {
  principal: string;
  revoked: true;
  generation: number;
}

export type BudgetReservationStatus = "active" | "settled" | "released";

export interface WaitSpec {
  resume_at_ms?: number;
  condition?: string;
  reason?: string;
  gate_id?: string;
}

export interface GoalRecord {
  id: string; title: string; spec: Record<string, unknown>; status: GoalStatus;
  version: number; created_at_ms: number; updated_at_ms: number;
  wait_spec?: WaitSpec | null;
  max_no_progress_turns?: number;
  no_progress_streak?: number;
  candidate?: CandidateManifest | null;
}

export interface TaskRecord {
  id: string; goal_id: string; title: string; payload: Record<string, unknown>;
  status: TaskStatus; owner: string | null; lease_fencing_token: number | null;
  superseded_by: string | null; depends_on: string[]; version: number;
  created_at_ms: number; updated_at_ms: number;
  wait_spec?: WaitSpec | null;
  attempt_count?: number;
  max_attempts?: number;
  not_before_ms?: number;
  last_failure_class?: FailureClass | null;
  role?: string;
  tags?: string[];
  last_owner?: string | null;
  last_owner_verified?: boolean;
  candidate?: CandidateManifest | null;
}

export interface LeaseRecord {
  resource_key: string; owner: string; fencing_token: number;
  expires_at_ms: number; updated_at_ms: number;
}

export interface TurnRecord {
  id: string; goal_id: string; task_id: string | null; agent_id: string;
  status: TurnStatus; effect_id: string | null; result: Record<string, unknown> | null;
  started_at_ms: number; settled_at_ms: number | null;
  failure_class?: FailureClass | null;
  progress_made?: boolean;
  worktree_path?: string | null;
}

export interface LedgerEventRecord {
  seq: number; goal_id: string; turn_id: string | null; kind: string;
  payload: Record<string, unknown>; digest: string; created_at_ms: number;
}

export interface BudgetStatusRecord {
  goal_id: string; limit_units: number; spent_units: number;
  reserved_units: number; remaining_units: number;
  overrun_units: number; over_budget: boolean; updated_at_ms: number;
}

export interface BudgetEntryRecord {
  effect_id: string; effect_ref: string; goal_id: string; turn_id: string | null;
  todo_id: string | null; replan_id: string | null; units: number; kind: string;
  request_digest: string; voided: boolean; created_at_ms: number;
}

export interface BudgetReservation {
  effect_id: string; goal_id: string; turn_id: string | null;
  units: number; status: BudgetReservationStatus; request_digest: string;
  created_at_ms: number; resolved_at_ms: number | null;
}

export type BudgetReservationRecord = BudgetReservation;

export interface VerifierGateRecord {
  id: string; goal_id: string; name: string; required: boolean;
  spec: Record<string, unknown>; created_at_ms: number;
  kind?: GateKind;
  task_id?: string | null;
  require_independent_reviewer?: boolean;
}

export interface VerifierResultRecord {
  id: string; gate_id: string; goal_id: string; turn_id: string | null;
  passed: boolean; evidence: Record<string, unknown>; created_at_ms: number;
  decision?: HumanDecision | null;
  actor?: string | null;
  note?: string | null;
  effect_id?: string | null;
  subject_sha?: string | null;
  artifact_refs?: string[];
  candidate?: CandidateManifest | null;
}

export interface VerifierGateEvaluation {
  gate_id: string; name: string; required: boolean; status: "passed" | "failed" | "missing";
  latest_result_id: string | null; latest_passed: boolean | null; latest_recorded_at_ms: number | null;
  kind?: GateKind;
  task_id?: string | null;
  require_independent_reviewer?: boolean;
  latest_subject_sha?: string | null;
  stale?: boolean;
}

export interface VerifierEvaluationRecord {
  goal_id: string; passed: boolean; required_total: number; required_passed: number;
  missing_gates: string[]; failed_gates: string[]; stale_gates?: string[]; gates: VerifierGateEvaluation[];
  candidate?: CandidateManifest | null;
}

export interface BoardMemberRecord {
  goal_id: string; agent_id: string; role: string; state: BoardMemberState;
  channels: string[]; parked_since_seq: number | null; mentions_only: boolean;
  last_read_seq: number; last_post_seq: number; updated_at_ms: number;
}
export interface BoardMessageRecord {
  seq: number; goal_id: string; channel: string; sender: string; mentions: string[];
  kind: BoardMessageKind; refs: number[]; artifacts: string[]; visibility: BoardVisibility;
  body: string; body_cut?: boolean; effect_id: string | null; created_at_ms: number;
}
export interface BoardCommitNotice {
  type: "board.posted"; seq: number; goal_id: string; channel: string; sender: string; mentions: readonly string[];
  visibility?: BoardVisibility;
}
export interface BoardWatchParams {
  goal_id: string; agent_id: string; channels: readonly string[]; after_seq: number;
  mentions_only: boolean; timeout_ms: number; limit: number;
  visibility_filter?: BoardVisibilityFilter;
}
export interface BoardWatchResult { messages: BoardMessageRecord[]; head_seq: number; timed_out: boolean; }
export interface WatchParams { goal_id?: string | null; after_seq: number; timeout_ms: number; kinds?: readonly string[]; limit: number; }
export interface WatchResult { events: LedgerEventRecord[]; next_seq: number | null; timed_out: boolean; }
export interface WatchHub {
  readonly activeCount: number; readonly maxWaiters: number;
  readonly ledgerWaiterCount?: number; readonly boardWaiterCount?: number; readonly isAborted?: boolean;
  watch(params: WatchParams, readFn: () => LedgerEventRecord[]): Promise<WatchResult>;
  watchBoard(
    params: BoardWatchParams, readFn: () => BoardMessageRecord[],
    onPark?: () => void, onWake?: () => void, getHeadSeq?: () => number,
  ): Promise<BoardWatchResult>;
  notifyCommit(maxSeq: number): void;
  notifyBoardCommit(events: readonly BoardCommitNotice[]): void;
  abortAll(reason?: string): void;
}

/** Strict UTF-16 code-unit order: 100% locale-invariant across all ICU/POSIX locales (INV-4). */
export function codePointCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function serializeCanonical(value: unknown, stack: Set<object>): string {
  if (value === null) return "null";
  const kind = typeof value;
  if (kind === "boolean" || kind === "string") return JSON.stringify(value);
  if (kind === "number") {
    if (!Number.isFinite(value as number)) {
      throw new LoopdError("INVALID_ARGUMENT", "Canonical JSON requires finite numbers");
    }
    return JSON.stringify(Object.is(value, -0) ? 0 : value);
  }
  if (kind !== "object") {
    throw new LoopdError("INVALID_ARGUMENT", `Unsupported value type in canonical JSON: ${kind}`);
  }
  const obj = value as object;
  if (stack.has(obj)) throw new LoopdError("INVALID_ARGUMENT", "Circular structure in canonical JSON");
  stack.add(obj);
  try {
    if (Array.isArray(obj)) {
      return `[${obj.map((v) => (v === undefined ? "null" : serializeCanonical(v, stack))).join(",")}]`;
    }
    const rec = obj as Record<string, unknown>;
    const parts: string[] = [];
    for (const key of Object.keys(rec).sort(codePointCompare)) {
      if (rec[key] !== undefined) parts.push(`${JSON.stringify(key)}:${serializeCanonical(rec[key], stack)}`);
    }
    return `{${parts.join(",")}}`;
  } finally {
    stack.delete(obj);
  }
}

export function canonicalJson(value: unknown): string {
  return serializeCanonical(value, new Set<object>());
}

export function sha256Hex(input: string): string {
  return createHash("sha256").update(input, "utf8").digest("hex");
}

export function parseJsonObject(raw: string | null): Record<string, unknown> {
  if (!raw) return {};
  const parsed: unknown = JSON.parse(raw);
  return typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)
    ? (parsed as Record<string, unknown>)
    : {};
}

export function requireGoalExists(db: DatabaseSync, goalId: string): void {
  if (!prepareCached(db, "SELECT id FROM goals WHERE id = ?").get(goalId)) {
    throw new LoopdError("NOT_FOUND", `Goal not found: ${goalId}`, { goal_id: goalId });
  }
}

export function receiptBindingFromCtx(method: string, ctx?: RpcExecContext): ReceiptBinding {
  const mode = ctx?.authMode ?? "trusted_local";
  return { method, principal: mode === "enforce" ? (ctx?.identity?.principal ?? null) : null, authMode: mode };
}

export function checkIdempotencyReceipt<T extends object>(
  db: DatabaseSync, effectId: string, requestDigest: string, binding?: ReceiptBinding,
): (T & { request_digest: string; replayed: true }) | null {
  const row = prepareCached(db, "SELECT request_digest, response_json, binding_json FROM idempotency_receipts WHERE effect_id = ?")
    .get(effectId) as { request_digest: string; response_json: string; binding_json: string | null } | undefined;
  if (!row) return null;

  if (binding) {
    if (binding.authMode === "enforce") {
      if (!row.binding_json) {
        throw new LoopdError("PERMISSION_DENIED", "RECEIPT_PRINCIPAL_MISMATCH", {
          reason: "RECEIPT_PRINCIPAL_MISMATCH", effect_id: effectId,
        });
      }
      const parsed = JSON.parse(row.binding_json) as [unknown, unknown];
      if (!Array.isArray(parsed) || parsed[1] !== binding.principal) {
        throw new LoopdError("PERMISSION_DENIED", "RECEIPT_PRINCIPAL_MISMATCH", {
          reason: "RECEIPT_PRINCIPAL_MISMATCH", effect_id: effectId,
        });
      }
      if (parsed[0] !== binding.method) {
        throw new LoopdError("CONFLICT", "EFFECT_ID_REUSED", {
          reason: "EFFECT_ID_REUSED", effect_id: effectId,
        });
      }
    } else if (row.binding_json) {
      const parsed = JSON.parse(row.binding_json) as [unknown, unknown];
      if (Array.isArray(parsed) && parsed[0] !== binding.method) {
        throw new LoopdError("CONFLICT", "EFFECT_ID_REUSED", {
          reason: "EFFECT_ID_REUSED", effect_id: effectId,
        });
      }
    }
  }

  if (row.request_digest !== requestDigest) {
    throw new LoopdError("CONFLICT", "EFFECT_ID_REUSED", {
      reason: "EFFECT_ID_REUSED", effect_id: effectId,
      expected_digest: row.request_digest, actual_digest: requestDigest,
    });
  }
  return { ...(JSON.parse(row.response_json) as T), request_digest: requestDigest, replayed: true };
}

export function storeIdempotencyReceipt(
  db: DatabaseSync, effectId: string, requestDigest: string, response: unknown, nowMs: number, binding?: ReceiptBinding,
): void {
  const bindingJson = binding ? canonicalJson([binding.method, binding.authMode === "enforce" ? binding.principal : null]) : null;
  prepareCached(
    db,
    "INSERT INTO idempotency_receipts (effect_id, request_digest, response_json, created_at_ms, binding_json) VALUES (?, ?, ?, ?, ?)",
  ).run(effectId, requestDigest, canonicalJson(response), nowMs, bindingJson);
}

export function appendLedgerEvent(
  db: DatabaseSync,
  params: {
    goal_id: string; turn_id: string | null; kind: string;
    payload: Record<string, unknown>; created_at_ms: number; digest?: string;
  },
): LedgerEventRecord {
  const payloadJson = canonicalJson(params.payload);
  const digest = params.digest ?? sha256Hex(canonicalJson({ goal_id: params.goal_id, turn_id: params.turn_id, kind: params.kind, payload: params.payload }));
  const res = prepareCached(db, "INSERT INTO ledger_events (goal_id, turn_id, kind, payload_json, digest, created_at_ms) VALUES (?, ?, ?, ?, ?, ?)")
    .run(params.goal_id, params.turn_id, params.kind, payloadJson, digest, params.created_at_ms);
  return {
    seq: Number(res.lastInsertRowid), goal_id: params.goal_id, turn_id: params.turn_id,
    kind: params.kind, payload: params.payload, digest, created_at_ms: params.created_at_ms,
  };
}
