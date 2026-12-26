import type { DatabaseSync } from "node:sqlite";

export const SCHEMA_VERSION = 1 as const;

export const SCHEMA_TABLES = [
  "goals",
  "tasks",
  "task_deps",
  "leases",
  "turns",
  "ledger_events",
  "budgets",
  "budget_entries",
  "verifier_gates",
  "verifier_results",
  "idempotency_receipts",
] as const;

export type SchemaTableName = (typeof SCHEMA_TABLES)[number];

export const SCHEMA_DDL = `
CREATE TABLE IF NOT EXISTS goals (
  id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  spec_json TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'draft',
  version INTEGER NOT NULL DEFAULT 1,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL,
  title TEXT NOT NULL,
  payload_json TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'pending',
  owner TEXT,
  lease_fencing_token INTEGER,
  superseded_by TEXT,
  version INTEGER NOT NULL DEFAULT 1,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS task_deps (
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  depends_on_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  PRIMARY KEY (task_id, depends_on_id)
);

CREATE TABLE IF NOT EXISTS leases (
  resource_key TEXT PRIMARY KEY,
  owner TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  expires_at_ms INTEGER NOT NULL DEFAULT 0,
  updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS turns (
  id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL,
  task_id TEXT,
  agent_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'active',
  effect_id TEXT UNIQUE,
  result_json TEXT,
  started_at_ms INTEGER NOT NULL,
  settled_at_ms INTEGER
);

CREATE TABLE IF NOT EXISTS ledger_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  goal_id TEXT NOT NULL,
  turn_id TEXT,
  kind TEXT NOT NULL,
  payload_json TEXT NOT NULL DEFAULT '{}',
  digest TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS budgets (
  goal_id TEXT PRIMARY KEY,
  limit_units INTEGER NOT NULL,
  spent_units INTEGER NOT NULL DEFAULT 0,
  reserved_units INTEGER NOT NULL DEFAULT 0,
  updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS budget_entries (
  effect_id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE,
  turn_id TEXT,
  todo_id TEXT,
  replan_id TEXT,
  effect_ref TEXT,
  units INTEGER NOT NULL,
  kind TEXT NOT NULL,
  request_digest TEXT NOT NULL,
  voided INTEGER NOT NULL DEFAULT 0,
  created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS verifier_gates (
  id TEXT PRIMARY KEY,
  goal_id TEXT NOT NULL,
  name TEXT NOT NULL,
  required INTEGER NOT NULL DEFAULT 1,
  spec_json TEXT NOT NULL DEFAULT '{}',
  created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS verifier_results (
  id TEXT PRIMARY KEY,
  gate_id TEXT NOT NULL REFERENCES verifier_gates(id) ON DELETE CASCADE,
  goal_id TEXT NOT NULL,
  turn_id TEXT,
  passed INTEGER NOT NULL,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS idempotency_receipts (
  effect_id TEXT PRIMARY KEY,
  request_digest TEXT NOT NULL,
  response_json TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_goals_status
  ON goals (status, updated_at_ms);

CREATE INDEX IF NOT EXISTS idx_tasks_goal_status
  ON tasks (goal_id, status, created_at_ms);

CREATE INDEX IF NOT EXISTS idx_tasks_owner
  ON tasks (owner);

CREATE INDEX IF NOT EXISTS idx_task_deps_depends_on
  ON task_deps (depends_on_id);

CREATE INDEX IF NOT EXISTS idx_leases_expires_at
  ON leases (expires_at_ms);

CREATE INDEX IF NOT EXISTS idx_turns_goal_status
  ON turns (goal_id, status);

CREATE INDEX IF NOT EXISTS idx_turns_task_id
  ON turns (task_id);

CREATE INDEX IF NOT EXISTS idx_ledger_events_goal_seq
  ON ledger_events (goal_id, seq);

CREATE INDEX IF NOT EXISTS idx_ledger_events_turn_seq
  ON ledger_events (turn_id, seq);

CREATE INDEX IF NOT EXISTS idx_budget_entries_goal
  ON budget_entries (goal_id, created_at_ms);

CREATE INDEX IF NOT EXISTS idx_budget_entries_todo
  ON budget_entries (todo_id);

CREATE INDEX IF NOT EXISTS idx_budget_entries_replan
  ON budget_entries (replan_id);

CREATE INDEX IF NOT EXISTS idx_verifier_gates_goal
  ON verifier_gates (goal_id, required);

CREATE INDEX IF NOT EXISTS idx_verifier_results_gate_created
  ON verifier_results (gate_id, created_at_ms DESC);

CREATE INDEX IF NOT EXISTS idx_verifier_results_goal_created
  ON verifier_results (goal_id, created_at_ms DESC);
`;

/**
 * Idempotently initializes all 11 tables and secondary indexes for the
 * 6 orthogonal loopd kernel primitives.
 */
export function initSchema(db: DatabaseSync): void {
  db.exec(SCHEMA_DDL);
}
