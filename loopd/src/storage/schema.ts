import type { DatabaseSync } from "node:sqlite";

export const SCHEMA_VERSION = 5 as const;

export const SCHEMA_TABLES = [
  "goals", "tasks", "task_deps", "leases", "turns", "ledger_events",
  "budgets", "budget_entries", "budget_reservations",
  "verifier_gates", "verifier_results", "idempotency_receipts",
  "board_members", "board_messages", "auth_leases",
] as const;

const SCHEMA_TABLE_SET: ReadonlySet<string> = new Set(SCHEMA_TABLES);
export type SchemaTableName = (typeof SCHEMA_TABLES)[number];

const BUDGET_RESERVATIONS_DDL = `CREATE TABLE IF NOT EXISTS budget_reservations (
  effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE,
  turn_id TEXT, units INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'active',
  request_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, resolved_at_ms INTEGER
);\n`;

const BOARD_TABLES_DDL = `CREATE TABLE IF NOT EXISTS board_members (
  goal_id TEXT NOT NULL, agent_id TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'worker',
  state TEXT NOT NULL DEFAULT 'working' CHECK(state IN ('working','waiting','stopped','killed')),
  channels_json TEXT NOT NULL DEFAULT '["main"]', parked_since_seq INTEGER,
  mentions_only INTEGER NOT NULL DEFAULT 1, last_read_seq INTEGER NOT NULL DEFAULT 0,
  last_post_seq INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL, PRIMARY KEY (goal_id, agent_id)
);
CREATE TABLE IF NOT EXISTS board_messages (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, channel TEXT NOT NULL DEFAULT 'main',
  sender TEXT NOT NULL, mentions_json TEXT NOT NULL DEFAULT '[]',
  kind TEXT NOT NULL DEFAULT 'update' CHECK(kind IN ('brief','update','review','blocker','handoff','done','decision')),
  refs_json TEXT NOT NULL DEFAULT '[]', artifacts_json TEXT NOT NULL DEFAULT '[]',
  visibility TEXT NOT NULL DEFAULT 'public' CHECK(visibility IN ('public','agent_only','quiet_for_people')),
  body TEXT NOT NULL CHECK(length(CAST(body AS BLOB)) <= 65536), effect_id TEXT, created_at_ms INTEGER NOT NULL
);\n`;

const AUTH_LEASES_DDL = `CREATE TABLE IF NOT EXISTS auth_leases (
  principal TEXT PRIMARY KEY, generation INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'active',
  scopes_json TEXT NOT NULL DEFAULT '[]', lease_token_sha256 TEXT, expires_at_ms INTEGER,
  updated_at_ms INTEGER NOT NULL, issued_enforced INTEGER NOT NULL DEFAULT 0 CHECK(issued_enforced IN (0, 1))
);\n`;

const SCHEMA_TABLES_DDL = `CREATE TABLE IF NOT EXISTS goals (
  id TEXT PRIMARY KEY, title TEXT NOT NULL, spec_json TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'draft', version INTEGER NOT NULL DEFAULT 1,
  created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, wait_spec_json TEXT,
  max_no_progress_turns INTEGER NOT NULL DEFAULT 0, no_progress_streak INTEGER NOT NULL DEFAULT 0, candidate_json TEXT
);
CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, title TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'pending', owner TEXT, lease_fencing_token INTEGER, superseded_by TEXT,
  version INTEGER NOT NULL DEFAULT 1, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
  wait_spec_json TEXT, attempt_count INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3,
  not_before_ms INTEGER NOT NULL DEFAULT 0, last_failure_class TEXT, role TEXT NOT NULL DEFAULT '',
  tags_json TEXT NOT NULL DEFAULT '[]', last_owner TEXT,
  last_owner_verified INTEGER NOT NULL DEFAULT 0 CHECK(last_owner_verified IN (0, 1)), candidate_json TEXT
);
CREATE TABLE IF NOT EXISTS task_deps (
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  depends_on_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE, PRIMARY KEY (task_id, depends_on_id)
);
CREATE TABLE IF NOT EXISTS leases (
  resource_key TEXT PRIMARY KEY, owner TEXT, fencing_token INTEGER NOT NULL DEFAULT 0,
  expires_at_ms INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS turns (
  id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, task_id TEXT, agent_id TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'running', effect_id TEXT UNIQUE, result_json TEXT,
  started_at_ms INTEGER NOT NULL, settled_at_ms INTEGER, failure_class TEXT,
  progress_made INTEGER NOT NULL DEFAULT 1, runaway_state_json TEXT, worktree_path TEXT
);
CREATE TABLE IF NOT EXISTS ledger_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, goal_id TEXT NOT NULL, turn_id TEXT, kind TEXT NOT NULL,
  payload_json TEXT NOT NULL DEFAULT '{}', digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS budgets (
  goal_id TEXT PRIMARY KEY, limit_units INTEGER NOT NULL, spent_units INTEGER NOT NULL DEFAULT 0,
  reserved_units INTEGER NOT NULL DEFAULT 0, updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS budget_entries (
  effect_id TEXT PRIMARY KEY, goal_id TEXT NOT NULL REFERENCES budgets(goal_id) ON DELETE CASCADE,
  turn_id TEXT, todo_id TEXT, replan_id TEXT, effect_ref TEXT, units INTEGER NOT NULL, kind TEXT NOT NULL,
  request_digest TEXT NOT NULL, voided INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL
);
${BUDGET_RESERVATIONS_DDL}CREATE TABLE IF NOT EXISTS verifier_gates (
  id TEXT PRIMARY KEY, goal_id TEXT NOT NULL, name TEXT NOT NULL, required INTEGER NOT NULL DEFAULT 1,
  spec_json TEXT NOT NULL DEFAULT '{}', created_at_ms INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'automated',
  task_id TEXT, require_independent_reviewer INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS verifier_results (
  id TEXT PRIMARY KEY, gate_id TEXT NOT NULL REFERENCES verifier_gates(id) ON DELETE CASCADE,
  goal_id TEXT NOT NULL, turn_id TEXT, passed INTEGER NOT NULL, evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at_ms INTEGER NOT NULL, decision TEXT, actor TEXT, note TEXT, effect_id TEXT,
  subject_sha TEXT, artifact_refs_json TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS idempotency_receipts (
  effect_id TEXT PRIMARY KEY, request_digest TEXT NOT NULL, response_json TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL, binding_json TEXT
);
${BOARD_TABLES_DDL}${AUTH_LEASES_DDL}`;

const V2_INDEXES_DDL = `CREATE UNIQUE INDEX IF NOT EXISTS idx_verifier_results_effect_id ON verifier_results (effect_id) WHERE effect_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_budget_reservations_turn_status ON budget_reservations (turn_id, status);
CREATE INDEX IF NOT EXISTS idx_budget_reservations_goal_status ON budget_reservations (goal_id, status);
CREATE INDEX IF NOT EXISTS idx_tasks_goal_ready ON tasks (goal_id, status, not_before_ms);
CREATE INDEX IF NOT EXISTS idx_verifier_gates_task ON verifier_gates (task_id);\n`;

const V3_INDEXES_DDL = `CREATE INDEX IF NOT EXISTS idx_board_messages_goal_channel_seq ON board_messages (goal_id, channel, seq);
CREATE INDEX IF NOT EXISTS idx_board_messages_goal_seq ON board_messages (goal_id, seq);
CREATE UNIQUE INDEX IF NOT EXISTS idx_board_messages_effect_id ON board_messages (effect_id) WHERE effect_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_board_members_goal_state ON board_members (goal_id, state);\n`;

const V4_INDEXES_DDL = `CREATE INDEX IF NOT EXISTS idx_tasks_goal_role ON tasks (goal_id, role);
CREATE INDEX IF NOT EXISTS idx_auth_leases_status_expires ON auth_leases (status, expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_auth_leases_token_sha256 ON auth_leases (lease_token_sha256) WHERE lease_token_sha256 IS NOT NULL;\n`;

const SCHEMA_INDEXES_DDL = `CREATE INDEX IF NOT EXISTS idx_goals_status ON goals (status, updated_at_ms);
CREATE INDEX IF NOT EXISTS idx_tasks_goal_status ON tasks (goal_id, status, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_tasks_owner ON tasks (owner);
CREATE INDEX IF NOT EXISTS idx_task_deps_depends_on ON task_deps (depends_on_id);
CREATE INDEX IF NOT EXISTS idx_leases_expires_at ON leases (expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_turns_goal_status ON turns (goal_id, status);
CREATE INDEX IF NOT EXISTS idx_turns_task_id ON turns (task_id);
CREATE INDEX IF NOT EXISTS idx_ledger_events_goal_seq ON ledger_events (goal_id, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_events_turn_seq ON ledger_events (turn_id, seq);
CREATE INDEX IF NOT EXISTS idx_budget_entries_goal ON budget_entries (goal_id, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_budget_entries_todo ON budget_entries (todo_id);
CREATE INDEX IF NOT EXISTS idx_budget_entries_replan ON budget_entries (replan_id);
CREATE INDEX IF NOT EXISTS idx_verifier_gates_goal ON verifier_gates (goal_id, required);
CREATE INDEX IF NOT EXISTS idx_verifier_results_gate_created ON verifier_results (gate_id, created_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_verifier_results_goal_created ON verifier_results (goal_id, created_at_ms DESC);
${V2_INDEXES_DDL}${V3_INDEXES_DDL}${V4_INDEXES_DDL}`;

export const SCHEMA_DDL = `${SCHEMA_TABLES_DDL}${SCHEMA_INDEXES_DDL}`;

const COLUMN_MIGRATIONS: ReadonlyArray<readonly [string, ReadonlyArray<readonly [string, string]>]> = [
  ["goals", [
    ["wait_spec_json", "ALTER TABLE goals ADD COLUMN wait_spec_json TEXT"],
    ["max_no_progress_turns", "ALTER TABLE goals ADD COLUMN max_no_progress_turns INTEGER NOT NULL DEFAULT 0"],
    ["no_progress_streak", "ALTER TABLE goals ADD COLUMN no_progress_streak INTEGER NOT NULL DEFAULT 0"],
    ["candidate_json", "ALTER TABLE goals ADD COLUMN candidate_json TEXT"],
  ]],
  ["tasks", [
    ["wait_spec_json", "ALTER TABLE tasks ADD COLUMN wait_spec_json TEXT"],
    ["attempt_count", "ALTER TABLE tasks ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0"],
    ["max_attempts", "ALTER TABLE tasks ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 3"],
    ["not_before_ms", "ALTER TABLE tasks ADD COLUMN not_before_ms INTEGER NOT NULL DEFAULT 0"],
    ["last_failure_class", "ALTER TABLE tasks ADD COLUMN last_failure_class TEXT"],
    ["role", "ALTER TABLE tasks ADD COLUMN role TEXT NOT NULL DEFAULT ''"],
    ["tags_json", "ALTER TABLE tasks ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]'"],
    ["last_owner", "ALTER TABLE tasks ADD COLUMN last_owner TEXT"],
    ["last_owner_verified", "ALTER TABLE tasks ADD COLUMN last_owner_verified INTEGER NOT NULL DEFAULT 0 CHECK(last_owner_verified IN (0, 1))"],
    ["candidate_json", "ALTER TABLE tasks ADD COLUMN candidate_json TEXT"],
  ]],
  ["turns", [
    ["failure_class", "ALTER TABLE turns ADD COLUMN failure_class TEXT"],
    ["progress_made", "ALTER TABLE turns ADD COLUMN progress_made INTEGER NOT NULL DEFAULT 1"],
    ["runaway_state_json", "ALTER TABLE turns ADD COLUMN runaway_state_json TEXT"],
    ["worktree_path", "ALTER TABLE turns ADD COLUMN worktree_path TEXT"],
  ]],
  ["verifier_gates", [
    ["kind", "ALTER TABLE verifier_gates ADD COLUMN kind TEXT NOT NULL DEFAULT 'automated'"],
    ["task_id", "ALTER TABLE verifier_gates ADD COLUMN task_id TEXT"],
    ["require_independent_reviewer", "ALTER TABLE verifier_gates ADD COLUMN require_independent_reviewer INTEGER NOT NULL DEFAULT 0"],
  ]],
  ["verifier_results", [
    ["decision", "ALTER TABLE verifier_results ADD COLUMN decision TEXT"],
    ["actor", "ALTER TABLE verifier_results ADD COLUMN actor TEXT"],
    ["note", "ALTER TABLE verifier_results ADD COLUMN note TEXT"],
    ["effect_id", "ALTER TABLE verifier_results ADD COLUMN effect_id TEXT"],
    ["subject_sha", "ALTER TABLE verifier_results ADD COLUMN subject_sha TEXT"],
    ["artifact_refs_json", "ALTER TABLE verifier_results ADD COLUMN artifact_refs_json TEXT NOT NULL DEFAULT '[]'"],
  ]],
  ["auth_leases", [["issued_enforced", "ALTER TABLE auth_leases ADD COLUMN issued_enforced INTEGER NOT NULL DEFAULT 0 CHECK(issued_enforced IN (0, 1))"]]],
  ["idempotency_receipts", [["binding_json", "ALTER TABLE idempotency_receipts ADD COLUMN binding_json TEXT"]]],
];

const LEGACY_V1_CORE_TABLES = [
  "goals", "tasks", "task_deps", "leases", "turns", "ledger_events",
  "budgets", "budget_entries", "verifier_gates", "verifier_results", "idempotency_receipts",
] as const;

/** Preflights PRAGMA user_version and rejects future, unrecognized, or structurally inconsistent databases before any mutation. */
export function assertSupportedSchemaVersion(db: DatabaseSync): number {
  const current = Number((db.prepare("PRAGMA user_version;").get() as { user_version?: unknown } | undefined)?.user_version ?? 0);
  if (!Number.isSafeInteger(current) || current < 0 || current > SCHEMA_VERSION) {
    throw new Error(`Unsupported database schema user_version ${current} (max supported: ${SCHEMA_VERSION})`);
  }
  const objects = db.prepare("SELECT type, name FROM sqlite_master WHERE lower(substr(name, 1, 7)) <> 'sqlite_'").all() as unknown as Array<{ type: string; name: string }>;
  if (objects.length === 0) {
    if (current > 0) throw new Error(`Inconsistent database schema: user_version=${current} on empty database`);
    return 0;
  }
  const tableNames = objects.filter((o) => o.type === "table").map((o) => o.name);
  const tableSet = new Set(tableNames);
  if (
    tableNames.length === 0 ||
    !LEGACY_V1_CORE_TABLES.every((t) => tableSet.has(t)) ||
    tableNames.some((t) => !SCHEMA_TABLE_SET.has(t))
  ) {
    throw new Error("Refusing to open unrecognized non-empty database");
  }
  if (current === SCHEMA_VERSION) {
    if (!SCHEMA_TABLES.every((t) => tableSet.has(t))) {
      throw new Error(`Inconsistent database schema: user_version=${current} but only ${tableSet.size}/${SCHEMA_TABLES.length} tables present`);
    }
    for (const [table, columns] of COLUMN_MIGRATIONS) {
      const existing = new Set((db.prepare(`PRAGMA table_info(${table})`).all() as unknown as Array<{ name: string }>).map((r) => r.name));
      for (const [colName] of columns) {
        if (!existing.has(colName)) {
          throw new Error(`Inconsistent database schema: user_version=${current} missing column ${table}.${colName}`);
        }
      }
    }
  }
  return current;
}

function runSchemaTx(db: DatabaseSync, fn: () => void): void {
  if (db.isTransaction) {
    db.exec("SAVEPOINT sp_schema_migration;");
    try { fn(); db.exec("RELEASE sp_schema_migration;"); } catch (err) {
      try { db.exec("ROLLBACK TO sp_schema_migration;"); db.exec("RELEASE sp_schema_migration;"); } catch { /* ignore */ }
      throw err;
    }
    return;
  }
  db.exec("BEGIN IMMEDIATE;");
  try { fn(); db.exec("COMMIT;"); } catch (err) {
    try { if (db.isOpen && db.isTransaction) db.exec("ROLLBACK;"); } catch { /* ignore */ }
    throw err;
  }
}

function applyMigrationsInTx(db: DatabaseSync): void {
  db.exec(BUDGET_RESERVATIONS_DDL);
  db.exec(BOARD_TABLES_DDL);
  db.exec(AUTH_LEASES_DDL);
  for (const [table, columns] of COLUMN_MIGRATIONS) {
    const infoRows = db.prepare(`PRAGMA table_info(${table})`).all() as unknown as Array<{ name: string }>;
    if (infoRows.length === 0) continue;
    const existing = new Set(infoRows.map((r) => r.name));
    for (const [colName, alterSql] of columns) if (!existing.has(colName)) db.exec(alterSql);
  }
  const hasTable = (name: string) => db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(name) !== undefined;
  if (hasTable("turns")) db.exec("UPDATE turns SET status = 'running' WHERE status = 'active';");
  if (hasTable("tasks")) {
    db.exec("UPDATE tasks SET last_owner = trim(owner) WHERE last_owner IS NULL AND owner IS NOT NULL AND trim(owner) != '';");
    if (hasTable("turns")) {
      db.exec("UPDATE tasks SET last_owner = (SELECT trim(t.agent_id) FROM turns t WHERE t.task_id = tasks.id AND t.agent_id IS NOT NULL AND trim(t.agent_id) != '' ORDER BY t.rowid DESC LIMIT 1) WHERE last_owner IS NULL;");
    }
    db.exec("UPDATE tasks SET status = 'failed', owner = NULL, lease_fencing_token = NULL, wait_spec_json = NULL, last_failure_class = COALESCE(last_failure_class, 'fatal'), version = version + 1 WHERE status = 'pending' AND attempt_count >= max_attempts;");
  }
  db.exec(`${V2_INDEXES_DDL}${V3_INDEXES_DDL}${V4_INDEXES_DDL}PRAGMA user_version = ${SCHEMA_VERSION};`);
}

/** Idempotently upgrades a v0.1..v0.4 database in-place to Schema v5 atomically without data loss. */
export function migrateSchema(db: DatabaseSync): void {
  if (assertSupportedSchemaVersion(db) === SCHEMA_VERSION) return;
  runSchemaTx(db, () => { applyMigrationsInTx(db); });
}

/** Idempotently initializes all 15 tables, v1..v4->v5 migrations, and secondary indexes atomically. */
export function initSchema(db: DatabaseSync): void {
  if (assertSupportedSchemaVersion(db) === SCHEMA_VERSION) return;
  runSchemaTx(db, () => { db.exec(SCHEMA_TABLES_DDL); applyMigrationsInTx(db); db.exec(SCHEMA_INDEXES_DDL); });
}
