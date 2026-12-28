import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { describe, it } from "node:test";
import {
  SCHEMA_TABLES,
  WalEngine,
  canonicalDigest,
  canonicalJson,
  codePointCompare,
  initSchema,
  sha256Hex,
} from "../src/storage/index.ts";

function makeTempDir(prefix = "loopd-storage-test-"): string {
  return mkdtempSync(join(tmpdir(), prefix));
}

describe("loopd/storage WAL Group Commit Engine", () => {
  it("activates SQLite WAL + required PRAGMAs and initializes all 15 primitive tables", async () => {
    const dir = makeTempDir();
    const dbPath = join(dir, "nested", "loopd.sqlite");
    const engine = new WalEngine(dbPath, { readPoolSize: 4 });

    try {
      const stats = engine.stats();
      assert.equal(stats.walMode, "wal");
      assert.equal(stats.synchronous, "NORMAL");
      assert.equal(stats.readPoolSize, 4);
      assert.equal(stats.busyErrors, 0);
      assert.equal(stats.batchesCommitted, 0);
      assert.equal(stats.opsCommitted, 0);
      assert.equal(stats.opsFailed, 0);
      assert.equal(stats.avgBatchSize, 0);
      assert.equal(stats.maxBatchSize, 0);

      // Verify writer PRAGMAs directly via a write callback.
      const writerPragmas = await engine.enqueueWrite((db) => {
        const jm = db.prepare("PRAGMA journal_mode").get() as {
          journal_mode: string;
        };
        const sync = db.prepare("PRAGMA synchronous").get() as {
          synchronous: number;
        };
        const jsl = db.prepare("PRAGMA journal_size_limit").get() as {
          journal_size_limit: number;
        };
        const ts = db.prepare("PRAGMA temp_store").get() as {
          temp_store: number;
        };
        const bt = db.prepare("PRAGMA busy_timeout").get() as {
          timeout: number;
        };
        const fk = db.prepare("PRAGMA foreign_keys").get() as {
          foreign_keys: number;
        };
        // Verify initSchema is idempotent when invoked again.
        initSchema(db);
        return {
          journalMode: jm.journal_mode.toLowerCase(),
          synchronous: sync.synchronous,
          journalSizeLimit: jsl.journal_size_limit,
          tempStore: ts.temp_store,
          busyTimeout: bt.timeout,
          foreignKeys: fk.foreign_keys,
        };
      });

      assert.deepEqual(writerPragmas, {
        journalMode: "wal",
        synchronous: 1,
        journalSizeLimit: 67_108_864,
        tempStore: 2,
        busyTimeout: 5000,
        foreignKeys: 1,
      });

      // Verify all 12 tables exist and check expected column names.
      const expectedColumns: Record<string, string[]> = {
        goals: [
          "id",
          "title",
          "spec_json",
          "status",
          "version",
          "created_at_ms",
          "updated_at_ms",
          "wait_spec_json",
          "max_no_progress_turns",
          "no_progress_streak",
          "candidate_json",
        ],
        tasks: [
          "id",
          "goal_id",
          "title",
          "payload_json",
          "status",
          "owner",
          "lease_fencing_token",
          "superseded_by",
          "version",
          "created_at_ms",
          "updated_at_ms",
          "wait_spec_json",
          "attempt_count",
          "max_attempts",
          "not_before_ms",
          "last_failure_class",
          "role",
          "tags_json",
          "last_owner",
          "last_owner_verified",
          "candidate_json",
        ],
        task_deps: ["task_id", "depends_on_id"],
        leases: [
          "resource_key",
          "owner",
          "fencing_token",
          "expires_at_ms",
          "updated_at_ms",
        ],
        turns: [
          "id",
          "goal_id",
          "task_id",
          "agent_id",
          "status",
          "effect_id",
          "result_json",
          "started_at_ms",
          "settled_at_ms",
          "failure_class",
          "progress_made",
          "runaway_state_json",
          "worktree_path",
        ],
        ledger_events: [
          "seq",
          "goal_id",
          "turn_id",
          "kind",
          "payload_json",
          "digest",
          "created_at_ms",
        ],
        budgets: [
          "goal_id",
          "limit_units",
          "spent_units",
          "reserved_units",
          "updated_at_ms",
        ],
        budget_entries: [
          "effect_id",
          "goal_id",
          "turn_id",
          "todo_id",
          "replan_id",
          "effect_ref",
          "units",
          "kind",
          "request_digest",
          "voided",
          "created_at_ms",
        ],
        budget_reservations: [
          "effect_id",
          "goal_id",
          "turn_id",
          "units",
          "status",
          "request_digest",
          "created_at_ms",
          "resolved_at_ms",
        ],
        verifier_gates: [
          "id",
          "goal_id",
          "name",
          "required",
          "spec_json",
          "created_at_ms",
          "kind",
          "task_id",
          "require_independent_reviewer",
        ],
        verifier_results: [
          "id",
          "gate_id",
          "goal_id",
          "turn_id",
          "passed",
          "evidence_json",
          "created_at_ms",
          "decision",
          "actor",
          "note",
          "effect_id",
          "subject_sha",
          "artifact_refs_json",
        ],
        idempotency_receipts: [
          "effect_id",
          "request_digest",
          "response_json",
          "created_at_ms",
          "binding_json",
        ],
        board_members: [
          "goal_id",
          "agent_id",
          "role",
          "state",
          "channels_json",
          "parked_since_seq",
          "mentions_only",
          "last_read_seq",
          "last_post_seq",
          "updated_at_ms",
        ],
        board_messages: [
          "seq",
          "goal_id",
          "channel",
          "sender",
          "mentions_json",
          "kind",
          "refs_json",
          "artifacts_json",
          "visibility",
          "body",
          "effect_id",
          "created_at_ms",
        ],
        auth_leases: [
          "principal",
          "generation",
          "status",
          "scopes_json",
          "lease_token_sha256",
          "expires_at_ms",
          "updated_at_ms",
          "issued_enforced",
        ],
      };

      const tables = engine.read((db) => {
        const rows = db
          .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
          )
          .all() as Array<{ name: string }>;
        return rows.map((r) => r.name);
      });

      assert.deepEqual(
        tables,
        [...SCHEMA_TABLES].sort(codePointCompare),
      );

      for (const tableName of SCHEMA_TABLES) {
        const cols = engine.read((db) => {
          const rows = db
            .prepare(`PRAGMA table_info(${tableName})`)
            .all() as Array<{ name: string }>;
          return rows.map((r) => r.name);
        });
        assert.deepEqual(cols, expectedColumns[tableName]);
      }

      // Verify read-only pool connections enforce query_only = ON and reject writes.
      const roQueryOnly = engine.read((db) => {
        const row = db.prepare("PRAGMA query_only").get() as {
          query_only: number;
        };
        return row.query_only;
      });
      assert.equal(roQueryOnly, 1);

      assert.throws(() => {
        engine.read((db) => {
          db.prepare(
            "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
          ).run("ro-fail", "should fail", "{}", "draft", 1, 1, 1);
        });
      });
    } finally {
      await engine.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("batches 64 concurrent enqueueWrite calls into < 10 SQLite commits with avgBatchSize > 4", async () => {
    const dir = makeTempDir();
    const dbPath = join(dir, "batch64.sqlite");
    const engine = new WalEngine(dbPath, {
      maxBatchSize: 64,
      flushDelayMs: 2,
    });

    try {
      const now = Date.now();
      const writes = Array.from({ length: 64 }, (_, i) =>
        engine.enqueueWrite((db) => {
          const id = `goal-${String(i).padStart(3, "0")}`;
          db.prepare(
            "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
          ).run(id, `Goal ${i}`, "{}", "active", 1, now, now);
          return id;
        }),
      );

      const ids = await Promise.all(writes);
      assert.equal(ids.length, 64);
      assert.equal(ids[0], "goal-000");
      assert.equal(ids[63], "goal-063");

      const stats = engine.stats();
      assert.equal(stats.opsCommitted, 64);
      assert.equal(stats.opsFailed, 0);
      assert.equal(stats.busyErrors, 0);
      assert.equal(stats.queueDepth, 0);
      assert.ok(
        stats.batchesCommitted < 10,
        `expected batchesCommitted < 10, got ${stats.batchesCommitted}`,
      );
      assert.ok(
        stats.avgBatchSize > 4,
        `expected avgBatchSize > 4, got ${stats.avgBatchSize}`,
      );
      assert.equal(stats.batchesCommitted, 1);
      assert.equal(stats.avgBatchSize, 64);
      assert.equal(stats.maxBatchSize, 64);

      const count = engine.read((db) => {
        const row = db
          .prepare("SELECT COUNT(*) AS cnt FROM goals")
          .get() as { cnt: number };
        return row.cnt;
      });
      assert.equal(count, 64);

      // Burst > maxBatchSize (150 writes) should split into bounded batches <= 64.
      const burstWrites = Array.from({ length: 150 }, (_, i) =>
        engine.enqueueWrite((db) => {
          const id = `task-${String(i).padStart(3, "0")}`;
          db.prepare(
            "INSERT INTO tasks (id, goal_id, title, payload_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
          ).run(id, "goal-000", `Task ${i}`, "{}", "pending", 1, now, now);
          return id;
        }),
      );
      await Promise.all(burstWrites);

      const afterBurst = engine.stats();
      assert.equal(afterBurst.opsCommitted, 214);
      assert.equal(afterBurst.batchesCommitted, 4); // 64 + 64 + 64 + 22
      assert.equal(afterBurst.maxBatchSize, 64);
      assert.equal(afterBurst.busyErrors, 0);
    } finally {
      await engine.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("isolates failing writes via SAVEPOINT without rolling back 63 sibling writes", async () => {
    const dir = makeTempDir();
    const dbPath = join(dir, "savepoint.sqlite");
    const engine = new WalEngine(dbPath, {
      maxBatchSize: 64,
      flushDelayMs: 5,
    });

    try {
      const now = Date.now();
      // Case 1: 64 writes in a single batch where write #31 inserts a row and then throws a business error.
      const settled = await Promise.allSettled(
        Array.from({ length: 64 }, (_, i) =>
          engine.enqueueWrite((db) => {
            const id = `g-${i}`;
            db.prepare(
              "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
            ).run(id, `Title ${i}`, "{}", "draft", 1, now, now);

            if (i === 31) {
              throw new Error("BUSINESS_INVARIANT_VIOLATION");
            }
            return id;
          }),
        ),
      );

      let fulfilled = 0;
      let rejected = 0;
      for (let i = 0; i < settled.length; i++) {
        const result = settled[i]!;
        if (i === 31) {
          assert.equal(result.status, "rejected");
          assert.match(String(result.reason), /BUSINESS_INVARIANT_VIOLATION/);
          rejected += 1;
        } else {
          assert.equal(result.status, "fulfilled");
          assert.equal(result.value, `g-${i}`);
          fulfilled += 1;
        }
      }
      assert.equal(fulfilled, 63);
      assert.equal(rejected, 1);

      const stats = engine.stats();
      assert.equal(stats.batchesCommitted, 1);
      assert.equal(stats.opsCommitted, 63);
      assert.equal(stats.opsFailed, 1);
      assert.equal(stats.busyErrors, 0);

      // Verify all 63 siblings exist AND g-31's pre-throw INSERT was rolled back!
      const rows = engine.read((db) => {
        return db
          .prepare("SELECT id FROM goals ORDER BY id")
          .all() as Array<{ id: string }>;
      });
      assert.equal(rows.length, 63);
      assert.equal(
        rows.some((r) => r.id === "g-31"),
        false,
      );

      // Case 2: SQLite UNIQUE constraint violation inside a batch does not abort siblings.
      const constraintBatch = await Promise.allSettled([
        engine.enqueueWrite((db) => {
          db.prepare(
            "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
          ).run("g-0", "Duplicate PK", "{}", "draft", 1, now, now);
        }),
        engine.enqueueWrite((db) => {
          db.prepare(
            "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
          ).run("g-fresh", "Fresh sibling", "{}", "active", 1, now, now);
          return "ok";
        }),
      ]);
      assert.equal(constraintBatch[0]!.status, "rejected");
      assert.equal(constraintBatch[1]!.status, "fulfilled");
      assert.equal(constraintBatch[1]!.value, "ok");

      const fresh = engine.read((db) =>
        db.prepare("SELECT status FROM goals WHERE id = ?").get("g-fresh") as
          | { status: string }
          | undefined,
      );
      assert.equal(fresh?.status, "active");

      // Case 3: Batch where ALL ops fail rolls back cleanly and engine remains usable.
      const allFail = await Promise.allSettled([
        engine.enqueueWrite(() => {
          throw new Error("fail-a");
        }),
        engine.enqueueWrite(() => {
          throw new Error("fail-b");
        }),
      ]);
      assert.equal(allFail[0]!.status, "rejected");
      assert.equal(allFail[1]!.status, "rejected");

      const afterAllFail = await engine.enqueueWrite((db) => {
        db.prepare(
          "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ).run("g-after", "Healthy", "{}", "active", 1, now, now);
        return true;
      });
      assert.equal(afterAllFail, true);
    } finally {
      await engine.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("serves concurrent read() pool queries alongside active writes with zero BUSY errors", async () => {
    const dir = makeTempDir();
    const dbPath = join(dir, "readpool.sqlite");
    const engine = new WalEngine(dbPath, {
      readPoolSize: 4,
      maxBatchSize: 32,
      flushDelayMs: 2,
    });

    try {
      const now = Date.now();
      await engine.enqueueWrite((db) => {
        db.prepare(
          "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ).run("seed-goal", "Seed", "{}", "active", 1, now, now);
      });

      const writePromises: Array<Promise<number>> = [];
      let readSum = 0;

      for (let i = 0; i < 64; i++) {
        writePromises.push(
          engine.enqueueWrite((db) => {
            db.prepare(
              "INSERT INTO ledger_events (goal_id, turn_id, kind, payload_json, digest, created_at_ms) VALUES (?, ?, ?, ?, ?, ?)",
            ).run(
              "seed-goal",
              null,
              "tick",
              canonicalJson({ i }),
              canonicalDigest({ i }),
              now + i,
            );
            return i;
          }),
        );

        // Interleave multiple read-pool queries, including nested read() calls.
        for (let r = 0; r < 4; r++) {
          const cnt = engine.read((db) => {
            const inner = engine.read((db2) => {
              const row = db2
                .prepare("SELECT COUNT(*) AS cnt FROM goals")
                .get() as { cnt: number };
              return row.cnt;
            });
            const row = db
              .prepare("SELECT COUNT(*) AS cnt FROM ledger_events")
              .get() as { cnt: number };
            return inner + row.cnt;
          });
          assert.ok(cnt >= 1);
          readSum += cnt;
        }
      }

      await Promise.all(writePromises);
      assert.ok(readSum > 0);

      const finalCount = engine.read((db) => {
        const row = db
          .prepare("SELECT COUNT(*) AS cnt FROM ledger_events")
          .get() as { cnt: number };
        return row.cnt;
      });
      assert.equal(finalCount, 64);

      const stats = engine.stats();
      assert.equal(stats.busyErrors, 0);
      assert.equal(stats.readPoolSize, 4);
      assert.ok(stats.totalReads >= 513); // 64*4*2 nested + finalCount
    } finally {
      await engine.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("flushes pending writes on close(), checkpoints WAL, and preserves 100% durability on reopen", async () => {
    const dir = makeTempDir();
    const dbPath = join(dir, "durable.sqlite");
    const now = Date.now();

    const engine1 = new WalEngine(dbPath, {
      flushDelayMs: 50, // Deliberately large delay so close() must drain un-flushed writes!
      maxBatchSize: 64,
    });

    const pendingWrites = [
      engine1.enqueueWrite((db) => {
        db.prepare(
          "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ).run("g1", "Ship v0.1", "{}", "active", 1, now, now);
        db.prepare(
          "INSERT INTO tasks (id, goal_id, title, payload_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        ).run("t1", "g1", "Root task", "{}", "completed", 1, now, now);
        db.prepare(
          "INSERT INTO tasks (id, goal_id, title, payload_json, status, owner, lease_fencing_token, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).run("t2", "g1", "Child task", "{}", "pending", "agent-a", 1, 1, now, now);
        db.prepare(
          "INSERT INTO task_deps (task_id, depends_on_id) VALUES (?, ?)",
        ).run("t2", "t1");
        db.prepare(
          "INSERT INTO leases (resource_key, owner, fencing_token, expires_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?)",
        ).run("task:t2", null, 3, 0, now);
        db.prepare(
          "INSERT INTO turns (id, goal_id, task_id, agent_id, status, effect_id, result_json, started_at_ms, settled_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).run("turn-1", "g1", "t1", "agent-a", "settled", "eff-turn-1", '{"ok":true}', now, now);
        db.prepare(
          "INSERT INTO ledger_events (goal_id, turn_id, kind, payload_json, digest, created_at_ms) VALUES (?, ?, ?, ?, ?, ?)",
        ).run("g1", "turn-1", "turn.settled", "{}", sha256Hex("{}"), now);
        db.prepare(
          "INSERT INTO budgets (goal_id, limit_units, spent_units, reserved_units, updated_at_ms) VALUES (?, ?, ?, ?, ?)",
        ).run("g1", 1000, 100, 0, now);
        db.prepare(
          "INSERT INTO budget_entries (effect_id, goal_id, turn_id, todo_id, replan_id, effect_ref, units, kind, request_digest, voided, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).run("eff-b1", "g1", "turn-1", "t1", null, "eff-b1", 100, "spend", sha256Hex("b1"), 0, now);
        db.prepare(
          "INSERT INTO budget_reservations (effect_id, goal_id, turn_id, units, status, request_digest, created_at_ms, resolved_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        ).run("eff-r1", "g1", "turn-1", 50, "active", sha256Hex("r1"), now, null);
        db.prepare(
          "INSERT INTO verifier_gates (id, goal_id, name, required, spec_json, created_at_ms) VALUES (?, ?, ?, ?, ?, ?)",
        ).run("gate-1", "g1", "tests", 1, "{}", now);
        db.prepare(
          "INSERT INTO verifier_results (id, gate_id, goal_id, turn_id, passed, evidence_json, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ).run("vr-1", "gate-1", "g1", "turn-1", 1, '{"pass":true}', now);
        db.prepare(
          "INSERT INTO idempotency_receipts (effect_id, request_digest, response_json, created_at_ms) VALUES (?, ?, ?, ?)",
        ).run("eff-turn-1", sha256Hex("turn-1"), '{"ok":true}', now);
        db.prepare(
          "INSERT INTO board_members (goal_id, agent_id, role, state, channels_json, parked_since_seq, mentions_only, last_read_seq, last_post_seq, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).run("g1", "agent-a", "worker", "working", '["main"]', null, 1, 0, 1, now);
        db.prepare(
          "INSERT INTO board_messages (goal_id, channel, sender, mentions_json, kind, refs_json, artifacts_json, visibility, body, effect_id, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ).run("g1", "main", "agent-a", '["all"]', "update", "[]", "[]", "public", "hello", "eff-msg-1", now);
        db.prepare(
          "INSERT INTO auth_leases (principal, generation, status, scopes_json, lease_token_sha256, expires_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ).run("agent-a", 1, "active", '["read"]', sha256Hex("tok-1"), now + 60_000, now);
        return "all-15-tables";
      }),
    ];

    // Close immediately without awaiting timer; close() must flush and checkpoint cleanly.
    await Promise.all([engine1.close(), engine1.close()]);
    const results = await Promise.all(pendingWrites);
    assert.deepEqual(results, ["all-15-tables"]);
    assert.equal(engine1.isClosed, true);

    // Closed engine rejects new writes and throws on reads.
    await assert.rejects(() => engine1.enqueueWrite(() => 1), /closed/i);
    assert.throws(() => engine1.read(() => 1), /closed/i);

    // Reopen fresh engine on the same SQLite file and verify integrity + every table's row.
    const engine2 = new WalEngine(dbPath);
    try {
      const integrity = engine2.read((db) => {
        const row = db.prepare("PRAGMA integrity_check").get() as {
          integrity_check: string;
        };
        return row.integrity_check;
      });
      assert.equal(integrity, "ok");

      for (const table of SCHEMA_TABLES) {
        const cnt = engine2.read((db) => {
          const row = db
            .prepare(`SELECT COUNT(*) AS cnt FROM ${table}`)
            .get() as { cnt: number };
          return row.cnt;
        });
        assert.ok(cnt >= 1, `expected persisted row in ${table}, got ${cnt}`);
      }

      // Verify explicit flush() commits immediately regardless of flushDelayMs.
      const p = engine2.enqueueWrite((db) => {
        db.prepare(
          "UPDATE budgets SET spent_units = spent_units + 50 WHERE goal_id = ?",
        ).run("g1");
        return 150;
      });
      await engine2.flush();
      assert.equal(await p, 150);

      const spent = engine2.read((db) => {
        const row = db
          .prepare("SELECT spent_units FROM budgets WHERE goal_id = ?")
          .get("g1") as { spent_units: number };
        return row.spent_units;
      });
      assert.equal(spent, 150);

      const cp = engine2.checkpoint("PASSIVE");
      assert.equal(cp.busy, 0);
    } finally {
      await engine2.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("supports :memory: mode seamlessly for unit testing", async () => {
    const engine = new WalEngine(":memory:", { flushDelayMs: 0 });
    try {
      const now = Date.now();
      await engine.enqueueWrite((db) => {
        db.prepare(
          "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ).run("mem-1", "In-memory", "{}", "draft", 1, now, now);
      });
      const row = engine.read((db) =>
        db.prepare("SELECT title FROM goals WHERE id = ?").get("mem-1") as
          | { title: string }
          | undefined,
      );
      assert.equal(row?.title, "In-memory");
    } finally {
      await engine.close();
    }
  });

  it("coalesces staggered timer arrivals within flushDelayMs and satisfies StorageBackend contract", async () => {
    const dir = makeTempDir();
    const dbPath = join(dir, "staggered.sqlite");
    const engine = new WalEngine(dbPath, {
      maxBatchSize: 64,
      flushDelayMs: 12,
    });

    // Compile-time check matching loopd/src/primitives StorageBackend contract.
    const backend: {
      enqueueWrite<T>(fn: (db: import("node:sqlite").DatabaseSync) => T): Promise<T>;
      read<T>(fn: (db: import("node:sqlite").DatabaseSync) => T): T;
      stats(): Record<string, unknown>;
    } = engine;

    try {
      const now = Date.now();
      const pending: Array<Promise<string>> = [];

      // Enqueue 32 writes staggered across 4 micro/timer turns within flushDelayMs.
      for (let wave = 0; wave < 4; wave++) {
        await new Promise((r) => setTimeout(r, 1));
        for (let j = 0; j < 8; j++) {
          const id = `stag-${wave}-${j}`;
          pending.push(
            backend.enqueueWrite((db) => {
              db.prepare(
                "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
              ).run(id, id, "{}", "active", 1, now, now);
              return id;
            }),
          );
        }
      }

      const ids = await Promise.all(pending);
      assert.equal(ids.length, 32);

      const stats = engine.stats();
      assert.equal(stats.opsCommitted, 32);
      assert.ok(
        stats.batchesCommitted < 10,
        `expected staggered batchesCommitted < 10, got ${stats.batchesCommitted}`,
      );
      assert.ok(
        stats.avgBatchSize > 4,
        `expected staggered avgBatchSize > 4, got ${stats.avgBatchSize}`,
      );
      assert.equal(stats.busyErrors, 0);
    } finally {
      await engine.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("records SQLITE_BUSY errors accurately when blocked by an external lock and recovers cleanly", async () => {
    const { DatabaseSync } = await import("node:sqlite");
    const dir = makeTempDir();
    const dbPath = join(dir, "busy.sqlite");
    const engine = new WalEngine(dbPath, {
      busyTimeoutMs: 25,
      flushDelayMs: 0,
    });
    const blocker = new DatabaseSync(dbPath, { timeout: 25 });

    try {
      blocker.exec("BEGIN EXCLUSIVE;");
      await assert.rejects(() =>
        engine.enqueueWrite((db) => {
          db.prepare(
            "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
          ).run("busy-g", "blocked", "{}", "draft", 1, 1, 1);
        }),
      );
      blocker.exec("ROLLBACK;");

      const afterBusy = engine.stats();
      assert.ok(
        afterBusy.busyErrors >= 1,
        `expected busyErrors >= 1, got ${afterBusy.busyErrors}`,
      );
      assert.equal(afterBusy.opsFailed, 1);

      // Engine remains completely healthy after lock release.
      await engine.enqueueWrite((db) => {
        db.prepare(
          "INSERT INTO goals (id, title, spec_json, status, version, created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        ).run("recovered-g", "ok", "{}", "active", 1, 2, 2);
      });
      const recovered = engine.read((db) =>
        db.prepare("SELECT status FROM goals WHERE id = ?").get("recovered-g") as
          | { status: string }
          | undefined,
      );
      assert.equal(recovered?.status, "active");
    } finally {
      if (blocker.isOpen) blocker.close();
      await engine.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("loopd/storage canonicalJson & codePointCompare (INV-4 locale invariance)", () => {
  it("orders keys strictly by UTF-16 code units and handles JSON edge cases", () => {
    // Punctuation, case, Czech 'ch', and Turkish dotted/dotless I.
    const keys = [
      "z",
      "a",
      "Z",
      "A",
      "ch",
      "h",
      "i",
      "I",
      "\u0130",
      "\u0131",
      "a_b",
      "a-b",
      "aB",
      "ab",
    ];
    const sorted = [...keys].sort(codePointCompare);
    for (let i = 1; i < sorted.length; i++) {
      assert.ok(
        sorted[i - 1]! < sorted[i]!,
        `expected strict code unit order: ${sorted[i - 1]} < ${sorted[i]}`,
      );
    }
    assert.equal(codePointCompare("same", "same"), 0);
    assert.equal(codePointCompare("A", "a"), -1);
    assert.equal(codePointCompare("a", "A"), 1);

    // Key insertion order invariance + undefined omission + array undefined -> null.
    const objA = {
      z: 1,
      a: [1, undefined, { b: 2, a: -0 }],
      ignored: undefined,
      ch: true,
      "a-b": null,
      a_b: Number.NaN,
    };
    const objB = {
      a_b: Number.POSITIVE_INFINITY,
      "a-b": null,
      ch: true,
      a: [1, null, { a: 0, b: 2 }],
      z: 1,
    };
    assert.equal(canonicalJson(objA), canonicalJson(objB));
    assert.equal(sha256Hex(canonicalJson(objA)), sha256Hex(canonicalJson(objB)));
    assert.equal(
      canonicalJson(objA),
      '{"a":[1,null,{"a":0,"b":2}],"a-b":null,"a_b":null,"ch":true,"z":1}',
    );
    assert.equal(canonicalJson(undefined), "null");
    assert.equal(canonicalJson(new Date(0)), '"1970-01-01T00:00:00.000Z"');

    // Circular structures & BigInt throw cleanly.
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    assert.throws(() => canonicalJson(cyclic), TypeError);
    assert.throws(() => canonicalJson(10n), TypeError);
  });

  it("produces byte-for-byte identical canonicalJson and SHA-256 digests across C, en_US, cs_CZ, and tr_TR locales", () => {
    const canonicalModulePath = resolve(
      import.meta.dirname,
      "../src/storage/canonical.ts",
    );
    const locales = ["C", "en_US.UTF-8", "cs_CZ.UTF-8", "tr_TR.UTF-8"];
    const script = `
      import { canonicalJson, sha256Hex } from ${JSON.stringify(canonicalModulePath)};
      const payload = {
        "ch": 1,
        "h": 2,
        "i": 3,
        "I": 4,
        "\\u0130": 5,
        "\\u0131": 6,
        "a-b": 7,
        "a_b": 8,
        "Z": 9,
        "a": 10,
        nested: [
          { "z-1": true, "z_1": false, "ch_key": "cz", "h_key": "cz" },
          { "\\u00e9": 1, "e": 2, "E": 3 }
        ]
      };
      const json = canonicalJson(payload);
      console.log(JSON.stringify({ json, digest: sha256Hex(json) }));
    `;

    const outputs = locales.map((locale) => {
      const res = spawnSync(
        process.execPath,
        ["--experimental-strip-types", "--input-type=module", "-e", script],
        {
          env: { ...process.env, LC_ALL: locale, LANG: locale },
          encoding: "utf8",
        },
      );
      assert.equal(
        res.status,
        0,
        `subprocess failed for locale ${locale}: ${res.stderr}`,
      );
      return JSON.parse(res.stdout.trim()) as { json: string; digest: string };
    });

    for (let i = 1; i < outputs.length; i++) {
      assert.equal(outputs[i]!.json, outputs[0]!.json);
      assert.equal(outputs[i]!.digest, outputs[0]!.digest);
    }
    assert.match(outputs[0]!.digest, /^[0-9a-f]{64}$/);
  });

  it("contains zero forbidden external file-lock or locale-comparison tokens in loopd/src/storage/", () => {
    const storageDir = resolve(import.meta.dirname, "../src/storage");
    const files = [
      "canonical.ts",
      "schema.ts",
      "wal_writer.ts",
      "read_pool.ts",
      "index.ts",
    ];
    const forbidden = [
      ["O", "EXCL"].join("_"),
      ["fl", "ock"].join(""),
      [".ts-effect", "lock"].join("."),
      ["withFile", "MutationLock"].join(""),
      ["locale", "Compare"].join(""),
    ];

    for (const file of files) {
      const text = readFileSync(join(storageDir, file), "utf8");
      for (const token of forbidden) {
        assert.equal(
          text.includes(token),
          false,
          `forbidden token ${token} found in ${file}`,
        );
      }
    }
  });
});
