# loopd

**English** · [简体中文](README.zh-CN.md) · `Node.js >= 24.19.0` · `Go >= 1.24.0` · `SQLite WAL (Schema v5)` · `9 Namespaces / 45 RPCs` · `0 Runtime Deps` · `Apache-2.0`

**Agent Delivery & Recovery Kernel**: Unix-grade control-plane daemon, static Go UDS CLI (`loopctl`), and fault-hardened multi-worker harness supervisor (`loop-runner`) for durable, verifiable long-horizon agent execution.

![loopd system architecture](assets/loopd-architecture.svg)

## Why `loopd` & Hard Invariants

Models can organize their own exploration, but they cannot self-grant authority, change external Git reality, or certify their own delivery. `loopd` isolates authoritative delivery, budget, identity, and crash-recovery state behind one pre-compiled Node.js 24 daemon (`loopd/dist/`) and static zero-dependency Go binaries over `AF_UNIX` (`0600`):

- **Single-writer WAL group commit & honest durability** — Mutations batch (`64-op / 2 ms`, per-op `SAVEPOINT`) through one writer actor while a `4x query_only` pool serves concurrent reads (`12,291 ops/s`, `0 SQLITE_BUSY`). Default `--sync normal` (`PRAGMA synchronous=NORMAL`) is process-crash-safe (`SIGKILL`); opt-in `--sync full` (`PRAGMA synchronous=FULL`) adds power-loss durability. Callers supply `effect_id`; the daemon computes locale-invariant SHA-256 `request_digest` (`.localeCompare()`, `O_EXCL`, `flock` CI-banned).
- **Monotonic fencing & atomic crash reclamation** — `lease.acquire` advances `fencing_token` per resource to fence stale workers (including same-owner ABA reuse). Both expired-lease replacement and `--sweep-interval-ms` reclamation run one atomic tx helper: cooperative exits release unused holds while `outcome_unknown` applies conservative expenditure debit.
- **Opt-in Candidate Delivery Barrier & Principal Binding (`v0.5`)** — Exploratory tasks require zero ceremony. Opt-in delivery pins `{repo_id, base_sha, candidate_sha, artifact_digest, verifier_version}` (+ `integration_of`) on `task.complete` / `verify.*` / `goal.transition(verifying -> completed)`, ensuring `V(B+A)=1` and `V(B+C)=1` never certify `V(B+A+C)`. `--auth-mode trusted_local` (default) serves trusted same-UID collaborators; `--auth-mode enforce` requires a 64-hex `--admin-token`, enforces per-frame `auth_token` + principal binding + `GATE_FAILED/SELF_REVIEW_FORBIDDEN`.
- **Fail-closed Go Runner (`v0.5`) & Optional Board** — `loop-runner` isolates turns in detached worktrees with private `refs/loopd/recovery/<K>` refs (never overwriting shared `loopd-work/*` branches), retains worktrees on preserve failure (`cleanup_allowed=false`), streams `<artifact-dir>/sha256/<D>/{manifest.json,diff.patch}`, and requires SHA-256 + `HEAD == SubjectSHA` + strict single-JSON `{"passed":bool}` review verdicts. `board.*` is optional and frozen.

**Scope**: Pure Node 24 daemon + static Go `loopctl`/`loop-runner`, 9 namespaces / 45 RPCs ([PROTOCOL.md](PROTOCOL.md)), seeded/proxy/oracle DST (`tests/dst/`), 0-token chaos (`tests/long_horizon/`), and `scripts/experiment_ratchet.mjs`.
**Explicit Non-Goals**: No GUI/Workbench, desktop app, chat bots, model SDKs, Meta Model/Bellman pruning, KV-cache offloading, remote consensus, Python bridges, or unexecuted formal-proof theater.

## Execution, Crash Recovery & Verification Flow

![loopd multi-worker execution and independent review flow](assets/loopd-workflow.svg)

## Quickstart

Prerequisites: **Runtime** Node.js `>= 24.19.0`; **source build** adds Go `>= 1.24.0`; **ratchet** uses system `python3` (stdlib only).

```bash
npm ci && make build

# 1. Start daemon (--auth-mode trusted_local, --sync normal; add --sync full for power-loss safety)
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite --sweep-interval-ms 5000 &

# 2. Seed goal, builder tasks, independent verifier gate (verify.register_gate), and bound review task
export LOOPD_SOCKET=/tmp/loopd.sock
./bin/loopctl health
./bin/loopctl goal create --id g-demo --title "harden-wal-engine" --status active
./bin/loopctl task add --id t-1 --goal g-demo --title "implement-fix" --role builder --tags backend
./bin/loopctl task add --id t-2 --goal g-demo --title "add-regression" --role builder --tags backend
./bin/loopctl verify register-gate --id gate-rev --goal g-demo --task-id t-1 --name "review-t1" --require-independent-reviewer
./bin/loopctl task add --id t-rev --goal g-demo --title "review-t1" --role reviewer --depends-on t-1 --payload '{"target_task_id":"t-1","gate_id":"gate-rev"}'

# 3. Run bounded builders, independent reviewer (--once), and close the goal
./bin/loop-runner --goal g-demo --workers 2 --max-tasks 2 --role-filter builder --repo .
./bin/loop-runner --goal g-demo --mode reviewer --gate-id gate-rev --role-filter reviewer --owner reviewer-1 --once --repo .
./bin/loopctl goal transition g-demo verifying && ./bin/loopctl goal transition g-demo completed

# 4. Run unit tests, DST, latency gate, ratchet & ABBA self-tests
./bin/loopctl shutdown
make test dst bench ratchet
node --no-warnings scripts/experiment_ratchet.mjs --self-test
```

## Kernel Primitives (9 Namespaces · 45 RPCs · Schema v5)

| Namespace | Methods | Responsibility |
| --- | --- | --- |
| `system` | `health`, `stats`, `shutdown` | Liveness (`schema_version: 5`, `auth_mode`, `synchronous`), WAL/sweep stats, clean drain |
| `goal` | `create`, `get`, `list`, `transition` | 9-state CAS FSM, `active`-only admission, atomic delivery completion barrier |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue` | Acyclic DAG, `candidate` manifest, atomic claimed-exit closure, historical `last_owner` |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | Monotonic `fencing_token`, unified expired-lease reclamation, `CLAIM_ACTIVE` guard |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger`, `watch` | `effect_id` + `request_digest` CAS, `worktree_path`, `RunawayGuard`, `late_outcome` |
| `budget` | `configure`, `admit`, `spend`, `void`, `release`, `status` | Concurrent `reserved_units`, running-turn admission check, conservative unknown debit |
| `verify` | `register_gate`, `record_result`, `decide_human`, `list_results`, `evaluate` | `spec.delivery` task/integration gates, `rowid DESC` latest, `SELF_REVIEW_FORBIDDEN` |
| `board` | `register`, `post`, `read`, `watch`, `snapshot` | *(Optional / frozen)* State-panel bus, `if_channel_seq`, `visibility_filter`, `@mention` |
| `auth` | `status`, `lease`, `revoke` | SHA-256-hashed CSPRNG leases, monotonic `generation`, `--auth-mode enforce` scopes |

**Layout**: `loopd/` (Schema v5 `storage/`, 8 `primitives/`, UDS `server/`) · `cmd/loopctl/` & `cmd/loop-runner/` (Go `1.24+`) · `tests/dst/` & `tests/long_horizon/` · `benchmarks/live_pareto/` · `assets/` · `scripts/`.

## Verified Scoreboard

<!-- SCOREBOARD:START -->
> Verified live (`2026-12-27`, Linux x64, 4 vCPU AMD EPYC 7K62, Node `v24.19.0`, Go `1.26.6`) via `node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate` (`PASS`; microbenchmark, not 72h autonomy). Baseline: frozen `loopx@09706894`.

### CLI Cold-Start & Warm UDS Latency (25 cold runs/cmd; 1,000 warm UDS RPCs)

| Surface / Command | Runs | P50 | P95 | P99 | Speedup vs `loopx@09706894` |
| --- | ---: | ---: | ---: | ---: | --- |
| Legacy `loopx@09706894` `--help` / `todo add` | 25 | `77.49 / 331.04 ms` | `84.86 / 353.13 ms` | `95.71 / 355.33 ms` | `1.0x` baseline |
| Go `loopctl health` / `lease acquire` (UDS) | 25 | `2.52 / 4.48 ms` | `3.58 / 4.73 ms` | `3.86 / 4.78 ms` | **`23.7x`** / **`74.7x`** |
| **Go `loopctl` (All UDS Commands)** | **100** | **`4.54 ms`** | **`4.94 ms`** | **`5.42 ms`** | **`71.5x`** (per-cmd & agg `< 15 ms`) |
| **Warm Persistent UDS (1,000 mixed)** | **1,000** | **`2.31 ms`** | **`2.53 ms`** | **`3.00 ms`** | **`139.8x`** (`goal.get` P95 `0.32 ms`) |

### Multi-Agent Concurrent Write Contention (20 ops/agent; Legacy `O_EXCL` vs `loopd` WAL)

| Agents (Ops) | Legacy `O_EXCL` (P95) | `loopd` WAL Group Commit (P50 / P95) | Avg / Max Batch | `SQLITE_BUSY` | Speedup |
| --- | ---: | ---: | ---: | ---: | --- |
| 16 (`320/320`) | `72.5 ops/s` (`819.06 ms`) | **`4,414.9 ops/s`** (`3.55 / 5.14 ms`) | `14.6 / 16` | **`0`** | **`60.9x`** |
| 32 (`640/640`) | `69.2 ops/s` (`1,876.53 ms`) | **`7,471.3 ops/s`** (`4.00 / 5.75 ms`) | `27.9 / 32` | **`0`** | **`108.0x`** |
| 64 (`1,280/1,280`) | `71.0 ops/s` (`4,420.40 ms`) | **`12,291.3 ops/s`** (`5.14 / 8.95 ms`) | `55.7 / 64` | **`0`** | **`173.1x`** |

> **Footprint (`v0.5`)**: `<= 8,750` core LOC (`<= 12k` hard cap), `0` runtime deps, `4` blocking CI jobs + trailer DCO · Ratchet **PASS** (`<= 42k` LOC, `<= 1.95 MB`, monotonic forbidden sets, bounded `assets/*.svg`).
<!-- SCOREBOARD:END -->

## Roadmap (`v0.5 → v1.0`)

Full milestones, exit criteria, and deferred work: [ROADMAP.md](ROADMAP.md) · [简体中文路线图](ROADMAP.zh-CN.md).

| Release | Key Deliverables |
| --- | --- |
| **`v0.5`** | **Agent Delivery & Recovery Kernel**: stop false success (P0 worktree retention, private recovery refs, end-to-end SHA-256 + strict verdict review), `--auth-mode enforce`, opt-in Candidate Delivery Barrier (`V(B+A+C)`), all 5 kernel P1 fixes, 4 oracle/negative-control DST suites |
| **`v0.6`** | **18–72h Live A/B Validation & Private Verifier Contract**: real two-harness multi-repo 18–72h A/B benchmark vs. plain Git+CI+SQL, external private verifier handoff contract, bounded `context.project` delta recovery, OS-level `SO_PEERCRED`/FD token handoff |
| **`v0.7+`** | *(Deferred pending real 18–72h A/B validation)* Scale stress (`history-300`), optional streaming/remote CAS mirror; Meta Model, Bellman auto-pruning, remote consensus, and Go/Rust daemon rewrites remain deferred until proven necessary |
| **`v1.0`** | Frozen `PROTOCOL.md` v1 wire contract, cross-version SQLite migration matrix (`v1 → vN`), black-box `loopd-conformance` suite |

## Documentation & License

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.md](ROADMAP.md) ([中文](ROADMAP.zh-CN.md)) · [AGENTS.md](AGENTS.md) · [CONTEXT.md](CONTEXT.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE) (Apache-2.0)
