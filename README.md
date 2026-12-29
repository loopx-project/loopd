# loopd

**English** · [简体中文](README.zh-CN.md) · `v0.5.1` · `Node.js >= 24.19.0` · `Go >= 1.24.0` · `SQLite WAL (Schema v5, 15 Tables)` · `9 Namespaces / 45 RPCs` · `0 Runtime Deps` · `Apache-2.0`

**Agent Delivery & Recovery Kernel**: Local control-plane daemon, static Go UDS CLI (`loopctl`), and fail-closed multi-worker supervisor (`loop-runner`) for durable, verifiable agent execution.

![loopd system architecture](assets/loopd-architecture.svg)

## Why `loopd` & Hard Invariants

Models can organize exploration, but they cannot self-grant authority, rewrite external Git reality, or certify their own delivery. `loopd` isolates authoritative delivery, budget, identity, and crash-recovery state behind one pre-compiled Node.js 24 daemon (`loopd/dist/`) and zero-dependency Go binaries over `AF_UNIX` (`0600`):

- **Single-writer WAL group commit & honest durability** — Mutations batch (`64-op / 2 ms`, per-op `SAVEPOINT`) through one writer actor while a `4x query_only` pool serves reads (`12,291 ops/s`, `0 SQLITE_BUSY`). Default `--sync normal` (`synchronous=NORMAL`) is crash-safe (`SIGKILL`); `--sync full` (`synchronous=FULL`) adds power-loss durability. Callers supply `effect_id`; the daemon computes SHA-256 of canonical JSON with keys sorted by UTF-16 code unit (`request_digest`; `.localeCompare()`, `O_EXCL`, `flock` CI-banned).
- **Monotonic fencing & atomic reclamation** — `lease.acquire` advances `fencing_token` per resource to block stale holders (including same-owner ABA reuse). Expired-lease replacement and `--sweep-interval-ms` share one atomic tx helper: cooperative exits release unused holds; `outcome_unknown` applies conservative expenditure debit.
- **Opt-in Candidate Delivery Barrier & Principal Binding (`v0.5`)** — Exploration needs zero ceremony. Opt-in delivery pins `{repo_id, base_sha, candidate_sha, artifact_digest, verifier_version}` (+ `integration_of`) on `task.complete` / `verify.*` / `goal.transition(verifying -> completed)`, so `V(B+A)=1` and `V(B+C)=1` never certify `V(B+A+C)`. `--auth-mode trusted_local` (default) serves same-UID collaborators; `--auth-mode enforce` requires a 64-hex `--admin-token`, top-level `auth_token` per NDJSON frame, principal binding, and `GATE_FAILED/SELF_REVIEW_FORBIDDEN`.
- **Fail-closed Go Runner (`v0.5.1`) & Frozen Board** — `loop-runner` runs turns in detached worktrees, writes private `refs/loopd/recovery/<K>` (`ZERO_OID` CAS; never mutates `loopd-work/*`), retains worktrees on preserve failure (`cleanup_allowed=false`), and streams `<artifact-dir>/sha256/<D>/{manifest.json,diff.patch}`. Reviewers stream Codex NDJSON and Claude JSON into unchanged strict `{"passed":bool}` parsing (requiring exit `0`) after end-to-end SHA-256 (`O_NOFOLLOW` on Linux) + `HEAD == SubjectSHA` checks. Linux uses a `PR_SET_CHILD_SUBREAPER` PG watchdog on single-PID `SIGKILL` (local PG/subreaper scope; non-Linux uses PG kill). Token metering charges `U = ceil(T/1000)` (`LOOPD_USAGE_FILE` for `cmd`, `meter=reserve_fallback` on missing/invalid usage, no silent overrun clipping). `board.*` is optional and frozen.

**Scope**: Node 24 daemon + static Go `loopctl`/`loop-runner`, 9 namespaces / 45 RPCs ([PROTOCOL.md](PROTOCOL.md)), oracle/proxy DST (`tests/dst/`), 0-token chaos (`tests/long_horizon/`), and `scripts/experiment_ratchet.mjs`.
**Non-Goals**: No GUI/Workbench, desktop app, chat bots, model SDKs, Meta Model/Bellman pruning, KV-cache offloading, remote consensus, Python bridges, or unexecuted formal-proof theater.

## Execution, Crash Recovery & Verification Flow

![loopd multi-worker execution and independent review flow](assets/loopd-workflow.svg)

## Quickstart

Prerequisites: **Runtime** Node.js `>= 24.19.0`; **source build** adds Go `>= 1.24.0`; **ratchet** uses system `python3` (stdlib only).

```bash
npm ci && make build

# 1. Start daemon (--auth-mode trusted_local, --sync normal; add --sync full for power-loss safety)
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite --sweep-interval-ms 5000 &

# 2. Create & activate goal, add builder tasks, independent verifier gate, and bound review task
export LOOPD_SOCKET=/tmp/loopd.sock
./bin/loopctl health
./bin/loopctl goal create --id g-demo --title "harden-wal-engine"
./bin/loopctl goal transition g-demo active
./bin/loopctl task add --id t-1 --goal g-demo --title "implement-fix" --role builder --tags backend
./bin/loopctl task add --id t-2 --goal g-demo --title "add-regression" --role builder --tags backend
./bin/loopctl verify register-gate --id gate-rev --goal g-demo --task-id t-1 --name "review-t1" --require-independent-reviewer
./bin/loopctl task add --id t-rev --goal g-demo --title "review-t1" --role reviewer --depends-on t-1 --payload '{"target_task_id":"t-1","gate_id":"gate-rev"}'

# 3. Run bounded builders & independent reviewer (default --adapter codex; or claude | cmd --cmd-template)
./bin/loop-runner --goal g-demo --workers 2 --max-tasks 2 --role-filter builder --repo .
./bin/loop-runner --goal g-demo --mode reviewer --gate-id gate-rev --role-filter reviewer --owner reviewer-1 --once --repo .
./bin/loopctl goal transition g-demo verifying && ./bin/loopctl goal transition g-demo completed

# 4. Run Go/kernel tests, DST, latency gate, ratchet & ABBA self-tests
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

**Layout**: `loopd/` (Schema v5 `storage/`, 8 `primitives/`, UDS `server/`) · `cmd/loopctl/` & `cmd/loop-runner/` (Go `>= 1.24.0`) · `tests/dst/` & `tests/long_horizon/` · `benchmarks/live_pareto/` · `assets/` · `scripts/`.

## Verified Scoreboard & Evidence Boundary

<!-- SCOREBOARD:START -->
> Microbenchmark (`2026-12-27`, Linux x64, 4 vCPU AMD EPYC 7K62, Node `v24.19.0`, Go `1.26.6`) via `node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate` (`PASS`). Baseline: frozen `loopx@09706894`.

| Surface / Tier | Samples / Ops | P50 | P95 | Throughput / Speedup vs `loopx@09706894` |
| --- | ---: | ---: | ---: | --- |
| Legacy `loopx@09706894` `--help` / `todo add` | 25 | `77.49 / 331.04 ms` | `84.86 / 353.13 ms` | `1.0x` baseline |
| **Go `loopctl` (All 4 UDS Commands)** | **100** | **`4.54 ms`** | **`4.94 ms`** | **`71.5x`** (`health` `3.58 ms`, all `< 15 ms`) |
| **Warm Persistent UDS (1,000 mixed)** | **1,000** | **`2.31 ms`** | **`2.53 ms`** | **`139.8x`** (`goal.get` P95 `0.32 ms`) |
| 16 / 32 / 64 Agents WAL (`20` ops/agent, `0` `BUSY`) | `320 / 640 / 1,280` | `3.55 / 4.00 / 5.14 ms` | `5.14 / 5.75 / 8.95 ms` | **`4,415` (`60.9x`) / `7,471` (`108.0x`) / `12,291 ops/s` (`173.1x`)** |

> **Verified (`v0.5.1`)**: `8,282 / 8,750` core LOC (`<= 12k` hard cap), `0` runtime deps; delivery/recovery invariants (worktree retention, fencing, anti-self-review, token metering) are verified by executable suites (`84` kernel unit, Go `-race`, `58` DSTs, `5` long-horizon, `45` ratchet, `14` bench neg controls, `4` blocking CI jobs + trailer DCO) plus runner-specific `v0.5.1` live re-verification. **Open (`v0.6`)**: the Week 4 `n=1` live A/B pilot received **CONDITIONAL PASS** (not unconditional PASS); microbenchmarks and `n=1` runs do not yet prove 18–72h multi-sample autonomy, raw token savings, or superiority over a hardened A+ control stack.
<!-- SCOREBOARD:END -->

## Roadmap (`v0.5.1 → v1.0`)

Full milestones, exit criteria, and deferred work: [ROADMAP.md](ROADMAP.md) · [简体中文路线图](ROADMAP.zh-CN.md).

| Release | Key Deliverables |
| --- | --- |
| **`v0.5` / `v0.5.1`** | *(Shipped)* **Agent Delivery & Recovery Kernel**: `--auth-mode enforce`, Candidate Delivery Barrier (`V(B+A+C)`), 5 kernel P1 fixes, P0 worktree retention, private `refs/loopd/recovery/<K>`, streaming Codex/Claude reviewer extraction, Linux subreaper PG watchdog, real token metering, 4 oracle/negative-control DST suites |
| **`v0.6`** | **18–72h Multi-Sample A/B & Private Verifier Contract**: multi-repo 18–72h A/B vs. hardened A+ Git+CI+SQL, external private verifier contract, bounded `context.project`, `SO_PEERCRED`/FD credential handoff, deferred P2 runner/daemon ergonomics |
| **`v0.7+`** | *(Gated on `v0.6` A/B)* `history-300` scaling stress, optional streaming/remote CAS mirror; Meta Model, Bellman pruning, remote consensus, and Go/Rust daemon rewrites remain deferred |
| **`v1.0`** | Frozen `PROTOCOL.md` v1 wire contract, cross-version SQLite migration matrix (`v1 → vN`), black-box `loopd-conformance` suite |

## Documentation & License

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.md](ROADMAP.md) ([中文](ROADMAP.zh-CN.md)) · [AGENTS.md](AGENTS.md) · [CONTEXT.md](CONTEXT.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE) (Apache-2.0)
