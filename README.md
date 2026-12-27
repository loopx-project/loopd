# loopd

**English** · [简体中文](README.zh-CN.md) · `Node.js 24` · `Go 1.26` · `SQLite WAL (Schema v4)` · `9 Namespaces / 45 RPCs` · `0 Runtime Deps` · `Apache-2.0`

Focused Unix-grade control-plane daemon, static Go UDS CLI (`loopctl`), and multi-worker harness supervisor (`loop-runner`) for durable, long-horizon agent workloads.

![loopd v0.4 system architecture](assets/loopd-architecture.svg)

## Why `loopd` & Hard Invariants

Modeled after single-purpose Unix daemons (`containerd`, `etcd`, `tailscaled`), `loopd` isolates durable multi-agent state behind one pre-compiled Node.js 24 daemon (`loopd/dist/`) and static zero-dependency Go binaries over `AF_UNIX` (`0600`):

- **Single-writer WAL group commit, zero file locks** — Mutations batch (`64-op / 2 ms`, per-op `SAVEPOINT`) through one in-process writer actor while a `4x query_only` pool serves concurrent reads (`12,291 ops/s`, `0 SQLITE_BUSY`). `O_EXCL`, `flock`, `.ts-effect.lock`, and `.localeCompare()` are CI-banned in `loopd/src/`; idempotency keys use UTF-16-sorted SHA-256 `effect_id` digests.
- **Monotonic fencing & automatic crash reclamation** — Every `lease.acquire` advances `fencing_token` to fence stale workers. Built-in `--sweep-interval-ms` (default `5000`) automatically reclaims expired leases after worker `SIGKILL`, marking turns `outcome_unknown` and requeuing with backoff.
- **Multi-worker preservation & independent verification (`v0.4`)** — `loop-runner --workers N` routes tasks via `--role-filter` / `--tag-filter`, runs each worker in a detached `git worktree` with `-pgid` process-group cleanup, preserves durable `loopd-work/*` branches and `artifact://sha256/<64hex>` evidence bundles, and enforces `SELF_REVIEW_FORBIDDEN` + `expected_subject_sha` freshness on `--mode reviewer` and human gates.
- **State-Panel Board, Auth Fencing & `RunawayGuard` (`v0.4`)** — `board.*` delivers channel CAS (`if_channel_seq`), cursor-clamped `body_cut`, `Park Blocked`, server-side `visibility_filter` (`all|human|agent`), targeted `@mention` watch, and `│ ` anti-spoof gutters. `auth.{status,lease,revoke}` enforces opaque SHA-256-hashed leases with monotonic `generation`; a 6-signal `RunawayGuard` trips `max_no_progress_turns` before autonomous burn; `scripts/experiment_ratchet.mjs` drives fail-closed ABBA KEEP/REVERT rounds.

**Scope**: Pure Node 24 daemon + static Go `loopctl`/`loop-runner`, 8 primitives + `system` (`45` RPCs; [PROTOCOL.md](PROTOCOL.md)), seeded DST (`tests/dst/`), 0-token chaos (`tests/long_horizon/`), and `scripts/experiment_ratchet.mjs`.
**Explicit Non-Goals**: No GUI/Workbench, desktop app, chat bots (Lark/Slack), model provider wrappers, installers, Python/`pytest` bridges, telemetry, or unexecuted formal-proof theater.

## Execution, Crash Recovery & Verification Flow

![loopd multi-worker execution and independent review flow](assets/loopd-workflow.svg)

## Quickstart

Prerequisites: Node.js `>= 24.21.0`, Go `>= 1.26` (`python3` stdlib only for `scripts/ratchet_check.py`).

```bash
npm ci && make build

# 1. Start the single-runtime control-plane daemon with built-in lease reaper
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite --sweep-interval-ms 5000 &

# 2. Seed a goal and role-tagged task via static Go loopctl
export LOOPD_SOCKET=/tmp/loopd.sock
./bin/loopctl health
./bin/loopctl goal create --title "harden-wal-engine"
./bin/loopctl task add --goal <goal_id> --title "implement-fix" --role builder --tags backend

# 3. Run parallel worktree builders + an independent reviewer
./bin/loop-runner --goal <goal_id> --workers 2 --role-filter builder --board --repo .
./bin/loop-runner --goal <goal_id> --mode reviewer --gate-id <gate_id> --owner reviewer-1 --repo .

# 4. Verify unit tests, deterministic simulation (DST), perf gate & anti-entropy ratchet
./bin/loopctl shutdown
make test dst bench ratchet
node --no-warnings scripts/experiment_ratchet.mjs --self-test
```

## Kernel Primitives (9 Namespaces · 45 RPCs)

| Namespace | Methods | Responsibility |
| --- | --- | --- |
| `system` | `health`, `stats`, `shutdown` | Liveness (`schema_version: 4`, `sweep_interval_ms`), WAL histograms, clean drain |
| `goal` | `create`, `get`, `list`, `transition` | 9-state optimistic-CAS FSM, wait states, `max_no_progress_turns` circuit breaker |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue` | Acyclic DAG, `role`/`tags` routing, backoff gates, failure taxonomy |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | Monotonic `fencing_token` leases, automatic & atomic expiry reclamation |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger`, `watch` | Idempotent `effect_id` CAS, 6-signal `RunawayGuard`, `late_outcome`, `watch` |
| `budget` | `configure`, `admit`, `spend`, `void`, `release`, `status` | Concurrent `reserved_units` holds, atomic settle/release, single refund |
| `verify` | `register_gate`, `record_result`, `decide_human`, `list_results`, `evaluate` | `SELF_REVIEW_FORBIDDEN`, `subject_sha` freshness, `artifact://sha256`, human gates |
| `board` | `register`, `post`, `read`, `watch`, `snapshot` | State-Panel-First bus, `if_channel_seq`, `visibility_filter`, `body_cut`, `@mention` |
| `auth` | `status`, `lease`, `revoke` | Opaque CSPRNG leases (SHA-256 stored), monotonic `generation` fencing |

**Layout**: `loopd/` (Schema v4 `storage/`, 8 `primitives/`, UDS `server/`) · `cmd/loopctl/` & `cmd/loop-runner/` (Go) · `tests/dst/` & `tests/long_horizon/` · `benchmarks/live_pareto/` · `assets/` · `scripts/`.

## Verified Scoreboard

<!-- SCOREBOARD:START -->
> Verified live (`2026-12-27`, Linux x64, 4 vCPU AMD EPYC 7K62, Node `v24.19.0`, Go `1.26.6`) via `node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate` (`PASS`, exit `0`). Legacy baseline: frozen pre-purge `loopx@09706894` on the same host.

### CLI Cold-Start & Warm UDS Latency (25 cold runs/cmd; 1,000 warm UDS RPCs)

| Surface / Command | Runs | P50 | P95 | P99 | Speedup vs `loopx@09706894` |
| --- | ---: | ---: | ---: | ---: | --- |
| Legacy `loopx@09706894` `--help` / `todo add` | 25 | `77.49 / 331.04 ms` | `84.86 / 353.13 ms` | `95.71 / 355.33 ms` | `1.0x` baseline |
| Go `loopctl health` / `lease acquire` (UDS) | 25 | `2.52 / 4.48 ms` | `3.58 / 4.73 ms` | `3.86 / 4.78 ms` | **`23.7x`** / **`74.7x`** |
| **Go `loopctl` (All UDS Commands)** | **100** | **`4.54 ms`** | **`4.94 ms`** | **`5.42 ms`** | **`71.5x`** (CI gate `< 15 ms`) |
| **Warm Persistent UDS (1,000 mixed)** | **1,000** | **`2.31 ms`** | **`2.53 ms`** | **`3.00 ms`** | **`139.8x`** (`goal.get` P95 `0.32 ms`) |

### Multi-Agent Concurrent Write Contention (20 ops/agent; Legacy `O_EXCL` vs `loopd` WAL)

| Agents (Ops) | Legacy `O_EXCL` (P95) | `loopd` WAL Group Commit (P50 / P95) | Avg / Max Batch | `SQLITE_BUSY` | Speedup |
| --- | ---: | ---: | ---: | ---: | --- |
| 16 (`320/320`) | `72.5 ops/s` (`819.06 ms`) | **`4,414.9 ops/s`** (`3.55 / 5.14 ms`) | `14.6 / 16` | **`0`** | **`60.9x`** |
| 32 (`640/640`) | `69.2 ops/s` (`1,876.53 ms`) | **`7,471.3 ops/s`** (`4.00 / 5.75 ms`) | `27.9 / 32` | **`0`** | **`108.0x`** |
| 64 (`1,280/1,280`) | `71.0 ops/s` (`4,420.40 ms`) | **`12,291.3 ops/s`** (`5.14 / 8.95 ms`) | `55.7 / 64` | **`0`** | **`173.1x`** |

> **Footprint & Gates (`v0.4`)**: **`7,250` LOC** (`loopd/src/`), `0` runtime deps, `4` blocking CI jobs + DCO · Ratchet **PASS** (`<= 12k` core, `<= 45k` non-eval, `<= 2.2 MiB`, bounded `assets/*.svg`).
<!-- SCOREBOARD:END -->

## Roadmap (`v0.5 → v1.0`)

Full milestones, exit criteria, and permanent non-goals: [ROADMAP.md](ROADMAP.md) · [简体中文路线图](ROADMAP.zh-CN.md).

| Release | Key Deliverables |
| --- | --- |
| **`v0.5`** | External adapters (`agy`, `mcode`, `dsh`) + standalone MCP bridge, `SO_PEERCRED`/`landlock`/`seatbelt`/FD token handoff, `provider_revision` drift guard, audit vs. promotion gates in `experiment_ratchet.mjs`, live multi-worker Pareto + KV-Cache prefix gate |
| **`v0.6`** | `Progressive + Delta` `context.project` (`< 5%` delta tax, `> 90%` KV-Cache hit), PTC read-aggregation, `FOCUS_LIMIT`/`channelUnmuteWindow`/`to_answer_list`, external `governor` (Stride, `Kendall τ_b`, offline read-only RSI), `quota.cooldown` `DeliveryTrialBreaker` + `1h → 24h` self-healing |
| **`v0.7`** | Zero-polling `SSE` (`Last-Event-ID`) / UDS-mTLS remote worker pools, pluggable remote CAS mirror (`artifact://sha256`), `history-300` scaling stress & `perf:full` PR ABBA with `--cpu-prof` |
| **`v1.0`** | Frozen `PROTOCOL.md` v1 wire contract, cross-version SQLite migration matrix (`v1 → vN`), black-box `loopd-conformance` suite for drop-in Go/Rust daemon parity |

## Documentation & License

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.md](ROADMAP.md) ([中文](ROADMAP.zh-CN.md)) · [AGENTS.md](AGENTS.md) · [CONTEXT.md](CONTEXT.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE) (Apache-2.0)
