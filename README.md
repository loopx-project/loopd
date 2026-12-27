# loopd

`loopd` is a pure Node.js 24 + Go control-plane daemon, static Unix Domain Socket CLI (`loopctl`), and multi-worker harness supervisor (`loop-runner`) for long-horizon agent workloads. Modeled after focused Unix daemons (`containerd`, `etcd`, `tailscaled`), it runs with zero Python runtime, zero external runtime dependencies, eight orthogonal kernel primitives plus `system` (`45` RPCs across `9` namespaces, Schema v4), and a single-writer SQLite WAL group-commit engine.

## Scope and Explicit Non-Goals

In scope:
- Pre-compiled Node.js 24 daemon (`loopd/src/` -> `loopd/dist/`) with zero runtime npm deps, plus static Go `cmd/loopctl/` and `cmd/loop-runner/` over NDJSON/UDS (`0600`).
- Eight orthogonal kernel primitives (`goal`, `task`, `lease`, `turn`, `budget`, `verify`, `board`, `auth`) plus `system` (`45` RPCs); see [PROTOCOL.md](PROTOCOL.md).
- Single-writer SQLite WAL group commit (`node:sqlite`, zero `O_EXCL`/`flock` lockfiles), dedicated `query_only` read pool, and built-in `--sweep-interval-ms` lease reaper.
- Deterministic simulation testing (`tests/dst/`), 0-token long-horizon chaos (`tests/long_horizon/`), and Best-So-Far optimization loops (`scripts/experiment_ratchet.mjs`).

Explicit non-goals:
- No GUI, web dashboard, Workbench, desktop app, OS/slash-command installers, self-updaters, or telemetry pings.
- No chat bots, Lark/Feishu/Slack integrations, model provider wrappers, Python/`pytest` harnesses, dual-runtime bridges, or unexecuted formal-proof theater.

## Architecture

```text
+-------------------------------+     NDJSON / UDS     +--------------------------------------------+
| loopctl / loop-runner (Go)    | <------------------> | loopd (pre-compiled Node 24 daemon)        |
| static, zero external deps    |  $LOOPD_SOCKET 0600  |  - 8 primitives + system RPCs (45 total)   |
| --workers N, loopd-work/*     |                      |  - Built-in --sweep-interval-ms reaper     |
+-------------------------------+                      |  - Single-Writer Actor + WAL Group Commit  |
                                                       |  - Dedicated Read-Only Pool (query_only)   |
                                                       +---------------------+----------------------+
                                                                             |
                                                                             v
                                                       +--------------------------------------------+
                                                       | SQLite WAL (node:sqlite, zero lockfiles)   |
                                                       | journal_mode=WAL, synchronous=NORMAL       |
                                                       +--------------------------------------------+
```

Enforced invariants:
- **Zero file locks & locale-invariant CAS**: No `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()` in `loopd/src/`; writes batch with per-op `SAVEPOINT` isolation and UTF-16-sorted SHA-256 `effect_id` digests.
- **Monotonic fencing & auto-reclamation**: Every `lease.acquire` advances `fencing_token`; built-in `--sweep-interval-ms` (default `5000`, `0` disables) automatically reclaims expired leases after worker `SIGKILL`.
- **Multi-worker preservation & verification integrity (`v0.4`)**: `loop-runner --workers N` routes by `--role-filter`/`--tag-filter`, preserves durable `loopd-work/*` branches and `artifact://sha256/...` bundles, and supports `--mode reviewer`. `verify.*` enforces anti-self-review (`SELF_REVIEW_FORBIDDEN`) and `expected_subject_sha` freshness.
- **State-Panel Board, Auth Fencing & RunawayGuard (`v0.4`)**: Targeted `@mention` `board.*` wakeups with server-side `visibility_filter` (`all|human|agent`), 3-RPC `auth.{status,lease,revoke}` monotonic `generation` fencing (SHA-256 hashes only), 6-signal `RunawayGuard` tripping `max_no_progress_turns`, and Best-So-Far `scripts/experiment_ratchet.mjs`.

## Quickstart

Prerequisites: Node.js `>= 24.21.0` and Go `>= 1.26` (system `python3` stdlib only for `scripts/ratchet_check.py`).

```bash
npm ci
make build
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite --sweep-interval-ms 5000 &
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl health
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl goal create --title "harden-wal-engine"
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl task add --goal <goal_id> --title "run-dst" --role builder --tags backend
LOOPD_SOCKET=/tmp/loopd.sock ./bin/loopctl shutdown
make test dst bench ratchet
node --no-warnings scripts/experiment_ratchet.mjs --self-test
```

## Kernel Primitives & Layout

| Namespace | Methods | Responsibility |
| --- | --- | --- |
| `system` | `health`, `stats`, `shutdown` | Liveness (`schema_version: 4`, `sweep_interval_ms`), WAL histograms, shutdown |
| `goal` | `create`, `get`, `list`, `transition` | Optimistic-CAS goal FSM, wait states, no-progress circuit breakers |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue` | Acyclic DAG, `role`/`tags` capability routing, backoff gates, failure taxonomy |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | Monotonic `fencing_token` leases, automatic & atomic expiry reclamation |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger`, `watch` | Idempotent `effect_id`, 6-signal `RunawayGuard`, `late_outcome`, `watch` |
| `budget` | `configure`, `admit`, `spend`, `void`, `release`, `status` | Concurrent `reserved_units` holds, atomic settle/release, single refund |
| `verify` | `register_gate`, `record_result`, `decide_human`, `list_results`, `evaluate` | Anti-self-review, `subject_sha` freshness, `artifact://sha256` refs, human gates |
| `board` | `register`, `post`, `read`, `watch`, `snapshot` | State-Panel board, channel CAS, `visibility_filter`, `body_cut`, targeted wake |
| `auth` | `status`, `lease`, `revoke` | Opaque CSPRNG leases (SHA-256 stored), monotonic `generation` fencing |

Layout: `loopd/` (Schema v4 `storage/`, 8 `primitives/`, UDS `server/`) · `cmd/loopctl/` & `cmd/loop-runner/` (Go) · `tests/dst/` & `tests/long_horizon/` · `benchmarks/live_pareto/` · `scripts/`.

## Scoreboard

<!-- SCOREBOARD:START -->
> Verified live (`2026-12-27`, Linux x64, 4 vCPU AMD EPYC 7K62, Node `v24.19.0`, Go `1.26.6`) via `node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate` (`PASS`, exit `0`). Legacy comparison rows use the frozen pre-purge `loopx@09706894` baseline on the same host.

### CLI Cold-Start & Warm UDS Latency (25 cold runs/cmd; 1,000 sequential warm UDS RPCs)

| Surface / Command | Runs | P50 | P95 | P99 | P95 Speedup vs `loopx@09706894` |
| --- | ---: | ---: | ---: | ---: | --- |
| Frozen `loopx@09706894` `--help` / `doctor --format json` | 25 | `77.49 / 243.53 ms` | `84.86 / 259.97 ms` | `95.71 / 264.95 ms` | `1.0x` (help baseline) |
| Frozen `loopx@09706894` `todo add` (stateful) | 25 | `331.04 ms` | `353.13 ms` | `355.33 ms` | `1.0x` (stateful baseline) |
| Go `loopctl health` (UDS) | 25 | `2.52 ms` | `3.58 ms` | `3.86 ms` | **`23.7x`** vs `--help` |
| Go `loopctl task add` / `goal create` (UDS) | 25 | `4.74 / 4.63 ms` | `5.42 / 4.90 ms` | `5.56 / 5.33 ms` | **`65.2x`** vs `todo add` |
| Go `loopctl lease acquire` (UDS) | 25 | `4.48 ms` | `4.73 ms` | `4.78 ms` | **`74.7x`** vs `todo add` |
| **Go `loopctl` (All UDS Commands)** | **100** | **`4.54 ms`** | **`4.94 ms`** | **`5.42 ms`** | **`71.5x`** (CI gate `< 15 ms`) |
| **Warm Persistent UDS (1,000 mixed)** | **1,000** | **`2.31 ms`** | **`2.53 ms`** | **`3.00 ms`** | **`139.8x`** (`goal.get` P95 `0.32 ms` = **`1,117.5x`**) |

### Multi-Agent Concurrent Write Contention (20 ops/agent; Frozen `loopx@09706894` `O_EXCL` vs `loopd` WAL)

| Agents (Ops) | Frozen `loopx@09706894` `O_EXCL` (P95) | `loopd` WAL Group Commit (P50 / P95) | Avg / Max Batch | `SQLITE_BUSY` | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16 (`320/320`) | `72.5 ops/s` (`819.06 ms`) | **`4,414.9 ops/s`** (`3.55 / 5.14 ms`) | `14.6 / 16` | **`0`** | **`60.9x`** |
| 32 (`640/640`) | `69.2 ops/s` (`1,876.53 ms`) | **`7,471.3 ops/s`** (`4.00 / 5.75 ms`) | `27.9 / 32` | **`0`** | **`108.0x`** |
| 64 (`1,280/1,280`) | `71.0 ops/s` (`4,420.40 ms`) | **`12,291.3 ops/s`** (`5.14 / 8.95 ms`) | `55.7 / 64` | **`0`** | **`173.1x`** |

### Footprint & Verification Gates (`v0.4` `loopd`)

| Metric / Gate | Verified Result |
| --- | --- |
| Runtime & CI stack | Pure Node 24 + Go (`0` runtime deps, `4` blocking CI jobs + DCO, zero `pytest`) |
| Hard Ratchet (`ratchet_check.py`) | **PASS** — `v0.4` caps: `12k` core LOC, `45k` non-eval LOC, `2.2 MiB` bytes, `0` banned paths/locks |
<!-- SCOREBOARD:END -->

## Documentation and License

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.md](ROADMAP.md) · [AGENTS.md](AGENTS.md) · [CONTEXT.md](CONTEXT.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE) (Apache-2.0)
