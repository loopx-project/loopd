# loopd Roadmap

This document locks the 4-week execution plan to transform `loopd` into a single-runtime, Unix-style agent control-plane daemon with a strict **`< 50,000` total LOC** final repository target.

## 4-Week Execution Plan

### Week 1 — Hard Boundaries, Non-Goal Purge, and Ratchet CI
- Archive and delete explicit non-goals (Workbench/UI, desktop and OS installers, workflow skills, presentation layers, and unexecuted standalone `.lean` formal theater).
- Replace marketing documentation with Unix systems manuals: `README.md` (`< 8 KB`, `< 180` lines), canonical `PROTOCOL.md`, `ROADMAP.md`, and tightened `AGENTS.md` / `CONTRIBUTING.md` (`< 4 KB` each).
- Install `.github/workflows/ci.yml` and pure-stdlib `scripts/ratchet_check.py` + `.github/ratchet.json` enforcing non-increasing LOC ceilings, zero tracked binaries/SVGs, zero non-goal paths, zero forbidden lock/locale primitives, and clean tag hygiene.

### Week 2 — Single-Runtime Daemon, 6 Primitives, and `< 10 ms` Go `loopctl` CLI
- Ship pre-compiled Node.js 24 ESM `loopd` (`tsc` NodeNext -> `loopd/dist/`, zero runtime TypeScript stripping) over NDJSON/UDS (`0600`, safe stale-socket probe, pipelined concurrent sockets, graceful `SIGTERM`/`SIGINT` flush).
- Implement the 6 orthogonal kernel primitives (`goal`, `task`, `lease`, `turn`, `budget`, `verify`) plus `system` administration in `< 1,800` LOC with zero external npm dependencies.
- Ship static zero-dependency Go `loopctl` (`<= 15` top-level commands, `< 10 ms` cold start over UDS).
- Retire legacy `.py`/`.ts` twins and dead RPC bridges inside `loopx/` with strictly net-negative LOC and downward-ratcheted ceilings.

### Week 3 — Single-Writer WAL Group Commit (Zero External File Locks)
- Replace legacy `O_EXCL` 25 ms-poll lockfiles and `synchronous = FULL` serialization with an in-process single-writer actor batching concurrent writes into one `BEGIN IMMEDIATE ... COMMIT` transaction (`PRAGMA journal_mode = WAL`, `synchronous = NORMAL`, per-op `SAVEPOINT` error isolation).
- Serve read-only RPCs from a dedicated `query_only = ON` connection pool so readers never serialize behind write flushes.
- Enforce zero `O_EXCL`, zero `flock`, zero `.ts-effect.lock`, and zero `.localeCompare()` anywhere inside `loopd/src/`.

### Week 4 — Deterministic Simulation Testing (DST), Benchmarks, and `v0.1.0`
- Ship 4 real-engine DST suites (`tests/dst/`, seeded via `DST_SEED`):
  1. 16-agent virtual-clock lease/fencing race traces (`INV-9`).
  2. Real OS `SIGKILL` crash-restart WAL durability, stale-socket recovery, and idempotent replay.
  3. Multi-locale (`C`, `en_US.UTF-8`, `cs_CZ.UTF-8`) canonical SHA-256 CAS digests (`INV-4`) and `effect_ref` symmetry for `todo_id` and `replan_id` (`INV-5`).
  4. Concurrent multi-agent DAG cycle/dependency, bounded budget spend, and fail-closed verifier gate interleavings.
- Ship reproducible head-to-head benchmark and CI latency gate (`scripts/bench_loopd.mjs --ci-gate`, asserting Go `loopctl` UDS P95 `< 15 ms` and `0` `SQLITE_BUSY` errors).
- Cut `v0.1.0` with all blocking CI gates green, live measured scoreboard committed, and legacy `loopx/` retirement advancing strictly downward toward `< 50,000` total LOC.

## LOC Budget and Convergence Target

| Surface | Target Ceiling | Enforcement |
| --- | --- | --- |
| `loopd/src/primitives/` | `< 1,800` LOC | Review + `max_loopd_core_loc` ratchet |
| `README.md` | `< 8 KB` authored / `<= 10 KB` post-scoreboard | `scripts/ratchet_check.py` |
| `AGENTS.md`, `CONTRIBUTING.md` | `< 4 KB` each | Review discipline |
| Legacy `loopx/` | Strictly net-negative every PR | `max_legacy_loopx_loc` ratchet |
| Total repository (post-convergence) | **`< 50,000` LOC** | `max_total_loc` ratchet (monotonically downward) |

## Four Non-Negotiable Engineering Laws

1. **Single Authoritative Runtime and Net-Negative Convergence** — Never introduce a parallel runtime bridge, dual-language twin, or indefinite Strangler-Fig fallback. Every retirement slice must delete more lines than it adds and ratchet `.github/ratchet.json` downward; ceilings never move up.
2. **Zero External File Locks and Zero Locale-Dependent Digests** — All write serialization runs through SQLite WAL single-writer group commit (`O_EXCL`, `flock`, and `.ts-effect.lock` are banned in `loopd/src/`). All CAS digests use UTF-16 code-unit sorting + SHA-256 (`.localeCompare()` is banned in canonical/digest paths).
3. **Live Verification Over Formal Theater** — Unexecuted proof files and mock-only tests do not establish durability or concurrency safety. Every bug fix and invariant begins with a reproducible failing DST or PBT trace against the real SQLite WAL engine or live `loopd` UDS process.
4. **Hard Blocking CI and Zero Bypass Culture** — Every PR merges strictly through green blocking CI (`ci.yml` + `dco.yml`). `wait_for_ci=false`, `--admin` self-merge bypasses, and `runtime-main-*` / `desktop-main-*` snapshot tags are permanently prohibited.
