# loopd Roadmap

This document records the execution plan and permanent anti-entropy boundaries for `loopd`, a single-runtime Node.js 24 + Go control-plane daemon held strictly under **`<= 25,000` total LOC** (`~15k` actual) and **`<= 1 MiB`** tracked repository size.

## Execution Milestones

### Phase 1 — Hard Boundaries, Non-Goal Purge, and Ratchet CI
- Delete explicit non-goals (Workbench/UI, desktop and OS installers, workflow skills, presentation layers, and unexecuted standalone `.lean` formal theater).
- Replace sprawling docs with Unix systems manuals: `README.md` (`< 8 KB` authored / `<= 10 KB` ceiling), canonical `PROTOCOL.md`, `ROADMAP.md`, and compact `AGENTS.md` / `CONTRIBUTING.md` (`< 4 KB` each).
- Install `.github/workflows/ci.yml` and pure-stdlib `scripts/ratchet_check.py` + `.github/ratchet.json` enforcing non-increasing LOC and byte ceilings, zero tracked binaries/SVGs, zero forbidden paths, zero forbidden lock/locale primitives, and clean tag hygiene.

### Phase 2 — Single-Runtime Daemon, 6 Primitives, and `< 10 ms` Go `loopctl` CLI
- Ship pre-compiled Node.js 24 ESM `loopd` (`tsc` NodeNext -> `loopd/dist/`, zero runtime TypeScript stripping) over NDJSON/UDS (`0600`, safe stale-socket probe, pipelined concurrent sockets, graceful `SIGTERM`/`SIGINT` flush).
- Implement the 6 orthogonal kernel primitives (`goal`, `task`, `lease`, `turn`, `budget`, `verify`) plus `system` administration with zero external runtime npm dependencies.
- Ship static zero-dependency Go `loopctl` (`<= 15` top-level commands, `< 10 ms` cold start over UDS).

### Phase 3 — Single-Writer WAL Group Commit (Zero External File Locks)
- Replace `O_EXCL` 25 ms-poll lockfiles and `synchronous = FULL` serialization with an in-process single-writer actor batching concurrent writes into one `BEGIN IMMEDIATE ... COMMIT` transaction (`PRAGMA journal_mode = WAL`, `synchronous = NORMAL`, per-op `SAVEPOINT` error isolation).
- Serve read-only RPCs from a dedicated `query_only = ON` connection pool so readers never serialize behind write flushes.
- Enforce zero `O_EXCL`, zero `flock`, zero `.ts-effect.lock`, and zero `.localeCompare()` anywhere inside `loopd/src/`.

### Phase 4 — DST, Benchmarks, and Complete Legacy Purge (`< 1 MiB`)
- Consolidate all real-engine deterministic simulation and invariant suites into `tests/dst/` (seeded via `DST_SEED`):
  1. 16-agent virtual-clock lease/fencing race traces (`INV-9`).
  2. Real OS `SIGKILL` crash-restart WAL durability, stale-socket recovery, and idempotent replay.
  3. Multi-locale (`C`, `en_US.UTF-8`, `cs_CZ.UTF-8`) canonical SHA-256 CAS digests (`INV-4`) and `effect_ref` symmetry (`INV-5`).
  4. Concurrent multi-agent DAG cycle/dependency, bounded budget spend, fail-closed verifier gate interleavings, and black-box `loopctl` CLI contracts.
- Ship reproducible UDS latency & WAL contention benchmark and CI gate (`scripts/bench_loopd.mjs --ci-gate`, asserting Go `loopctl` UDS P95 `< 15 ms` and `0` `SQLITE_BUSY` errors) with optional `--legacy-repo` comparison.
- Physically purge all legacy `loopx/` code, Python/pytest harnesses, `docs/`, `packages/`, and `man/`, permanently banning them in `.github/ratchet.json` and locking pure Node 24 + Go CI (`4` blocking jobs, zero `setup-python` / zero `pytest`).

## Permanent Budget and Ceilings

| Surface | Ceiling | Enforcement |
| --- | --- | --- |
| `loopd/src/` | `<= 4,561` LOC (monotonically non-increasing) | `max_loopd_core_loc` ratchet |
| `README.md` | `< 8 KB` authored / `<= 10 KB` (`<= 200` lines) | `max_readme_bytes`, `max_readme_lines` |
| `AGENTS.md`, `CONTRIBUTING.md` | `< 4 KB` each | Review discipline |
| Legacy `loopx/`, `docs/`, `packages/`, `man/`, Python packaging | `0` files (permanently banned) | `forbidden_dirs` & `forbidden_files` |
| Total tracked repo bytes | **`<= 1 MiB` (`1,048,576` B)** | `max_total_bytes` ratchet |
| Total repository LOC | **`<= 25,000` LOC** (`~15k` actual) | `max_total_loc` ratchet (monotonically downward) |

## Four Non-Negotiable Engineering Laws

1. **Single Authoritative Runtime and Hard Anti-Entropy** — Never reintroduce a parallel runtime bridge, dual-language twin, or legacy directory. Ratchet ceilings in `.github/ratchet.json` only stay flat or move downward; they never move up.
2. **Zero External File Locks and Zero Locale-Dependent Digests** — All write serialization runs through SQLite WAL single-writer group commit (`O_EXCL`, `flock`, and `.ts-effect.lock` are banned in `loopd/src/`). All CAS digests use UTF-16 code-unit sorting + SHA-256 (`.localeCompare()` is banned in `loopd/src/`).
3. **Live Verification Over Formal Theater** — Unexecuted proof files and mock-only tests do not establish durability or concurrency safety. Every bug fix and invariant begins with a reproducible failing trace in `tests/dst/` against the real SQLite WAL engine, live `loopd` UDS daemon, or compiled `loopctl` binary.
4. **Hard Blocking CI and Zero Bypass Culture** — Every PR merges strictly through green blocking CI (`ci.yml` + `dco.yml`). `wait_for_ci=false`, `--admin` self-merge bypasses, and `runtime-main-*` / `desktop-main-*` snapshot tags are permanently prohibited.
