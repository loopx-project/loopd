# Agent Instructions

`CLAUDE.md` imports this file (`@AGENTS.md`). Keep this document `< 4 KB`.

## Repository Map

- `loopd/` — Node.js 24 (`>= 24.19.0`) TypeScript **Agent Delivery & Recovery Kernel** daemon (`storage/`, 8 `primitives/` + `system` = `45` RPCs, Schema v5, UDS `server/`), compiled to gitignored `loopd/dist/`.
- `cmd/loopctl/` — Static zero-dependency Go (`>= 1.24.0`) UDS CLI (`--auth-token`), compiled to gitignored `bin/loopctl`.
- `cmd/loop-runner/` — Static Go (`>= 1.24.0`, 0 deps) multi-worker supervisor (`v0.5.1`: `--workers N`, `--task-timeout`, private `refs/loopd/recovery/*` refs, `artifact://sha256/<D>` bundles, streaming Codex/Claude reviewer extraction, Linux `PR_SET_CHILD_SUBREAPER` PG watchdog, real token metering / `LOOPD_USAGE_FILE`), built to gitignored `bin/loop-runner`.
- `tests/dst/` — Deterministic simulation, live `SIGKILL` crash-injection, oracle/negative-control, and black-box `loopctl`/`loop-runner` tests against the real engine.
- `tests/long_horizon/` — 0-token long-horizon chaos, crash-recovery, and runaway simulation harness.
- `benchmarks/live_pareto/` — Live Pareto observer proxy, case suite, and comparative evaluation runner.
- `scripts/` — `bench_loopd.mjs` (`--ci-gate`), `ratchet_check.py`, `experiment_ratchet.mjs` (ABBA loop), and `perf/` (ABBA report).
- Entry specs: [README.md](README.md), [PROTOCOL.md](PROTOCOL.md), [ROADMAP.md](ROADMAP.md), [CONTEXT.md](CONTEXT.md), [CONTRIBUTING.md](CONTRIBUTING.md).

## Blocking CI and Merge Rules (No Bypass)

- Every PR MUST pass all 4 blocking jobs in `.github/workflows/ci.yml` (`ratchet-gate`, `loopd-build-and-dst`, `loopctl-go`, `latency-gate`) and `.github/workflows/dco.yml` (`Sign-off`).
- **`wait_for_ci=false`**, **`--admin` self-merge / branch-protection bypasses**, and **`runtime-main-*` / `desktop-main-*` tags** are forbidden (tags mechanically blocked by `scripts/ratchet_check.py`).

## Engineering Invariants

1. **DST-first bug fixes, zero formal theater**: Never commit unexecuted proofs (e.g., `.lean` files). Every bug fix or state-machine change starts with a deterministic failing trace in `tests/dst/` against the real SQLite WAL engine, live `loopd` daemon, or compiled Go binaries.
2. **Hard anti-entropy ratchet & zero legacy resurgence**: `loopx/`, `packages/`, `docs/`, `man/`, `tests/control_plane/`, `tests/control_plane_ts/`, `tests/property_core/`, `pyproject.toml`, `setup.py`, `MANIFEST.in`, `tsconfig.control-plane.json`, and `sonar-project.properties` are permanently forbidden in `.github/ratchet.json` (monotonic forbidden sets). Never raise any `v0.5` ceiling within a milestone or exceed hard caps (`HARD_KERNEL_CAP_LOC = 12,000`, `HARD_TOTAL_CAP_LOC = 45,000`, `HARD_TOTAL_CAP_BYTES = 2,306,867 B` / `2.2 MiB`, `max_readme_*`), and never add a dual-language bridge.
3. **Storage, wire, and dependency hygiene**:
   - Zero `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()` inside `loopd/src/` and eval suites.
   - Zero external runtime dependencies in `loopd/`, `cmd/loopctl/`, and `cmd/loop-runner/` (only `typescript` and `@types/node` devDeps in `package.json`).
   - Zero committed binaries (`bin/`, `loopd/dist/`); `.svg` files are banned outside `assets/` (`assets/` allows at most 3 pure-vector SVGs, `<= 32 KiB` each, per `.github/ratchet.json`).
   - Respect non-goals: no GUI/Workbench, installers, chat bots, Python harnesses, or multi-language wrappers.

## Git, DCO, and Public/Private Hygiene

- Work in a clean `git worktree`; stage explicit pathspecs only (never `git add .`).
- Sign off every commit with `git commit -s` (`Signed-off-by:` required by trailer-parsed DCO).
- Never commit credentials, local absolute paths, raw logs, `.local/`, `.loopd/`, `*.sock`, or `*.sqlite*`.

## Pre-Push Local Checks

```bash
npm ci && make build test dst bench ratchet
node --no-warnings scripts/experiment_ratchet.mjs --self-test
git diff --check
```
