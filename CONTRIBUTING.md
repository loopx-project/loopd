# Contributing to loopd

Keep contributions small, deterministic, and aligned with the Unix kernel scope in [README.md](README.md), [PROTOCOL.md](PROTOCOL.md), and [ROADMAP.md](ROADMAP.md). Explicit non-goals (Workbench/UI, desktop installers, chat bots, Python runtime harnesses, dual-language bridges, and unexecuted formal theater) are not accepted.

## Prerequisites and Build

- **Node.js `>= 24.19.0`** (built-in `node:sqlite` and `node:crypto`; `package.json` has only `typescript` and `@types/node` devDeps)
- **Go `>= 1.24.0`** (stdlib only; zero external modules in `cmd/loopctl/` & `cmd/loop-runner/`)
- **System `python3`** (stdlib only for `scripts/ratchet_check.py`; zero third-party packages)

```bash
npm ci
make build   # compiles loopd/dist/, static bin/loopctl, and bin/loop-runner (all gitignored)
```

Never commit compiled binaries (`loopd/dist/`, `bin/`); `.svg` files are banned outside `assets/` (`assets/` allows at most 3 pure-vector SVGs, `<= 32 KiB` each).

## Bug Fixes and Anti-Entropy Policy

- **DST-first**: Reproduce every state, lease, budget, delivery, CLI, or runner bug with a deterministic failing test in `tests/dst/` (reproducible via `DST_SEED`) against the real SQLite WAL engine, live `loopd` daemon, or compiled Go binaries before fixing. Do not add unexecuted formal proof files or mock-only tests.
- **Monotonic ratchet ceilings**: Stay within `.github/ratchet.json` `v0.5` ceilings (`max_loopd_core_loc: 8,750` / `HARD_KERNEL_CAP_LOC = 12,000`, `max_total_loc: 42,000` / `45,000`, `max_total_bytes: 1,950,000` / `2.2 MiB`); forbidden legacy paths (`loopx/`, `packages/`, `docs/`, `man/`, `pyproject.toml`, etc.) may never return or be removed from forbidden sets. Lower ceilings via `python3 scripts/ratchet_check.py --update-ceilings`; raising ceilings within a milestone is prohibited.
- **Zero forbidden primitives**: `loopd/src/` and eval suites must never contain `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()`.

## Blocking CI and Merge Policy

Every PR must pass all required checks before merge:
- `.github/workflows/ci.yml`: `ratchet-gate`, `loopd-build-and-dst`, `loopctl-go`, and `latency-gate` (`bench_loopd.mjs --ci-gate`: per-cmd & aggregate P95 `< 15 ms`, `0` `SQLITE_BUSY`, frozen `16/32/64` tiers).
- `.github/workflows/dco.yml`: `Sign-off` verifying author-matched `Signed-off-by` trailers on every commit.
- **Strictly prohibited**: `wait_for_ci=false`, `--admin` self-merge / branch-protection bypasses, and `runtime-main-*` / `desktop-main-*` tags.

## Local Verification Before Pushing

```bash
npm ci && make build test dst bench ratchet
node --no-warnings --experimental-sqlite --experimental-strip-types --test tests/long_horizon/*.test.ts
node --no-warnings scripts/experiment_ratchet.mjs --self-test
git diff --check
```

## Public/Private Boundaries, License, and DCO

- Keep `.local/`, `.loopd/`, `*.sock`, `*.sqlite*`, credentials, local absolute paths, and raw logs out of commits.
- Contributions are licensed under the [Apache License 2.0](LICENSE) and governed by the [Code of Conduct](CODE_OF_CONDUCT.md).
- Every commit MUST certify [DCO 1.1](DCO) using `git commit -s -m "feat: concise summary of change"`.
