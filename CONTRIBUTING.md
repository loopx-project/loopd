# Contributing to loopd

Keep contributions small, deterministic, and aligned with the Unix daemon scope in [README.md](README.md), [PROTOCOL.md](PROTOCOL.md), and [ROADMAP.md](ROADMAP.md). Explicit non-goals (Workbench/UI, desktop installers, chat bots, Python runtime wrappers, dual-language bridges, and unexecuted formal theater) are not accepted.

## Prerequisites and Build

- **Node.js `>= 24.21.0`** (built-in `node:sqlite` and `node:crypto`; `package.json` has only `typescript` and `@types/node` devDeps)
- **Go `>= 1.22`** (stdlib only; zero external modules in `cmd/loopctl/`)
- **System `python3`** (stdlib only for `scripts/ratchet_check.py`; zero `pip` or third-party packages)

```bash
make build-loopd build-loopctl   # compiles loopd/dist/ and static bin/loopctl (both gitignored)
```

Never commit compiled binaries, `loopd/dist/`, `bin/`, or `.svg` assets.

## Bug Fixes and Anti-Entropy Policy

- **DST-first**: Reproduce every state, lease, budget, CLI, or durability bug with a deterministic failing test in `tests/dst/` (reproducible via `DST_SEED`) against the real SQLite WAL engine, live `loopd` UDS daemon, or compiled `loopctl` binary before fixing. Do not add unexecuted formal proof files or mock-only tests.
- **Monotonic ratchet ceilings**: Total tracked repository bytes must stay `<= 1 MiB` (`max_total_bytes: 1048576`) and forbidden legacy directories/files (`loopx/`, `packages/`, `docs/`, `man/`, `pyproject.toml`, etc.) may never return. Lower LOC ceilings via `python3 scripts/ratchet_check.py --update-ceilings`; raising ceilings is prohibited.
- **Zero forbidden primitives**: `loopd/src/` must never contain `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()`.

## Blocking CI and Merge Policy

Every PR must pass all required checks before merge:
- `.github/workflows/ci.yml`: `ratchet-gate`, `loopd-build-and-dst`, `loopctl-go`, and `latency-gate` (`node --no-warnings scripts/bench_loopd.mjs --ci-gate`, enforcing Go `loopctl` P95 `< 15 ms` and `0` `SQLITE_BUSY`).
- `.github/workflows/dco.yml`: `Sign-off` verifying `Signed-off-by` on every commit.

Strictly prohibited:
- `wait_for_ci=false` or skipping CI completion.
- `--admin` self-merge or any branch-protection bypass.
- Creating `runtime-main-*` or `desktop-main-*` tags.

## Local Verification Before Pushing

```bash
make build-loopd build-loopctl
make test-go
node --no-warnings --experimental-sqlite --experimental-strip-types --test loopd/test/*.test.ts tests/dst/*.test.ts
node --no-warnings scripts/bench_loopd.mjs --ci-gate
python3 scripts/ratchet_check.py
git diff --check
```

## Public/Private Boundaries, License, and DCO

- Keep `.local/`, `.loopd/`, `*.sock`, `*.sqlite*`, credentials, local absolute paths, and raw logs out of commits.
- Contributions are licensed under the [Apache License 2.0](LICENSE) and governed by the [Code of Conduct](CODE_OF_CONDUCT.md).
- Every commit MUST certify [DCO 1.1](DCO) using `git commit -s`:

```bash
git commit -s -m "feat: concise summary of change"
```
