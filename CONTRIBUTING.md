# Contributing to loopd

Keep contributions small, deterministic, and aligned with the Unix daemon scope in [README.md](README.md), [PROTOCOL.md](PROTOCOL.md), and [ROADMAP.md](ROADMAP.md). Explicit non-goals (Workbench/UI, desktop installers, chat bots, multi-language wrappers, and unexecuted formal theater) are not accepted.

## Prerequisites and Build

- **Node.js `>= 24.21.0`** (uses built-in `node:sqlite` and `node:crypto`)
- **Go `>= 1.22`** (stdlib only; zero external modules in `cmd/loopctl/`)
- **Python `>= 3.11`** (stdlib for `scripts/ratchet_check.py`; `pytest` for `tests/property_core/`)

```bash
npx tsc -p loopd/tsconfig.json                                           # compiles loopd/src -> loopd/dist/ (gitignored)
mkdir -p bin && (cd cmd/loopctl && go build -o ../../bin/loopctl .)      # builds static CLI into bin/ (gitignored)
```

Never commit compiled binaries, `loopd/dist/`, `bin/`, or `.svg` assets.

## Bug Fixes and Legacy Deletion Policy

- **DST/PBT-first**: Reproduce every state, lease, budget, or durability bug with a deterministic failing test in `tests/dst/` (reproducible via `DST_SEED`) or `tests/property_core/` against the real SQLite WAL engine or live `loopd` UDS daemon before fixing. Do not add unexecuted formal proof files or mock-only tests.
- **Net-negative legacy `loopx/` changes**: Changes touching `loopx/` must reduce total lines, retire superseded `.py`/`.ts` twins or RPC wrappers in the same commit, and lower `.github/ratchet.json` ceilings via `python3 scripts/ratchet_check.py --update-ceilings`. Raising ceilings is prohibited.
- **Zero forbidden primitives**: `loopd/src/` must never contain `O_EXCL`, `flock`, `.ts-effect.lock`, or `.localeCompare()`.

## Blocking CI and Merge Policy

Every PR must pass all required checks before merge:
- `.github/workflows/ci.yml`: `ratchet-gate`, `loopd-build-and-test`, `loopctl-go`, `core-property-tests`, and `latency-gate` (`node scripts/bench_loopd.mjs --ci-gate`, enforcing Go `loopctl` P95 `< 15 ms` and `0` `SQLITE_BUSY`).
- `.github/workflows/dco.yml`: `Sign-off` verifying `Signed-off-by` on every commit.

Strictly prohibited:
- `wait_for_ci=false` or skipping CI completion.
- `--admin` self-merge or any branch-protection bypass.
- Creating `runtime-main-*` or `desktop-main-*` tags.

## Local Verification Before Pushing

```bash
npx tsc -p loopd/tsconfig.json
node --experimental-strip-types --test loopd/test/*.test.ts tests/dst/*.test.ts
(cd cmd/loopctl && go vet ./... && go test -race ./...)
npx tsc -p tsconfig.control-plane.json --noEmit
python3 scripts/ratchet_check.py
git diff --check
```

## Public/Private Boundaries, License, and DCO

- Keep `.local/`, `.loopd/`, `.loopx/`, `*.sock`, `*.sqlite*`, credentials, local absolute paths, and raw logs out of commits.
- Contributions are licensed under the [Apache License 2.0](LICENSE) and governed by the [Code of Conduct](CODE_OF_CONDUCT.md).
- Every commit MUST certify [DCO 1.1](DCO) using `git commit -s`:

```bash
git commit -s -m "feat: concise summary of change"
```
