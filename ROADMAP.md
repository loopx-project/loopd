# loopd Roadmap

**English** · [简体中文](ROADMAP.zh-CN.md)

`loopd` is a single-runtime Node.js 24 + Go control-plane daemon (`AF_UNIX 0600`, single-writer SQLite WAL, zero runtime dependencies) governed by `.github/ratchet.json`. The kernel owns durable coordination state and hard execution invariants; adapters, meta-controllers, and transport bridges evolve outside `loopd/src/`.

This roadmap synthesizes operational findings from long-horizon agent harnesses — LoopX's five durability/isolation lessons, Botiverse Raft v1.45, Google Antigravity `/swarm`, Tencent `agent-harness`/WorkBuddy, MiniMax Code (`arXiv:2612.13801`), Claude Code, Codex, Meta `mini-swarm` — together with live `v0.4` multi-worker dogfooding.

---

## Shipped Baseline (`v0.1`–`v0.4`, Live on `main`)

| Release | Delivered Capabilities | Verified Baseline on `main` |
| --- | --- | --- |
| **`v0.1`** | Hard scope boundaries, Unix-manual docs, stdlib-only `scripts/ratchet_check.py` + `.github/ratchet.json` | Purged legacy GUI/Workbench/installers/skills/`.lean` theater |
| **`v0.2`** | Pre-compiled Node 24 daemon (`loopd/dist/`), static Go `loopctl`/`loop-runner`, single-writer SQLite WAL group commit (`64-op / 2 ms`, per-op `SAVEPOINT`), `4x query_only` read pool | `4.94 ms` CLI P95 (`71.5x`), `0.32 ms` warm `goal.get`, `12,291 ops/s` @ 64 agents (`0 SQLITE_BUSY`) |
| **`v0.3`** | State-Panel-First `board.*` (`if_channel_seq`, `body_cut`, `Park Blocked`, `@mention` watch, `│ ` gutter), seeded DST (`tests/dst/`), 0-token chaos (`tests/long_horizon/`), `benchmarks/live_pareto/`, legacy `loopx/` + Python purge | Zero `O_EXCL`/`flock`/`.localeCompare()` in `loopd/src/`, quiet ABBA harness (`scripts/perf/`) |
| **`v0.4`** | Schema v4 (`9` namespaces / `45` RPCs / `15` tables), built-in `--sweep-interval-ms` lease reaper, multi-worker `loop-runner --workers N` (`--role-filter`/`--tag-filter`, durable `loopd-work/*` branches, `artifact://sha256` bundles, `--mode reviewer`), `SELF_REVIEW_FORBIDDEN` + `subject_sha` freshness, `auth.{status,lease,revoke}`, board `visibility_filter`, 6-signal `RunawayGuard`, `scripts/experiment_ratchet.mjs`, ByteByteGo vector architecture/workflow diagrams | **`7,250` core LOC** (`loopd/src/`), `0` runtime deps, 5 required GitHub Actions checks + DCO on protected `main` |

---

## `v0.5` — Harness Ecosystem, OS Sandbox Hardening & Live Multi-Worker Pareto

**Theme**: Expand external runtime reach without bloating `loopd/src/`, close local privilege boundaries, and eliminate every friction point exposed during `v0.4` dogfooding.

- **First-class external adapters & standalone MCP bridge** *(strictly outside `loopd/src/`)*:
  - Add `--adapter agy` (Antigravity CLI with provider quota/capacity error taxonomy and nested-swarm guard), `--adapter mcode` (MiniMax Code, `arXiv:2612.13801`), and `--adapter dsh` in `cmd/loop-runner/`.
  - Ship an external standalone **MCP Bridge** projecting `loopd` UDS RPCs to MCP-speaking clients while keeping MCP framing and HTTP state completely out of the daemon.
- **OS-level isolation & local credential boundary hardening**:
  - Close the shared-UID UDS token gap via Linux `SO_PEERCRED` peer-PID/UID verification paired with `landlock`/`seccomp` worker confinement and macOS `seatbelt` profiles.
  - Pass short-lived `auth.lease` tokens to worker subprocesses over inherited file descriptors (never argv or inherited environment variables) and add Windows Job Object parity for `-pgid` zero-orphan termination.
- **Verification & `experiment_ratchet.mjs` hardening** *(from `v0.4` live dogfooding)*:
  - Enforce a pre-closeout **`provider_revision` drift guard** on `verify` and `task.complete`, rejecting stale verdicts when upstream repository, spec, or registry revisions changed mid-turn.
  - Separate **audit gates vs. promotion gates** in `scripts/experiment_ratchet.mjs` so reverted candidate rounds record immutable audit trails without shadowing `verify.evaluate --expected-subject-sha <best_sha>` on the promoted frontier.
  - Upgrade `benchmarks/live_pareto/` to drive compiled Go `bin/loop-runner --workers N --board` end-to-end and add a raw-HTTP-body **KV-Cache prefix stability gate** verifying byte-identical system/tool prefixes across turns.

*Exit criteria*: All new adapters pass DST contract tests; `SO_PEERCRED` + FD token handoff verified against adversarial local-process tests; live Pareto confirms zero KV-prefix drift; `loopd/src/ <= 9,000` LOC.

---

## `v0.6` — Long-Horizon Context Economics, Attention Budgeting & Pluggable Meta-Control

**Theme**: Solve the two failure modes that follow multi-agent concurrency: token-bill explosion across multi-day runs and bidirectional human/agent attention overload.

- **Structured context projection (`Progressive + Delta`)**:
  - Add `context.project(since_seq, budget_bytes)` emitting deterministic delta frames across session restarts, targeting **`< 5%` per-turn delta tax** and **`> 90%` KV-Cache prefix hit rate** over 200h+ horizons.
  - Support optional out-of-kernel Programmatic Tool Calling (PTC) read-aggregation so multi-file/log inspections compact before entering model context.
- **Two-tier Owner + Ephemeral Worker ergonomics & attention budgeting**:
  - Native asymmetric model presets (`coordinator` vs. `worker` tiers in `loop-runner`) so planning/review and parallel execution pick independent cost/capability profiles.
  - Bounded per-agent WIP / **`FOCUS_LIMIT`** (eliminating the ~72% room focus-thrashing measured in unconstrained multi-room agents), **`channelUnmuteWindow`** (`[muted_from_seq, muted_through_seq]` catch-up skipping routine chatter while passing direct `@mention`s and assignments), and **`to_answer_list`** human-attention inbox projection on `board.snapshot`.
- **Pluggable external `governor` (meta-controller) & strictly offline RSI**:
  - Run policy allocation as an external `governor` sidecar over UDS implementing Stride **`Deepen / Switch / Verify`** decisions and proxy-yardstick distortion checks (**`Kendall τ_b`** between cheap proxy scores and ground-truth verifiers).
  - Enforce a **single-thread coherent deep-dive non-interference guardrail**: the governor never preempts an actively progressing single-thread workstream with synthetic task switches.
  - Keep recursive self-improvement (**RSI**) strictly **offline and read-only** (`mine -> refine -> human-approve` over sealed `artifact://sha256` and ledger traces; zero autonomous mutations to live prompts, hooks, or kernel hot paths).
- **Global provider `quota.cooldown` & self-healing holds (`every hold has an end`)**:
  - Shared-credential `quota.cooldown` using a single-flight **`DeliveryTrialBreaker`** so one hung turn cannot starve peer workers or trigger retry storms on rate-limited accounts.
  - Replace permanent silent parks with **`1h -> 24h` exponential self-healing probes** and bounded trial timeouts so every held task either recovers cleanly or surfaces to `waiting_human`.

*Exit criteria*: `< 5%` per-turn delta tax and `> 90%` KV-prefix hit rate in multi-restart replay; zero permanent dead-holds in 0-token long-horizon chaos; `governor` and RSI remain strictly outside `loopd/src/`.

---

## `v0.7` — Remote Worker Federation, Streaming Subscriptions & PR-Level Perf Gates

**Theme**: Allow remote worker pools to attach cleanly while preserving zero-ops SQLite WAL as the default single-host authority.

- **Zero-polling streaming & lightweight remote pools**:
  - Add persistent server-push streaming (**`SSE` with `Last-Event-ID`** or multi-frame UDS/mTLS tunnel) so remote/ECS `loop-runner` pools subscribe without polling loops and without introducing Kafka, Redis, RisingWave, or clustered Postgres.
  - Add a pluggable remote CAS mirror for `artifact://sha256/...` evidence bundles so remote reviewers verify builder diffs byte-for-byte while local SQLite WAL remains the sole state engine.
- **Scale stress & automated PR performance gates**:
  - Ship the **`history-300`** stress scenario (300+ historical turns/board entries verifying linear latency and bounded memory, catching quadratic scans before merge).
  - Automate `perf:full`-labeled PR quiet ABBA benchmark runs with V8 `--cpu-prof` artifact upload for regression bisection.

*Exit criteria*: Remote worker reconnect replays zero missed events via `Last-Event-ID`; `history-300` linear-scaling gate passes; `perf:full` ABBA CI produces reproducible diff reports.

---

## `v1.0` — Wire Protocol Stability (`v1` Freeze), Conformance Suite & Runtime Portability

**Theme**: Freeze the contract so `loopd` outlives any single runtime implementation.

- **Frozen `PROTOCOL.md` v1 wire contract**:
  - Lock NDJSON RPC request/response schemas, error code taxonomy, and deterministic `effect_id` hashing under a formal backward-compatibility and deprecation policy.
  - Verify an automated cross-version SQLite schema migration matrix (`v1 -> vN`) inside `tests/dst/` with crash-mid-migration recovery tests.
- **Black-box `loopd-conformance` test suite**:
  - Extract a runtime-agnostic black-box conformance suite over `AF_UNIX` NDJSON + DST/Oracle invariants.
  - Enable drop-in alternative daemon implementations (such as a future single-binary Go or Rust port of `loopd`) to prove 100% behavioral parity without modifying `loopctl`, `loop-runner`, or external clients.

*Exit criteria*: Zero breaking wire changes across release candidates; 100% `loopd-conformance` pass against the reference Node 24 daemon and cross-version migration matrix.

---

## Permanent Budgets, Engineering Laws & Explicit Non-Goals

### Ratchet Ceilings (`v0.4` Active / Hard Caps)

| Surface | Active Ceiling / Hard Cap | Enforcement |
| --- | --- | --- |
| `loopd/src/` kernel | `<= 7,275` LOC (`HARD_KERNEL_CAP_LOC = 12,000`) | `max_loopd_core_loc` |
| `README.md` / `README.zh-CN.md` | `<= 10,240 B` / `<= 12,288 B` (`<= 200` lines each) | `max_readme_*`, `max_readme_zh_*` |
| `ROADMAP.md` / `ROADMAP.zh-CN.md` | `<= 16,384 B` / `<= 18,432 B` (`<= 260` lines each, dedicated monotonic gate) | `max_roadmap_*`, `max_roadmap_zh_*` |
| `AGENTS.md`, `CONTRIBUTING.md` | `< 4 KB` each | Review discipline |
| Vector diagrams (`assets/*.svg`) | `<= 3` files, `<= 32 KiB` each (pure vector; banned elsewhere) | `allowed_svg_prefix`, `max_svg_*` |
| Legacy `loopx/`, `docs/`, `packages/`, `man/`, Python packaging | `0` files (permanently banned) | `forbidden_dirs`, `forbidden_files` |
| Total non-eval tracked repo | `<= 33,400` LOC / `<= 1,518,000 B` (`45k` LOC / `2.2 MiB` hard cap) | `max_total_loc`, `max_total_bytes` |
| Eval suites (`tests/long_horizon/`, `benchmarks/`) | `<= 1,649` LOC / `<= 114,478 B` (`5,000` LOC / `256 KiB` cap) | `max_eval_suite_*` |

### Four Non-Negotiable Engineering Laws

1. **Single Authoritative Runtime & Anti-Entropy** — Never reintroduce a dual-language runtime bridge or legacy directory. Ratchet ceilings in `.github/ratchet.json` never rise within a milestone and stay strictly under hard caps.
2. **Zero File Locks & Locale-Invariant Digests** — All mutations serialize through the SQLite WAL single-writer group-commit actor (`O_EXCL`, `flock`, `.ts-effect.lock` banned in `loopd/src/`). CAS digests use UTF-16 code-unit sort + SHA-256 (`.localeCompare()` banned).
3. **Live Verification Over Formal Theater** — Every bug fix begins with a reproducible failing trace in `tests/dst/` against the real SQLite WAL engine, live `loopd` UDS daemon, or compiled `loopctl`/`loop-runner` binaries.
4. **Blocking CI & Zero Bypass** — Every PR merges strictly via green blocking CI (`ci.yml` + `dco.yml`). `--admin` bypasses, skipped checks, and `runtime-main-*` / `desktop-main-*` tags are forbidden.

### Permanent Non-Goals (Never Entering `loopd`)

- **No UI or desktop shells**: No web dashboard, Workbench, Electron/Tauri app, OS installers, or self-updaters.
- **No chat bots or model SDKs in kernel**: No Lark/Feishu/Slack/WeCom connectors or vendor LLM SDK wrappers inside `loopd/src/`.
- **No heavy distributed infra or dual runtimes**: No mandatory Postgres/Redis/Kafka/RisingWave clusters, no Python/`pytest` bridges, no telemetry pings, and no unexecuted formal-proof theater.
