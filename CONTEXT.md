# loopd Domain Language

`loopd` is a single-runtime control-plane daemon, static Go CLI (`loopctl`), and multi-worker harness supervisor (`loop-runner`) for durable, multi-agent coordination over a local Unix Domain Socket (`0600`).

## Core Terms

- **Kernel primitives**: Eight orthogonal state namespaces (`goal`, `task`, `lease`, `turn`, `budget`, `verify`, `board`, `auth`) plus `system` administration (`45` RPCs across `9` namespaces, Schema v4) specified in [PROTOCOL.md](PROTOCOL.md).
- **Single-writer WAL group commit**: One in-process writer actor serializes all mutations into batched SQLite WAL transactions (`journal_mode = WAL`, `synchronous = NORMAL`, per-op `SAVEPOINT` error isolation) while a dedicated `query_only` pool serves concurrent readers with zero external file locks.
- **Fencing token**: A strictly monotonic integer incremented on every granted `lease.acquire`, preventing stale lease holders from mutating or completing leased tasks; automatically reclaimed on expiry by the daemon's built-in `--sweep-interval-ms` timer.
- **Idempotency CAS (`effect_id`)**: A locale-invariant SHA-256 digest computed over UTF-16-sorted canonical keys so repeated `turn.settle`, `budget.admit`/`spend`, `verify.decide_human`, and `board.post` calls remain idempotent across OS locales and crash restarts.
- **State-Panel-First Agent Board (`board.*`)**: Structured roster projection, channel-scoped CAS (`if_channel_seq`), server-side `visibility_filter` (`all|human|agent`), targeted `@mention` wakeups, and `│ ` gutter anti-spoof framing.
- **Verification integrity & content-addressed artifacts**: Independent-reviewer enforcement (`SELF_REVIEW_FORBIDDEN`), commit-bound `subject_sha` / `expected_subject_sha` freshness checks, durable `loopd-work/*` branches, and `artifact://sha256/<64hex>` evidence bundles.
- **Credential lease fencing (`auth.*`)**: 3-RPC (`status`, `lease`, `revoke`) opaque CSPRNG lease minting storing only SHA-256 token hashes with monotonic `generation` fencing and zero plaintext secret echo.
- **6-Signal `RunawayGuard`**: Deterministic per-turn loop detector (`exact_action_repeat`, `exact_result_repeat`, `same_error_family`, `abab_action_cycle`, `polling_repeat`, `unchanged_progress_repeat`) wired into `turn.record_event` / `turn.settle` to trip `max_no_progress_turns` circuit breakers.
- **Best-So-Far experiment ratchet**: `scripts/experiment_ratchet.mjs` drives isolated worktree rounds with fail-closed verification, multi-sample median (+ optional ABBA) scoring, KEEP/REVERT branch promotion, and `< 1 KB` Frontier Summaries posted to `board.post`.
