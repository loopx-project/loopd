# loopd Domain Language

`loopd` is a single-runtime control-plane daemon and static Go CLI (`loopctl`) for durable, multi-agent coordination over a local Unix Domain Socket (`0600`).

## Core Terms

- **Kernel primitives**: The six orthogonal state namespaces (`goal`, `task`, `lease`, `turn`, `budget`, `verify`) plus `system` administration specified in [PROTOCOL.md](PROTOCOL.md).
- **Single-writer WAL group commit**: One in-process writer actor serializes all mutations into batched SQLite WAL transactions (`journal_mode = WAL`, `synchronous = NORMAL`, per-op `SAVEPOINT` error isolation) while a dedicated `query_only` pool serves concurrent readers with zero external file locks.
- **Fencing token**: A strictly monotonic integer incremented on every granted `lease.acquire`, preventing stale lease holders from mutating or completing leased tasks.
- **Idempotency CAS (`effect_id`)**: A locale-invariant SHA-256 digest computed over UTF-16-sorted canonical keys so repeated `turn.settle` and `budget.spend` calls remain idempotent across OS locales and crash restarts.
