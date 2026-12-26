"""Retired transaction-bound shadow outbox drainer adapter.

SQLite is the single canonical authority; draining file-shadow outboxes and
spawning shadow_lock_host.py are retired.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from ...paths import effective_runtime_root
from .coordination_state_contract_generated import (
    LOCAL_AUTHORITY_SHADOW_COMMIT_ENTRY_RESULT_SCHEMA,
    LOCAL_AUTHORITY_SHADOW_READ_REQUEST_SCHEMA,
    LOCAL_AUTHORITY_SHADOW_READ_RESULT_SCHEMA,
)
from .local_authority_shadow_readback import (
    RETENTION_PRESSURE_BYTES,
    local_authority_shadow_status,
    read_local_authority_shadow,
)

INLINE_DRAIN_MAX_ENTRIES = 16
INLINE_DRAIN_BUDGET_SECONDS = 2.0
INLINE_DRAIN_LOCK_TIMEOUT_SECONDS = 0.25
SHADOW_DRAIN_SCHEMA = "loopx_shadow_drain_v0"
SHADOW_EXACT_DRAIN_SCHEMA = "loopx_shadow_drain_v1"


@dataclass
class DrainResult:
    """Typed outcome of one bounded drain pass."""

    goal_id: str
    outcome: str = "retired"
    config_enabled: bool = False
    delivered: int = 0
    replayed: int = 0
    reconciled: int = 0
    no_op: int = 0
    reseeded: int = 0
    reclaimed_residue: int = 0
    pending_after: int = 0
    prepared_only_after: int = 0
    in_flight_partitions: list[str] = field(default_factory=list)
    budget_exhausted: bool = False
    stopped_at: dict[str, Any] | None = None
    reason_code: str | None = "local_authority_shadow_retired"
    store_identity: str | None = None
    provider_revision: str | None = None
    last_cursor: str | None = None
    cursor_before: str | None = None
    cursor_after: str | None = None
    head_digest: str | None = None
    candidate_readback_verified: bool | None = None
    entries: list[dict[str, Any]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.outcome in {"drained", "nothing_pending"} and self.stopped_at is None

    @property
    def drained_count(self) -> int:
        return self.delivered + self.replayed + self.reconciled

    def to_payload(self) -> dict[str, Any]:
        return {**asdict(self), "ok": self.ok, "drained_count": self.drained_count}


def drain_local_authority_shadow_outbox(
    *,
    registry_path: Path,
    runtime_root: Path | None,
    goal_id: str,
    max_entries: int = INLINE_DRAIN_MAX_ENTRIES,
    budget_seconds: float = INLINE_DRAIN_BUDGET_SECONDS,
    lock_timeout_seconds: float = INLINE_DRAIN_LOCK_TIMEOUT_SECONDS,
) -> DrainResult:
    """File-shadow outbox draining is retired; return a typed retired outcome."""
    del registry_path, runtime_root, max_entries, budget_seconds, lock_timeout_seconds
    if not goal_id or goal_id in {".", ".."} or "/" in goal_id or "\\" in goal_id:
        return DrainResult(goal_id=goal_id, outcome="failed", reason_code="invalid_shadow_goal_id")
    return DrainResult(goal_id=goal_id, outcome="retired", reason_code="local_authority_shadow_retired")


__all__ = [
    "INLINE_DRAIN_BUDGET_SECONDS",
    "INLINE_DRAIN_LOCK_TIMEOUT_SECONDS",
    "INLINE_DRAIN_MAX_ENTRIES",
    "LOCAL_AUTHORITY_SHADOW_COMMIT_ENTRY_RESULT_SCHEMA",
    "LOCAL_AUTHORITY_SHADOW_READ_REQUEST_SCHEMA",
    "LOCAL_AUTHORITY_SHADOW_READ_RESULT_SCHEMA",
    "RETENTION_PRESSURE_BYTES",
    "DrainResult",
    "drain_local_authority_shadow_outbox",
    "effective_runtime_root",
    "local_authority_shadow_status",
    "read_local_authority_shadow",
]
