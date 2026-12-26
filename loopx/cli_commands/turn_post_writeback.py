"""Optional Turn hooks read original receipts, never the current Goal frontier."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from ..control_plane.quota.settlement import SettlementIdentity


def drain_committed_turn_post_writeback_hooks(
    *,
    registry_path: Path,
    runtime_root: Path,
    identity: SettlementIdentity,
    goal_ref: Mapping[str, object] | None,
    available_capabilities: list[str] | None,
) -> dict[str, Any]:
    """Periodic-report post-writeback hooks are retired from LoopX core."""
    return {}
