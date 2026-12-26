from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path


def lark_explore_graph_syncer(
    runtime_root_arg: str | None,
    *,
    registry_path: Path,
) -> Callable[..., Mapping[str, object]]:
    def sync(**_kwargs: object) -> Mapping[str, object]:
        return {"status": "not_applicable", "enabled": False}

    return sync


def apply_external_sink_postcondition(
    payload: dict[str, object],
    *,
    sink_result: Mapping[str, object],
    warning: str,
    error: str,
) -> None:
    postcondition = (
        sink_result.get("delivery_postcondition")
        if isinstance(sink_result.get("delivery_postcondition"), Mapping)
        else {}
    )
    if not sink_result.get("enabled") or postcondition.get("satisfied"):
        return
    payload.setdefault("warnings", []).append(warning)
    if postcondition.get("blocks_delivery"):
        payload["ok"] = False
        payload["error"] = error


def sync_goal_channel_notifications_after_refresh(
    payload: dict[str, object],
    *,
    registry_path: Path,
    runtime_root_arg: str | None,
    goal_id: str,
    agent_id: str | None,
) -> None:
    """Lark goal-channel notification sink is retired from LoopX core."""
    return None
