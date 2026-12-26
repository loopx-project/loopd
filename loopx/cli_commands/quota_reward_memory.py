"""Reward Memory lifecycle hooks for quota CLI projections."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ..control_plane.quota.settlement import QuotaSettlementReadback


def stage_reward_memory_outcome_candidate(
    payload: dict[str, Any],
    *,
    registry_path: Path,
    runtime_root: Path,
    goal_id: str,
    agent_id: str,
    todo_id: str,
    turn_instance_id: str,
    reflection_json: str,
    validation_workspace: Path,
) -> None:
    """Reward-memory capability is retired from LoopX core."""
    return None


def reward_memory_candidate_details(payload: Mapping[str, Any]) -> dict[str, str]:
    candidate = payload.get("reward_memory_outcome_candidate")
    candidate = candidate if isinstance(candidate, Mapping) else {}
    return {
        "reward_memory_candidate_id": str(candidate.get("candidate_id") or ""),
        "reward_memory_candidate_status": str(candidate.get("status") or ""),
        "reward_memory_reflection_digest": str(
            candidate.get("reflection_digest") or ""
        ),
    }


def attach_reward_memory_ingest_after_spend(
    payload: dict[str, Any],
    *,
    execute: bool,
    runtime_root: Path,
    registry_path: Path,
    readback: QuotaSettlementReadback,
) -> None:
    return None


def attach_reward_memory_recall_after_should_run(
    payload: dict[str, Any],
    *,
    quota_command: str,
    heartbeat_turn_id: str | None,
    registry_path: Path,
    goal_id: str,
    agent_id: str,
    decision: Mapping[str, Any] | None = None,
    runtime_root: Path | None = None,
) -> None:
    from ..control_plane.quota.heartbeat_receipt import turn_context_heartbeat_receipt

    if (
        quota_command != "should-run"
        or not heartbeat_turn_id
        or turn_context_heartbeat_receipt(payload) is None
    ):
        return
    from ..capabilities.turn_context import attach_turn_context

    attach_turn_context(
        payload,
        registry_path=registry_path,
        goal_id=goal_id,
        agent_id=agent_id,
        decision=payload if decision is None else decision,
        turn_instance_id=heartbeat_turn_id,
        **({"runtime_root": runtime_root} if runtime_root is not None else {}),
    )
