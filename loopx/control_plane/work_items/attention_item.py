from __future__ import annotations

import re
from typing import Any, Callable, Optional


ProjectAssetBuilder = Callable[..., dict[str, Any]]
DreamingLaneBadgeBuilder = Callable[[Optional[dict[str, Any]]], Optional[dict[str, Any]]]


def attention_item(
    *,
    goal_id: str,
    status: str,
    waiting_on: str,
    severity: str,
    recommended_action: str,
    source: str,
    build_project_asset: ProjectAssetBuilder,
    compact_dreaming_lane_badge: DreamingLaneBadgeBuilder,
    operator_question: str | None = None,
    agent_command: str | None = None,
    controller_stage: str | None = None,
    missing_gates: list[str] | None = None,
    next_handoff_condition: str | None = None,
    lifecycle_phase: str | None = None,
    lifecycle_flags: list[str] | None = None,
    user_todos: dict[str, Any] | None = None,
    agent_todos: dict[str, Any] | None = None,
    todo_state_file: str | None = None,
    dreaming_proposal: dict[str, Any] | None = None,
) -> dict[str, Any]:
    project_asset = build_project_asset(
        status=status,
        waiting_on=waiting_on,
        recommended_action=recommended_action,
        operator_question=operator_question,
        agent_command=agent_command,
        missing_gates=missing_gates,
        next_handoff_condition=next_handoff_condition,
    )
    item: dict[str, Any] = {
        "goal_id": goal_id,
        "status": status,
        "waiting_on": waiting_on,
        "severity": severity,
        "recommended_action": recommended_action,
        "project_asset": project_asset,
        "source": source,
    }
    if operator_question:
        item["operator_question"] = operator_question
    if agent_command:
        item["agent_command"] = agent_command
    if controller_stage:
        item["controller_stage"] = controller_stage
    if missing_gates:
        item["missing_gates"] = missing_gates
    if next_handoff_condition:
        item["next_handoff_condition"] = next_handoff_condition
    if lifecycle_phase:
        item["lifecycle_phase"] = lifecycle_phase
    if lifecycle_flags:
        item["lifecycle_flags"] = lifecycle_flags
    if user_todos:
        item["user_todos"] = user_todos
    if agent_todos:
        item["agent_todos"] = agent_todos
    if todo_state_file:
        item["todo_state_file"] = todo_state_file
    if dreaming_proposal:
        dreaming_lane_badge = compact_dreaming_lane_badge(dreaming_proposal)
        item["dreaming_proposal"] = dreaming_proposal
        project_asset["dreaming_proposal"] = dreaming_proposal
        if dreaming_lane_badge:
            item["dreaming_lane_badge"] = dreaming_lane_badge
            project_asset["dreaming_lane_badge"] = dreaming_lane_badge
    return item


_GOAL_FAILURE_STATUS_RE = re.compile(
    r"(^|[_\s-])(failure|failed|error|broken|unhealthy|blocked[_\s-]?health|health[_\s-]?blocked)([_\s-]|$)",
    re.IGNORECASE,
)


def reconcile_goal_attention_item(
    *,
    warning: dict[str, object] | None,
    current_run: dict[str, object] | None,
    item: dict[str, object],
    active_state_item: dict[str, object] | None,
) -> tuple[dict[str, object], dict[str, object] | None]:
    if not warning:
        return item, None
    goal_id = item.get("goal_id")
    if not isinstance(goal_id, str) or not goal_id.strip():
        raise ValueError("item.goal_id must be a non-empty string")
    run = current_run if isinstance(current_run, dict) else None
    outcome = run.get("delivery_outcome") if run is not None else None
    progress = outcome in {"outcome_progress", "primary_goal_outcome"}
    refresh = item.get("status") == "state_refreshed" and (
        outcome is None or outcome == "surface_only" or progress
    )
    has_failure = any(
        isinstance(v, str) and bool(_GOAL_FAILURE_STATUS_RE.search(v))
        for v in (
            item.get("status"),
            run.get("classification") if run is not None else None,
            run.get("lifecycle_phase") if run is not None else None,
        )
    )
    if (
        warning.get("requires_refresh_state") is not True
        or active_state_item is None
        or has_failure
        or active_state_item.get("goal_id") != goal_id
        or active_state_item.get("source") != "active_state"
        or str(active_state_item.get("status"))
        not in {"active_state_agent_todo", "active_state_user_todo", "active_state_user_gate"}
        or (
            item.get("source") != "active_state"
            and (
                item.get("source") != "latest_run"
                or (not progress and not refresh)
                or item.get("severity") == "high"
                or item.get("waiting_on") in {"controller", "user_or_controller"}
            )
        )
    ):
        return item, warning
    return {**item, **active_state_item}, None
