"""Source snapshots and management adapters for bounded file-shadow evidence."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from .authority_source_capture import (  # noqa: F401
    build_runtime_shadow_source_snapshot,
    build_todo_runtime_shadow_projection,
    capture_todo_archive_dependencies,
    todo_partition_projector,
)
from .configuration import (  # noqa: F401
    RUNTIME_SHADOW_CONFIG_SCHEMA_VERSION,
    CoordinationRuntimeShadowConfig,
    apply_coordination_shadow_changes,
    apply_local_authority_shadow_change,
    coordination_runtime_shadow_summary,
    coordination_shadow_summaries,
    local_authority_shadow_summary,
    resolve_coordination_runtime_shadow_config,
    validate_coordination_runtime_shadow_change,
    validate_coordination_shadow_changes,
    validate_local_authority_shadow_change,
)
from .coordination_state_contract_generated import (
    COORDINATION_RUNTIME_SHADOW_BOOTSTRAP_REQUEST_SCHEMA as RUNTIME_SHADOW_BOOTSTRAP_REQUEST_SCHEMA_VERSION,
    COORDINATION_RUNTIME_SHADOW_BOOTSTRAP_RESULT_SCHEMA,
    COORDINATION_RUNTIME_SHADOW_EXACT_BOOTSTRAP_REQUEST_SCHEMA,
    COORDINATION_RUNTIME_SHADOW_ROLLBACK_REQUEST_SCHEMA as RUNTIME_SHADOW_ROLLBACK_REQUEST_SCHEMA_VERSION,
    COORDINATION_RUNTIME_SHADOW_ROLLBACK_RESULT_SCHEMA,
    LOCAL_COORDINATION_PROMOTION_REVIEW_REQUEST_SCHEMA,
    LOCAL_COORDINATION_PROMOTION_REVIEW_RESULT_SCHEMA,
)
from .local_authority_shadow_projection import source_effect_runtime_result as effect_runtime_result
from .local_authority_shadow_readback import (  # noqa: F401
    COORDINATION_RUNTIME_SHADOW_INSPECT_RESULT_SCHEMA,
    COORDINATION_RUNTIME_SHADOW_QUALIFY_RESULT_SCHEMA,
    COORDINATION_RUNTIME_SHADOW_TODO_READ_RESULT_SCHEMA,
    RUNTIME_SHADOW_INSPECT_METHOD,
    RUNTIME_SHADOW_INSPECT_REQUEST_SCHEMA_VERSION,
    RUNTIME_SHADOW_QUALIFY_METHOD,
    RUNTIME_SHADOW_QUALIFY_REQUEST_SCHEMA_VERSION,
    RUNTIME_SHADOW_TODO_READ_METHOD,
    RUNTIME_SHADOW_TODO_READ_REQUEST_SCHEMA_VERSION,
    _invoke_shadow_rpc,
    inspect_coordination_runtime_shadow,
    qualify_coordination_runtime_shadow,
    read_coordination_runtime_shadow_todo_candidate,
)

RUNTIME_SHADOW_BOOTSTRAP_METHOD = "coordination.runtime_shadow.bootstrap"
RUNTIME_SHADOW_ROLLBACK_METHOD = "coordination.runtime_shadow.rollback"
LOCAL_AUTHORITY_PROMOTION_REVIEW_METHOD = "coordination.local_authority.promotion_review"
RuntimeInvoker = Callable[..., object]


def bootstrap_coordination_runtime_shadow(
    *, goal: Mapping[str, Any] | None, runtime_root: Path, goal_id: str,
    operation_id: str, source_version: str, projection: Mapping[str, Any],
    source_snapshot: Mapping[str, Any] | None = None, goal_ref: Mapping[str, Any] | None,
    runtime_invoker: RuntimeInvoker = effect_runtime_result,
) -> dict[str, object]:
    config = resolve_coordination_runtime_shadow_config(goal)
    if not config.enabled:
        return {
            "schema_version": COORDINATION_RUNTIME_SHADOW_BOOTSTRAP_RESULT_SCHEMA,
            "status": "disabled", "reason_code": config.reason_code,
            "primary_writeback_preserved": True, "decision_read_from_shadow": False,
        }
    exact_ref: dict[str, str] | None = None
    if goal_ref is not None:
        from ..goals.source_session_registry_state import exact_goal_ref
        exact_ref = exact_goal_ref(str(goal_ref.get("goal_id") or ""), str(goal_ref.get("goal_instance_id") or ""))
        if exact_ref["goal_id"] != goal_id or goal is None or goal.get("id") != goal_id or goal.get("goal_instance_id") != exact_ref["goal_instance_id"]:
            raise ValueError("shadow bootstrap GoalRef does not match its Goal")
    return _invoke_shadow_rpc(
        goal=goal, method=RUNTIME_SHADOW_BOOTSTRAP_METHOD,
        request={
            "schema_version": COORDINATION_RUNTIME_SHADOW_EXACT_BOOTSTRAP_REQUEST_SCHEMA if exact_ref is not None else RUNTIME_SHADOW_BOOTSTRAP_REQUEST_SCHEMA_VERSION,
            "runtime_root": str(runtime_root.expanduser().absolute()), "goal_id": goal_id,
            "source_snapshot": dict(source_snapshot or {}), "operation_id": operation_id,
            "source_version": source_version, "projection": dict(projection),
            **({"goal_ref": exact_ref} if exact_ref is not None else {}),
        },
        result_schema=COORDINATION_RUNTIME_SHADOW_BOOTSTRAP_RESULT_SCHEMA,
        unavailable_code="shadow_bootstrap_runtime_unavailable", invalid_code="shadow_bootstrap_runtime_result_invalid",
        defaults={"primary_writeback_preserved": True, "decision_read_from_shadow": False},
        runtime_invoker=runtime_invoker,
    )


def rollback_coordination_runtime_shadow(
    *, goal: Mapping[str, Any] | None, runtime_root: Path, goal_id: str, operation_id: str,
    expected_provider_revision: str | None = None, expected_bootstrap_operation_id: str | None = None,
    projection: Mapping[str, Any] | None = None, source_snapshot: Mapping[str, Any] | None = None,
    runtime_invoker: RuntimeInvoker = effect_runtime_result,
) -> dict[str, object]:
    return _invoke_shadow_rpc(
        goal=goal, method=RUNTIME_SHADOW_ROLLBACK_METHOD,
        request={
            "schema_version": RUNTIME_SHADOW_ROLLBACK_REQUEST_SCHEMA_VERSION,
            "runtime_root": str(runtime_root.expanduser().absolute()), "goal_id": goal_id,
            "source_snapshot": dict(source_snapshot or {}), "operation_id": operation_id,
            "expected_provider_revision": expected_provider_revision,
            "expected_bootstrap_operation_id": expected_bootstrap_operation_id,
            "projection": dict(projection or {}),
        },
        result_schema=COORDINATION_RUNTIME_SHADOW_ROLLBACK_RESULT_SCHEMA,
        unavailable_code="shadow_rollback_runtime_unavailable", invalid_code="shadow_rollback_runtime_result_invalid",
        defaults={"primary_writeback_preserved": True, "decision_read_from_shadow": False},
        runtime_invoker=runtime_invoker,
    )


def review_local_coordination_authority_promotion(
    *, goal: Mapping[str, Any] | None, runtime_root: Path, goal_id: str, operation_id: str,
    projection: Mapping[str, Any], source_snapshot: Mapping[str, Any],
    minimum_operations: int, required_event_kinds: list[str],
    handoff_mode_migration: str | None = None, registered_agents: list[str] | None = None,
    execute: bool, runtime_invoker: RuntimeInvoker = effect_runtime_result,
) -> dict[str, object]:
    return _invoke_shadow_rpc(
        goal=goal, method=LOCAL_AUTHORITY_PROMOTION_REVIEW_METHOD,
        request={
            "schema_version": LOCAL_COORDINATION_PROMOTION_REVIEW_REQUEST_SCHEMA,
            "runtime_root": str(runtime_root.expanduser().absolute()), "goal_id": goal_id,
            "operation_id": operation_id, "projection": dict(projection),
            "source_snapshot": dict(source_snapshot), "minimum_operations": minimum_operations,
            "required_event_kinds": list(required_event_kinds),
            **({"handoff_mode_migration": handoff_mode_migration, "registered_agents": list(registered_agents or [])}
               if handoff_mode_migration is not None else {}),
            "execute": execute,
        },
        result_schema=LOCAL_COORDINATION_PROMOTION_REVIEW_RESULT_SCHEMA,
        unavailable_code="promotion_review_runtime_unavailable", invalid_code="promotion_review_runtime_result_invalid",
        defaults={"executed": False, "legacy_writer_fenced": False, "legacy_fallback_used": False},
        runtime_invoker=runtime_invoker,
    )
