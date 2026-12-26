"""Read-only shadow status and typed candidate-store transport."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any

from ...paths import resolve_runtime_root
from ...registry import find_registry_goal
from ..effect_runtime import effect_runtime_result
from ..projects.registry_codec import load_registry
from . import local_authority_shadow_history as outbox
from .configuration import local_authority_shadow_summary, resolve_coordination_runtime_shadow_config
from .coordination_state_contract_generated import (
    COORDINATION_RUNTIME_SHADOW_INSPECT_REQUEST_SCHEMA as RUNTIME_SHADOW_INSPECT_REQUEST_SCHEMA_VERSION,
    COORDINATION_RUNTIME_SHADOW_INSPECT_RESULT_SCHEMA,
    COORDINATION_RUNTIME_SHADOW_QUALIFY_REQUEST_SCHEMA as RUNTIME_SHADOW_QUALIFY_REQUEST_SCHEMA_VERSION,
    COORDINATION_RUNTIME_SHADOW_QUALIFY_RESULT_SCHEMA,
    COORDINATION_RUNTIME_SHADOW_TODO_READ_REQUEST_SCHEMA as RUNTIME_SHADOW_TODO_READ_REQUEST_SCHEMA_VERSION,
    COORDINATION_RUNTIME_SHADOW_TODO_READ_RESULT_SCHEMA,
    LOCAL_AUTHORITY_SHADOW_READ_REQUEST_SCHEMA,
    LOCAL_AUTHORITY_SHADOW_READ_RESULT_SCHEMA,
)
from .local_authority_shadow_projection import (
    head_digest,
    source_effect_runtime_result as source_effect_runtime_result,
)
from .shadow_management import read_shadow_capture_binding

RETENTION_PRESSURE_BYTES = 8 * 1024 * 1024
RuntimeInvoker = Callable[..., object]
RUNTIME_SHADOW_INSPECT_METHOD = "coordination.runtime_shadow.inspect"
RUNTIME_SHADOW_QUALIFY_METHOD = "coordination.runtime_shadow.qualify"
RUNTIME_SHADOW_TODO_READ_METHOD = "coordination.runtime_shadow.todo_read_candidate"


def _invoke_shadow_rpc(
    *,
    goal: Mapping[str, Any] | None,
    method: str,
    request: dict[str, Any],
    result_schema: str,
    unavailable_code: str,
    invalid_code: str,
    defaults: Mapping[str, Any],
    runtime_invoker: RuntimeInvoker,
) -> dict[str, object]:
    config = resolve_coordination_runtime_shadow_config(goal)
    if not config.enabled:
        return {"schema_version": result_schema, "status": "disabled", "reason_code": config.reason_code, **defaults}
    try:
        result = runtime_invoker(method, request)
    except Exception as exc:
        return {"schema_version": result_schema, "status": "failed", "reason_code": unavailable_code, "reason": str(exc), **defaults}
    if not isinstance(result, Mapping):
        return {"schema_version": result_schema, "status": "failed", "reason_code": invalid_code, **defaults}
    return dict(result)


def read_local_authority_shadow(
    *,
    runtime_root: Path,
    goal_id: str,
    store_kind: str = "runtime_shadow",
    scan_after_cursor: str | None = None,
    scan_limit: int = 0,
    receipt_operation_id: str | None = None,
    read_model: str = "full",
) -> dict[str, Any]:
    """Read-only candidate view through the TypeScript store boundary."""
    result = effect_runtime_result(
        "coordination.runtime_shadow.outbox_read",
        {
            "schema_version": LOCAL_AUTHORITY_SHADOW_READ_REQUEST_SCHEMA,
            "runtime_root": str(runtime_root), "goal_id": goal_id, "store_kind": store_kind,
            "scan_after_cursor": scan_after_cursor, "scan_limit": scan_limit,
            "receipt_operation_id": receipt_operation_id, "read_model": read_model,
        },
        timeout=15.0,
    )
    if not isinstance(result, dict) or result.get("schema_version") != LOCAL_AUTHORITY_SHADOW_READ_RESULT_SCHEMA or result.get("goal_id") != goal_id:
        raise RuntimeError("local authority shadow read result is invalid")
    return dict(result)


def local_authority_shadow_status(
    *,
    registry_path: Path,
    runtime_root: Path | None,
    goal_id: str,
) -> dict[str, Any]:
    """Operator readback: configuration, outbox backlog, and candidate head facts."""
    registry = load_registry(registry_path)
    goal = find_registry_goal(registry, goal_id)
    if not isinstance(goal, dict):
        raise ValueError(f"goal {goal_id!r} is not registered")
    if runtime_root is None:
        runtime_root = resolve_runtime_root(registry, None, registry_path=registry_path)
    config = local_authority_shadow_summary(goal)
    runtime_config = resolve_coordination_runtime_shadow_config(goal)
    management = read_shadow_capture_binding(runtime_root, goal_id)
    legacy_observation = config.get("configured") is True and not runtime_config.enabled and management["status"] == "missing"
    backlog = outbox.outbox_summary(runtime_root, goal_id)
    directory = runtime_root / "authority-shadow" / ("file" / Path(goal_id) if legacy_observation else Path("file-v0"))
    candidate: dict[str, Any] = {
        "status": "missing", "reason_code": None, "store_identity": None, "provider_revision": None,
        "cursor": None, "head_digest": None, "head_schema_version": None, "partitions": None, "codec_agreement": None,
    }
    if directory.is_dir() and any(directory.glob("authority-store-*.json")):
        try:
            view = read_local_authority_shadow(
                runtime_root=runtime_root, goal_id=goal_id,
                store_kind="legacy_observation" if legacy_observation else "runtime_shadow",
            )
            head = view.get("head") if isinstance(view.get("head"), dict) else None
            candidate.update({
                "status": view.get("status"), "reason_code": view.get("reason_code"),
                "store_identity": view.get("store_identity"), "provider_revision": view.get("provider_revision"),
                "cursor": view.get("cursor"), "head_digest": view.get("head_digest"),
                "head_schema_version": head.get("schema_version") if head else None,
                "partitions": view.get("partitions"),
                "codec_agreement": (head_digest(head) == view.get("head_digest")) if head else None,
            })
        except Exception:
            candidate.update({"status": "unavailable", "reason_code": "shadow_read_failed"})
    candidate["store_kind"] = "legacy_observation" if legacy_observation else "runtime_shadow"
    candidate["historical_only"] = legacy_observation
    try:
        store_bytes: int | None = sum(p.stat().st_size for p in directory.iterdir() if p.is_file()) if directory.is_dir() else 0
        storage_error: str | None = None
    except OSError:
        store_bytes, storage_error = None, "shadow_store_unavailable"
    return {
        "ok": all(item["invalid"] is None for item in backlog.values()) and storage_error is None and management["status"] != "hold",
        "action": "status", "goal_id": goal_id, "config": config, "runtime_config": asdict(runtime_config),
        "management": management, "storage_error": storage_error,
        "runtime_root_digest": outbox.runtime_root_digest(runtime_root), "outbox": backlog, "candidate": candidate,
        "store_bytes": store_bytes, "retention_pressure": (store_bytes > RETENTION_PRESSURE_BYTES) if store_bytes is not None else None,
    }


def inspect_coordination_runtime_shadow(
    *, goal: Mapping[str, Any] | None, runtime_root: Path, goal_id: str,
    projection: Mapping[str, Any], source_snapshot: Mapping[str, Any] | None = None,
    runtime_invoker: RuntimeInvoker = source_effect_runtime_result,
) -> dict[str, object]:
    return _invoke_shadow_rpc(
        goal=goal, method=RUNTIME_SHADOW_INSPECT_METHOD,
        request={"schema_version": RUNTIME_SHADOW_INSPECT_REQUEST_SCHEMA_VERSION,
                 "runtime_root": str(runtime_root.expanduser().absolute()), "goal_id": goal_id,
                 "source_snapshot": dict(source_snapshot or {}), "projection": dict(projection)},
        result_schema=COORDINATION_RUNTIME_SHADOW_INSPECT_RESULT_SCHEMA,
        unavailable_code="shadow_runtime_unavailable", invalid_code="shadow_runtime_result_invalid",
        defaults={"parity_matches": False, "bootstrap_required": False, "decision_read_from_shadow": False},
        runtime_invoker=runtime_invoker,
    )


def qualify_coordination_runtime_shadow(
    *, goal: Mapping[str, Any] | None, runtime_root: Path, goal_id: str,
    projection: Mapping[str, Any], minimum_operations: int, required_event_kinds: list[str],
    source_snapshot: Mapping[str, Any] | None = None,
    runtime_invoker: RuntimeInvoker = source_effect_runtime_result,
) -> dict[str, object]:
    return _invoke_shadow_rpc(
        goal=goal, method=RUNTIME_SHADOW_QUALIFY_METHOD,
        request={"schema_version": RUNTIME_SHADOW_QUALIFY_REQUEST_SCHEMA_VERSION,
                 "runtime_root": str(runtime_root.expanduser().absolute()), "goal_id": goal_id,
                 "source_snapshot": dict(source_snapshot or {}), "projection": dict(projection),
                 "minimum_operations": minimum_operations, "required_event_kinds": list(required_event_kinds)},
        result_schema=COORDINATION_RUNTIME_SHADOW_QUALIFY_RESULT_SCHEMA,
        unavailable_code="shadow_qualification_runtime_unavailable", invalid_code="shadow_qualification_runtime_result_invalid",
        defaults={"qualified": False, "primary_writeback_preserved": True, "decision_read_from_shadow": False},
        runtime_invoker=runtime_invoker,
    )


def read_coordination_runtime_shadow_todo_candidate(
    *, goal: Mapping[str, Any] | None, runtime_root: Path, goal_id: str, todo_id: str,
    projection: Mapping[str, Any], source_snapshot: Mapping[str, Any] | None = None,
    runtime_invoker: RuntimeInvoker = source_effect_runtime_result,
) -> dict[str, object]:
    return _invoke_shadow_rpc(
        goal=goal, method=RUNTIME_SHADOW_TODO_READ_METHOD,
        request={"schema_version": RUNTIME_SHADOW_TODO_READ_REQUEST_SCHEMA_VERSION,
                 "runtime_root": str(runtime_root.expanduser().absolute()), "goal_id": goal_id,
                 "source_snapshot": dict(source_snapshot or {}), "todo_id": todo_id, "projection": dict(projection)},
        result_schema=COORDINATION_RUNTIME_SHADOW_TODO_READ_RESULT_SCHEMA,
        unavailable_code="shadow_todo_read_runtime_unavailable", invalid_code="shadow_todo_read_runtime_result_invalid",
        defaults={"read_candidate_qualified": False, "decision_read_from_shadow": False},
        runtime_invoker=runtime_invoker,
    )
