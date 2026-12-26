from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
import re
from typing import Any

from ...history import decode_registry_snapshot
from ...registry import registry_goals
from ..content_digest import BARE_SHA256_PATTERN
from .activation import GoalActivationState, goal_activation_state
from .activation_service import (
    GoalActivationAuthorityRoute,
    GoalActivationAuthorityRouteMode,
    GoalActivationSourceStatus,
    _source_and_target,
    goal_activation_source_fingerprint,
)

GOAL_ACTION_PROJECTION_REQUEST_SCHEMA_VERSION = "loopx_goal_action_projection_request_v3"
GOAL_ACTION_CATALOG_SCHEMA_VERSION = "loopx_goal_action_catalog_v1"
GOAL_ACTION_SCHEMA_VERSION = "loopx_goal_action_v1"
GOAL_BINDING_MATCH_SCHEMA_VERSION = "loopx_goal_binding_match_v1"

_OPAQUE_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,200}$")
_GOAL_INSTANCE_ID_RE = re.compile(r"^ginst_[0-9a-f]{32}$")


def _goal(payload: Mapping[str, Any], goal_id: str) -> Mapping[str, Any]:
    goal = next(
        (item for item in registry_goals(dict(payload)) if str(item.get("id") or "") == goal_id),
        None,
    )
    if goal is None:
        raise ValueError(f"goal id not found in registry: {goal_id}")
    return goal


def _identity_fact(goal: Mapping[str, Any]) -> dict[str, Any]:
    fact = {"goal_id": goal.get("id")}
    if "goal_instance_id" in goal:
        fact["goal_instance_id"] = goal.get("goal_instance_id")
    return fact


def _identity_observation(
    *,
    route: GoalActivationAuthorityRoute,
    requested_goal: Mapping[str, Any],
    source_goal: Mapping[str, Any] | None,
) -> dict[str, Any]:
    binding_owner = (
        "source_registry"
        if route.mode is GoalActivationAuthorityRouteMode.REQUESTED_TO_GLOBAL
        else "global_projection"
    )
    if route.source_status is GoalActivationSourceStatus.AVAILABLE:
        if source_goal is None:
            raise RuntimeError("available Goal source route has no Goal")
        authority: dict[str, Any] = {"kind": "present", "goal": _identity_fact(source_goal)}
    elif route.source_status is GoalActivationSourceStatus.GOAL_MISSING:
        authority = {"kind": "absent"}
    else:
        authority = {"kind": "unavailable", "reason": route.source_status.value}
    return {
        "binding_owner": binding_owner,
        "authority": authority,
        "binding": _identity_fact(requested_goal),
    }


def _invalid_binding(owner: str | None, issue: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {
        "schema_version": GOAL_BINDING_MATCH_SCHEMA_VERSION,
        "mode": "observe_only",
        "kind": "invalid",
        "issues": [issue],
    }
    if owner:
        result["binding_owner"] = owner
    return result


def _parse_goal_ref(value: Any, side: str) -> tuple[dict[str, str] | None, dict[str, Any] | None]:
    if not isinstance(value, Mapping):
        return None, {"kind": "invalid_goal_id", "side": side}
    goal_id = value.get("goal_id")
    if not isinstance(goal_id, str) or not _OPAQUE_ID_RE.match(goal_id):
        return None, {"kind": "invalid_goal_id", "side": side}
    if "goal_instance_id" not in value:
        return {"goal_id": goal_id}, None
    inst_id = value.get("goal_instance_id")
    if not isinstance(inst_id, str) or not _GOAL_INSTANCE_ID_RE.match(inst_id):
        return None, {"kind": "invalid_goal_instance_id", "side": side}
    return {"goal_id": goal_id, "goal_instance_id": inst_id}, None


def _project_goal_binding_match(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        return _invalid_binding(None, {"kind": "invalid_observation"})
    owner = value.get("binding_owner")
    if owner not in {"source_registry", "global_projection"}:
        return _invalid_binding(None, {"kind": "invalid_binding_owner"})
    observed, issue = _parse_goal_ref(value.get("binding"), "binding")
    if issue is not None or observed is None:
        return _invalid_binding(owner, issue or {"kind": "invalid_goal_id", "side": "binding"})
    authority = value.get("authority")
    if not isinstance(authority, Mapping):
        return _invalid_binding(owner, {"kind": "invalid_authority"})
    base = {
        "schema_version": GOAL_BINDING_MATCH_SCHEMA_VERSION,
        "mode": "observe_only",
        "binding_owner": owner,
    }
    auth_kind = authority.get("kind")
    if auth_kind == "unavailable" and authority.get("reason") in {"registry_missing", "registry_unreadable"}:
        return _invalid_binding(owner, {"kind": "authority_unavailable", "reason": authority["reason"]})
    if auth_kind == "absent":
        return {**base, "kind": "goal_not_registered", "observed": observed}
    if auth_kind == "resolution_in_progress":
        return {**base, "kind": "resolution_in_progress", "observed": observed}
    if auth_kind != "present":
        return _invalid_binding(owner, {"kind": "invalid_authority"})
    expected, auth_issue = _parse_goal_ref(authority.get("goal"), "authority")
    if auth_issue is not None or expected is None:
        return _invalid_binding(owner, auth_issue or {"kind": "invalid_authority"})
    if expected["goal_id"] != observed["goal_id"]:
        return _invalid_binding(owner, {"kind": "goal_id_mismatch"})
    if "goal_instance_id" not in expected:
        if "goal_instance_id" not in observed:
            return {**base, "kind": "legacy_read_only", "goal_ref": expected}
        return {
            **base,
            "kind": "goal_instance_mismatch",
            "mismatch": {"kind": "stamped_binding_against_legacy_goal", "expected": expected, "observed": observed},
        }
    if "goal_instance_id" not in observed:
        return {**base, "kind": "missing_goal_instance_id", "expected": expected, "observed": observed}
    if expected["goal_instance_id"] != observed["goal_instance_id"]:
        return {
            **base,
            "kind": "goal_instance_mismatch",
            "mismatch": {"kind": "different_instance", "expected": expected, "observed": observed},
        }
    return {**base, "kind": "current", "goal_ref": expected}


def project_goal_operator_actions(request: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(request, Mapping):
        raise ValueError("goal_action_request must be an object")
    if request.get("schema_version") != GOAL_ACTION_PROJECTION_REQUEST_SCHEMA_VERSION:
        raise ValueError(
            f"goal_action_request.schema_version must be {GOAL_ACTION_PROJECTION_REQUEST_SCHEMA_VERSION}"
        )
    goal_id = str(request.get("goal_id") or "").strip()
    if not isinstance(request.get("goal_id"), str) or not _OPAQUE_ID_RE.match(goal_id):
        raise ValueError("goal_action_request.goal_id must be a compact opaque id")
    registry_locator = request.get("registry_locator")
    if not isinstance(registry_locator, str) or not registry_locator.strip():
        raise ValueError("goal_action_request.registry_locator must be a non-empty string")
    registry_locator = registry_locator.strip()
    raw_runtime_root = request.get("runtime_root_locator")
    if raw_runtime_root is not None and not isinstance(raw_runtime_root, str):
        raise ValueError("goal_action_request.runtime_root_locator must be a string or null")
    runtime_root_locator = raw_runtime_root.strip() if isinstance(raw_runtime_root, str) and raw_runtime_root.strip() else None
    activation_state = request.get("activation_state")
    if activation_state not in {"active", "stopped"}:
        raise ValueError("goal_action_request.activation_state must be active or stopped")
    fingerprint = request.get("state_fingerprint")
    if not isinstance(fingerprint, str) or not BARE_SHA256_PATTERN.match(fingerprint.strip()):
        raise ValueError("goal_action_request.state_fingerprint must be a SHA-256 digest")
    fingerprint = fingerprint.strip()

    stopping = activation_state == "active"
    operation = "stop" if stopping else "resume"
    argv = ["loopx", "--registry", registry_locator]
    if runtime_root_locator:
        argv.extend(["--runtime-root", runtime_root_locator])
    argv.extend([
        "--format", "json", "goal-lifecycle",
        "--goal-id", goal_id, "--operation", operation,
        "--actor-kind", "owner", "--expected-state-fingerprint", fingerprint, "--execute",
    ])
    return {
        "ok": True,
        "schema_version": GOAL_ACTION_CATALOG_SCHEMA_VERSION,
        "authority_owner": "typescript_control_plane",
        "goal_id": goal_id,
        "activation_state": activation_state,
        "state_fingerprint": fingerprint,
        "goal_binding": _project_goal_binding_match(request.get("identity_observation")),
        "actions": [{
            "schema_version": GOAL_ACTION_SCHEMA_VERSION,
            "action_id": f"goal.{operation}",
            "action_kind": "goal_lifecycle",
            "label": "Pause Goal" if stopping else "Resume Goal",
            "goal_id": goal_id,
            "requires_confirmation": True,
            "target_activation_state": "stopped" if stopping else "active",
            "target_operator_state": "quiet" if stopping else "active",
            "execution": {"expected_state_fingerprint": fingerprint, "argv": argv},
        }],
    }


def build_goal_action_catalog(
    *,
    registry_path: Path,
    goal_id: str,
    runtime_root_override: str | None = None,
) -> dict[str, Any]:
    """Project one stable registry snapshot into the bounded Goal action catalog."""

    normalized_goal_id = str(goal_id or "").strip()
    if not normalized_goal_id:
        raise ValueError("goal id is required")
    requested_registry = Path(registry_path).expanduser().resolve()
    requested_payload = decode_registry_snapshot(requested_registry, requested_registry.read_bytes())
    requested_goal = _goal(requested_payload, normalized_goal_id)
    current_state = goal_activation_state(requested_goal)
    target_state = (
        GoalActivationState.STOPPED
        if current_state is GoalActivationState.ACTIVE
        else GoalActivationState.ACTIVE
    )
    authority_route = _source_and_target(
        registry_path=requested_registry,
        goal_id=normalized_goal_id,
        target_state=target_state,
        runtime_root_override=runtime_root_override,
    )
    source_bytes = authority_route.source_registry.read_bytes()
    source_payload = decode_registry_snapshot(authority_route.source_registry, source_bytes)
    action_goal = _goal(source_payload, normalized_goal_id)
    source_state = goal_activation_state(action_goal)
    source_goal = (
        action_goal
        if authority_route.source_status is GoalActivationSourceStatus.AVAILABLE
        else None
    )
    fingerprint = goal_activation_source_fingerprint(
        goal_id=normalized_goal_id,
        source_registry=authority_route.source_registry,
        source_bytes=source_bytes,
    )
    return project_goal_operator_actions({
        "schema_version": GOAL_ACTION_PROJECTION_REQUEST_SCHEMA_VERSION,
        "goal_id": normalized_goal_id,
        "registry_locator": str(requested_registry),
        "runtime_root_locator": authority_route.sync_runtime_root,
        "activation_state": source_state.value,
        "state_fingerprint": fingerprint,
        "identity_observation": _identity_observation(
            route=authority_route,
            requested_goal=requested_goal,
            source_goal=source_goal,
        ),
    })


def render_goal_action_catalog_markdown(payload: dict[str, Any]) -> str:
    lines = [
        "# Goal Actions",
        "",
        f"- ok: `{str(payload.get('ok')).lower()}`",
        f"- goal: `{payload.get('goal_id')}`",
        f"- activation_state: `{payload.get('activation_state')}`",
    ]
    actions = payload.get("actions")
    if isinstance(actions, list):
        lines.extend(["", "## Available actions", ""])
        for action in actions:
            if isinstance(action, Mapping):
                lines.append(f"- `{action.get('action_id')}` — {action.get('label')}")
    if payload.get("error"):
        lines.extend(["", f"Error: {payload.get('error')}"])
    return "\n".join(lines).rstrip() + "\n"
