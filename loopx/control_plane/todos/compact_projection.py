"""Shared compatibility display codec; no Todo selection or mutation authority.

Callers own text presentation and explicit extension fields. Omission and
scope normalization stay common; canonical records never round-trip through it.
"""

from __future__ import annotations

from collections import Counter
import json
from typing import Any

from ..effect_runtime import EffectRuntimeRejected, effect_runtime_result
from .contract import (
    normalize_required_capabilities,
    normalize_required_write_scopes,
    normalize_todo_claimed_by,
    normalize_todo_decision_scope,
    normalize_todo_excluded_agents,
    normalize_todo_id,
    normalize_todo_required_decision_scopes,
    normalize_todo_resume_when,
    normalize_todo_status,
    normalize_todo_task_class,
)
from .todo_semantics import todo_projection_sort_key


def projection_task_class(item: dict[str, Any]) -> str:
    text = " ".join(
        str(value or "")
        for value in (item.get("title"), item.get("text"))
        if str(value or "").strip()
    )
    return normalize_todo_task_class(
        item.get("task_class"),
        text=text,
        action_kind=item.get("action_kind"),
    )


def compact_todo_projection_item(
    item: dict[str, Any],
    *,
    text: Any,
    extra_fields: tuple[str, ...] = (),
    task_class_text: str | None = None,
) -> dict[str, Any]:
    compact: dict[str, Any] = {
        "index": item.get("index"),
        "text": text,
    }
    for key in (
        "schema_version",
        "todo_id",
        "role",
        "status",
        "priority",
        "title",
        "archive_state",
        "source_section",
        "task_class",
        "action_kind",
        "task_domain",
        "task_repository",
        "continuation_policy",
        "required_write_scopes",
        "required_capabilities",
        "target_capabilities",
        "decision_scope",
        "required_decision_scopes",
        "claimed_by",
        "blocks_agent",
        "excluded_agents",
        "unblocks_todo_id",
        "resume_when",
        "resume_monitor_generation",
        "resume_condition",
        "resume_ready",
        "no_followup",
        "successor_todo_ids",
        "target_key",
        "cadence",
        "next_due_at",
        "expires_at",
        "last_checked_at",
        "result_hash",
        "consecutive_no_change",
        "material_change",
        "material_change_generation",
        "material_change_scope",
        "material_change_scope_generations",
        "max_no_change_before_replan",
        "route_continuation_replan_required",
        "route_continuation_reason",
        "route_id",
        "route_key",
        "completed_at",
        "updated_at",
        "superseded_by",
    ) + extra_fields:
        if item.get(key) is not None:
            compact[key] = item.get(key)
    required_write_scopes = normalize_required_write_scopes(compact.get("required_write_scopes"))
    if required_write_scopes:
        compact["required_write_scopes"] = required_write_scopes
    else:
        compact.pop("required_write_scopes", None)
    decision_scope = normalize_todo_decision_scope(compact.get("decision_scope"))
    if decision_scope:
        compact["decision_scope"] = decision_scope
    else:
        compact.pop("decision_scope", None)
    required_decision_scopes = normalize_todo_required_decision_scopes(
        compact.get("required_decision_scopes")
    )
    if required_decision_scopes:
        compact["required_decision_scopes"] = required_decision_scopes
    else:
        compact.pop("required_decision_scopes", None)
    compact["task_class"] = (
        projection_task_class(compact)
        if task_class_text is None
        else normalize_todo_task_class(
            compact.get("task_class"),
            text=task_class_text,
            action_kind=compact.get("action_kind"),
        )
    )
    return compact


_RESUME_PLANNING_SOURCE_KEYS = (
    "items", "backlog_items", "first_open_items", "deferred_items",
    "deferred_resume_candidates", "resume_blocked_items", "monitor_open_items",
    "current_agent_claimed_monitor_items", "claimed_monitor_open_items",
)


def _resume_planning_item(item: dict[str, Any]) -> dict[str, Any]:
    payload = compact_todo_projection_item(
        item, text=str(item.get("text") or "").strip(), extra_fields=("content_revision", "blocked_retry"),
    )
    condition = item.get("resume_condition") if isinstance(item.get("resume_condition"), dict) else {}
    priority, index = todo_projection_sort_key(payload)
    ready = item.get("resume_ready")
    return {
        "payload": payload, "id": normalize_todo_id(item.get("todo_id")),
        "status": normalize_todo_status(item.get("status")),
        "claim": normalize_todo_claimed_by(item.get("claimed_by")),
        "excluded": normalize_todo_excluded_agents(item.get("excluded_agents")),
        "resume": normalize_todo_resume_when(item.get("resume_when")),
        "done": item.get("done") is True,
        "ready": ready if isinstance(ready, bool) else None,
        "ready_truthy": bool(ready), "priority": priority, "index": index,
        "target_id": normalize_todo_id(condition.get("target_todo_id") or condition.get("target")),
        "target_status": normalize_todo_status(condition.get("target_status")),
        "target_class": normalize_todo_task_class(condition.get("target_task_class"), text=""),
    }


def build_todo_resume_planning_request(
    value: Any, *, agent_id: str | None = None, item_limit: int = 5, available_capabilities: Any = None,
) -> dict[str, Any]:
    """Encode legacy input facts for the typed planning owner."""
    value = value if isinstance(value, dict) else {}
    encoded: dict[int, dict[str, Any]] = {}
    def encode(item: Any) -> dict[str, Any]:
        identity = id(item) if isinstance(item, dict) else -1
        if identity not in encoded:
            encoded[identity] = _resume_planning_item(item if isinstance(item, dict) else {})
        return encoded[identity]
    sources = {
        key: [encode(item) for item in raw] if isinstance((raw := value.get(key)), list) else []
        for key in _RESUME_PLANNING_SOURCE_KEYS
    }
    return {
        "schema_version": "todo_resume_planning_request_v0",
        "sources": sources,
        "agent_id": normalize_todo_claimed_by(agent_id), "item_limit": item_limit,
        "has_deferred_count": "deferred_count" in value,
        "has_visible_deferred_count": bool(value.get("deferred_count")),
        "deferred_count": value.get("deferred_count"),
        "deferred_work_counts": value.get("deferred_work_counts"),
        "available_capabilities": (
            normalize_required_capabilities(available_capabilities) if available_capabilities is not None else None
        ),
    }


def build_referenced_todo_resume_planning_request(
    value: Any, *, agent_id: str | None = None, item_limit: int = 5, available_capabilities: Any = None,
) -> dict[str, Any]:
    """Encode one semantic snapshot without repeating full payloads per lane."""
    request = build_todo_resume_planning_request(
        value, agent_id=agent_id, item_limit=item_limit, available_capabilities=available_capabilities,
    )
    distinct_rows = {id(row): row for rows in request["sources"].values() for row in rows}
    id_counts = Counter(row["id"] for row in distinct_rows.values())
    records: list[dict[str, Any]] = []
    references: dict[tuple[str | None, str | None], int] = {}
    sources: dict[str, list[int]] = {}
    for source_name, source_rows in request["sources"].items():
        source_refs: list[int] = []
        for row in source_rows:
            identity = (
                row["id"],
                json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                if id_counts[row["id"]] > 1 else None,
            )
            reference = references.get(identity)
            if reference is None:
                reference = len(records)
                references[identity] = reference
                records.append(row)
            source_refs.append(reference)
        sources[source_name] = source_refs
    return {**request, "schema_version": "todo_resume_planning_request_v1", "sources": sources, "records": records}


def project_todo_resume_planning(
    value: Any, *, agent_id: str | None = None, item_limit: int = 5, available_capabilities: Any = None,
    competing_priority: int | None = None, include_same_priority: bool = False,
) -> dict[str, Any]:
    """Project one snapshot; no business write or additional authority is granted."""
    request = build_todo_resume_planning_request(
        value, agent_id=agent_id, item_limit=item_limit, available_capabilities=available_capabilities,
    )
    if competing_priority is not None:
        request["competing_priority"] = competing_priority
        if include_same_priority:
            request["include_same_priority"] = True
    try:
        result = effect_runtime_result("todo.resume_planning.project", request)
    except EffectRuntimeRejected as exc:
        raise ValueError(str(exc)) from None
    if not isinstance(result, dict) or result.get("schema_version") != "todo_resume_planning_v0":
        raise RuntimeError("TypeScript Todo resume planning shape mismatch")
    return result


def read_todo_deferred_work_counts(value: Any) -> dict[str, Any]:
    """Decode source counts; only historical nonempty inputs need a typed projection."""
    if not isinstance(value, dict) or not value:
        return {"ready": 0, "blocked": 0, "unknown": None, "complete": False, "ready_by_agent": {}}
    counts = value.get("deferred_work_counts")
    if counts is None:
        counts = project_todo_resume_planning(value)["deferred_lanes"]["deferred_work_counts"]
    def count(raw: Any) -> bool:
        return type(raw) is int and 0 <= raw <= 2**53 - 1
    if (not isinstance(counts, dict) or "unknown" not in counts
        or not all(count(counts.get(key)) for key in ("ready", "blocked"))
        or counts.get("unknown") is not None and not count(counts.get("unknown"))
        or type(counts.get("complete")) is not bool
        or counts["complete"] and counts.get("unknown") != 0):
        raise ValueError("invalid deferred work counts")
    claims = counts.get("ready_by_agent")
    if (not isinstance(claims, dict)
        or any(not isinstance(agent, str) or not agent or not count(total) for agent, total in claims.items())
        or sum(claims.values()) > counts["ready"]):
        raise ValueError("invalid deferred ready claimant counts")
    total = value.get("deferred_count")
    if count(total) and counts.get("unknown") is not None and counts["ready"] + counts["blocked"] + counts["unknown"] != total:
        raise ValueError("deferred work counts disagree with the source total")
    return {**counts, "ready_by_agent": dict(claims)}
