from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

from ..effect_runtime import effect_runtime_result
from ..quota.effective_action import EffectiveAction
from .contract import (
    TODO_TASK_CLASS_USER_ACTION,
    TODO_TASK_CLASS_USER_GATE,
    normalize_todo_blocks_agent,
    normalize_todo_claimed_by,
    normalize_todo_decision_scope,
    normalize_todo_decision_scope_outcomes,
    normalize_todo_global_gate,
    normalize_todo_id,
    normalize_todo_required_decision_scopes,
)
from .todo_semantics import todo_item_task_class

USER_GATE_ACTION_KIND_HINTS = (
    "approval",
    "approve",
    "boundary",
    "gate",
    "blocker",
    "credential",
    "private",
    "production",
    "leaderboard",
    "submission",
    "public_claim",
)


def open_todo_count(summary: dict[str, Any] | None) -> int:
    if not isinstance(summary, dict):
        return 0
    try:
        return max(0, int(summary.get("open_count") or 0))
    except (TypeError, ValueError):
        return 0


def is_user_gate_todo_item(item: dict[str, Any]) -> bool:
    explicit_task_class = str(item.get("task_class") or "").strip()
    if explicit_task_class:
        return todo_item_task_class(item) == TODO_TASK_CLASS_USER_GATE
    if todo_item_task_class(item) == TODO_TASK_CLASS_USER_GATE:
        return True
    action_kind = str(item.get("action_kind") or "").strip().lower()
    if not action_kind:
        return False
    return any(hint in action_kind for hint in USER_GATE_ACTION_KIND_HINTS)


def open_user_gate_todo_items(summary: dict[str, Any] | None) -> list[dict[str, Any]]:
    if not isinstance(summary, dict):
        return []
    candidates: list[dict[str, Any]] = []
    for key in ("gate_open_items", "first_open_items", "items", "backlog_items"):
        values = summary.get(key)
        if not isinstance(values, list):
            continue
        for item in values:
            if not isinstance(item, dict) or item.get("done") is True:
                continue
            if not is_user_gate_todo_item(item):
                continue
            item_key = (item.get("todo_id"), item.get("index"), item.get("text"))
            if any(
                (existing.get("todo_id"), existing.get("index"), existing.get("text"))
                == item_key
                for existing in candidates
            ):
                continue
            candidates.append(item)
    return candidates


def has_open_user_gate_todo(summary: dict[str, Any] | None) -> bool:
    return bool(open_user_gate_todo_items(summary))


def has_only_open_user_actions(summary: dict[str, Any] | None) -> bool:
    """Return whether every open user Todo is an explicit non-gating action."""

    if not isinstance(summary, dict) or has_open_user_gate_todo(summary):
        return False
    # ``open_count`` is already the complete Todo frontier for the current
    # Agent after quota scope filtering.  ``all_open_count`` remains a
    # Goal-wide diagnostic and must not be compared with Agent-scoped action
    # rows.
    expected_count = open_todo_count(summary)
    if expected_count <= 0:
        return False
    try:
        if int(summary.get("user_action_open_count") or 0) == expected_count:
            return True
    except (TypeError, ValueError):
        pass

    # Small or legacy summaries may not project the aggregate count.  Only
    # infer the same fact when the visible items account for the full frontier;
    # compacted partial lists must remain fail-closed.
    visible: dict[tuple[Any, Any, Any], dict[str, Any]] = {}
    for key in ("first_open_items", "items", "backlog_items"):
        rows = summary.get(key)
        if not isinstance(rows, list):
            continue
        for item in rows:
            if not isinstance(item, dict) or item.get("done") is True:
                continue
            identity = (item.get("todo_id"), item.get("index"), item.get("text"))
            visible[identity] = item
    return len(visible) == expected_count and all(
        todo_item_task_class(item) == TODO_TASK_CLASS_USER_ACTION
        for item in visible.values()
    )


def user_gate_todo_notify_reason(summary: dict[str, Any] | None) -> str:
    items = open_user_gate_todo_items(summary)
    if not items:
        return "open user todo can resolve the current gate"
    first = items[0]
    action_kind = str(first.get("action_kind") or "").strip()
    if action_kind:
        return f"open user_gate todo requires owner decision before {action_kind}"
    return "open user_gate todo requires owner decision before agent execution"


def should_notify_user_on_open_todo(
    *,
    state: str,
    waiting_on: str,
    user_todo_summary: dict[str, Any] | None,
) -> bool:
    if state == "operator_gate":
        return False
    if open_todo_count(user_todo_summary) <= 0:
        return False
    if has_only_open_user_actions(user_todo_summary):
        return False
    if state in {"focus_wait", "waiting"}:
        return True
    return waiting_on in {"user_or_controller", "controller", "external_evidence"}


def open_todo_notify_reason(*, state: str, waiting_on: str) -> str:
    if state == "focus_wait":
        return "open user todo can unblock focus_wait after owner evidence, external eval, or a clean baseline changes"
    if waiting_on == "external_evidence":
        return "open user todo can provide or defer the external-evidence checkpoint"
    if waiting_on in {"user_or_controller", "controller"}:
        return "open user todo can resolve the user/controller blocker"
    return "open user todo can resolve the current waiting lane"


def build_user_todo_notification(
    summary: dict[str, Any] | None,
    *,
    state: str,
    waiting_on: str,
    repeat_notification_required: bool = False,
    repeat_notification_reason: Any = None,
) -> dict[str, Any]:
    if not isinstance(summary, dict):
        return {}
    if has_open_user_gate_todo(summary):
        return {
            "notify_user_on_gate": True,
            "open_todo_notify_reason": user_gate_todo_notify_reason(summary),
            "open_todo_notification_policy": "repeat_until_resolved",
        }
    if not repeat_notification_required and not should_notify_user_on_open_todo(
        state=state,
        waiting_on=waiting_on,
        user_todo_summary=summary,
    ):
        return {}
    reason = open_todo_notify_reason(state=state, waiting_on=waiting_on)
    if repeat_notification_required:
        reason = (
            repeat_notification_reason
            or "no-work polling should ask the current open user todo"
        )
    return {
        "notify_user_on_open_todo": True,
        "open_todo_notify_reason": reason,
        **(
            {"open_todo_notification_policy": "repeat_until_resolved"}
            if repeat_notification_required
            else {}
        ),
    }


def scoped_user_gate_fallback_fields() -> dict[str, Any]:
    """Project the existing scoped-fallback readback independently of execution."""
    return {
        "safe_bypass_allowed": True,
        "safe_bypass_kind": "scoped_user_gate_fallback",
        "safe_bypass_policy": (
            "The user gate blocks only the matched agent action scope. Surface "
            "that gate, then advance the selected non-gated fallback; spend only "
            "after validated writeback."
        ),
    }


def apply_scoped_user_gate_fallback_projection(
    payload: dict[str, Any],
    *,
    fallback: dict[str, Any] | None,
    replan_decision_allowed: bool,
) -> dict[str, Any]:
    if not fallback or replan_decision_allowed:
        return payload

    projected = dict(payload)
    projected["scoped_user_gate_fallback"] = fallback
    if projected.get("effective_action") == EffectiveAction.AGENT_WORKSPACE_REPAIR.value:
        # Independence from the user gate is not workspace admission. Preserve
        # the selected repair obligation and its explicit delivery=False so the
        # same Todo can bind for repair and reenter after moving workspaces.
        return projected
    projected["should_run"] = True
    if projected.get("decision") == "skip":
        projected["decision"] = "safe_bypass_user_gate_fallback"
    if projected.get("effective_action") in {EffectiveAction.QUOTA_SKIP.value, EffectiveAction.MONITOR_QUIET_SKIP.value, None}:
        projected["effective_action"] = EffectiveAction.SCOPED_USER_GATE_FALLBACK.value

    raw_execution_obligation = projected.get("execution_obligation")
    execution_obligation = (
        dict(raw_execution_obligation)
        if isinstance(raw_execution_obligation, dict)
        else {}
    )
    execution_obligation.update(
        {
            "must_attempt_work": True,
            "kind": "scoped_user_gate_fallback",
            "minimum": "one_non_gated_fallback_segment_after_user_gate_notice",
            "delivery_allowed": True,
            "notify_is_execution_gate": False,
            "contract": "scoped_user_gate_fallback",
            "contract_obligation": fallback.get("recommended_action"),
            "reason": fallback.get("reason"),
        }
    )
    projected["execution_obligation"] = execution_obligation
    projected.update(scoped_user_gate_fallback_fields())
    projected["actionable_by_codex"] = True
    return projected


def build_gate_prompt(
    item: dict[str, Any],
    *,
    user_todo_summary: dict[str, Any] | None = None,
) -> str | None:
    question = str(item.get("operator_question") or "").strip()
    recommended_action = str(item.get("recommended_action") or "").strip()
    next_handoff_condition = str(item.get("next_handoff_condition") or "").strip()
    raw_missing_gates = item.get("missing_gates")
    missing_gates = [
        str(gate).strip()
        for gate in (raw_missing_gates if isinstance(raw_missing_gates, list) else [])
        if str(gate).strip()
    ]
    if user_todo_summary is None:
        from .quota_summary import summarize_user_todos_for_quota

        user_todo_summary = summarize_user_todos_for_quota(item.get("user_todos"))
    first_open = (
        user_todo_summary.get("first_open_items")
        if isinstance(user_todo_summary, dict)
        and isinstance(user_todo_summary.get("first_open_items"), list)
        else []
    )
    other_agent_scoped_items = (
        user_todo_summary.get("other_agent_scoped_items")
        if isinstance(user_todo_summary, dict)
        and isinstance(user_todo_summary.get("other_agent_scoped_items"), list)
        else []
    )

    if not any(
        [
            question,
            recommended_action,
            next_handoff_condition,
            missing_gates,
            first_open,
            other_agent_scoped_items,
        ]
    ):
        return None

    lines = ["请用户/控制器确认当前 gate："]
    if question:
        lines.append(f"- 问题：{question}")
    if recommended_action:
        lines.append(f"- 当前建议：{recommended_action}")
    if next_handoff_condition:
        lines.append(f"- 放行条件：{next_handoff_condition}")
    if missing_gates:
        lines.append(f"- 缺失 gate：{', '.join(missing_gates)}")
    if isinstance(user_todo_summary, dict) and first_open:
        open_count = user_todo_summary.get("open_count")
        lines.append(f"- 用户待办：{open_count} 项未完成，优先确认：")
        for todo in first_open:
            index = todo.get("index")
            prefix = f"  {index}. " if index is not None else "  - "
            lines.append(f"{prefix}{todo.get('text')}")
    elif isinstance(user_todo_summary, dict) and other_agent_scoped_items:
        scoped_count = user_todo_summary.get("other_agent_scoped_open_count")
        all_open_count = user_todo_summary.get("all_open_count")
        count = scoped_count if scoped_count is not None else len(other_agent_scoped_items)
        suffix = f"（全局共 {all_open_count} 项）" if all_open_count is not None else ""
        lines.append(f"- 当前 agent 无阻塞用户待办；其他 agent/global 用户待办：{count} 项{suffix}，优先确认：")
        for todo in other_agent_scoped_items[:3]:
            index = todo.get("index")
            prefix = f"  {index}. " if index is not None else "  - "
            lines.append(f"{prefix}{todo.get('text')}")
    lines.append("- 建议回复格式：同意 / 不同意 / 已完成 / 仍待确认 + 一句话原因。")
    return "\n".join(lines)


DECISION_SCOPE_CONSISTENCY_SCHEMA_VERSION = "required_decision_scope_consistency_v0"
STANDING_DECISION_AUTHORITY_SCHEMA_VERSION = "standing_decision_authority_v0"
TYPED_DECISION_SCOPE_RESULT_SCHEMA_VERSION = "todo_decision_scope_result_v0"
_AGENT_SUMMARY_ITEM_KEYS = (
    "current_agent_claimed_open_items", "current_agent_claimed_advancement_items",
    "first_executable_items", "executable_backlog_items", "first_open_items", "backlog_items", "items",
)
_USER_SUMMARY_ITEM_KEYS = (
    "gate_open_items", "user_action_open_items", "first_open_items",
    "backlog_items", "items", "other_agent_scoped_items",
)


class _ConsistencyProjection(dict[str, object]):
    __slots__ = ("_repair_signature", "_repair_plan")
    _repair_signature: tuple[str, ...]
    _repair_plan: dict[str, object] | None


def _evaluate_decision_scope(operation: str, **facts: object) -> dict[str, object]:
    result: object = effect_runtime_result("todo.decision_scope.evaluate", {
        "schema_version": "todo_decision_scope_request_v0", "operation": operation, **facts,
    })
    if (not isinstance(result, dict)
        or result.get("schema_version") != TYPED_DECISION_SCOPE_RESULT_SCHEMA_VERSION
        or "result" not in result):
        detail = " repair_hint" if operation == "repair_hint" else ""
        raise TypeError(f"invalid typed decision scope{detail} projection")
    return result


def _decision_projection(
    operation: str, value: object, *, schema_versions: frozenset[str], nullable: bool,
) -> dict[str, object] | None:
    if value is None and nullable:
        return None
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise TypeError(f"invalid typed decision scope {operation} projection")
    projection = {key: item for key, item in value.items() if isinstance(key, str)}
    if projection.get("schema_version") not in schema_versions:
        raise TypeError(f"invalid typed decision scope {operation} schema")
    return projection


def _required_decision_projection(operation: str, value: object, *, schema_version: str) -> dict[str, object]:
    projection = _decision_projection(
        operation, value, schema_versions=frozenset({schema_version}), nullable=False,
    )
    if projection is None:
        raise TypeError(f"invalid typed decision scope {operation} projection")
    return projection


def _decision_scope_facts(item: dict[str, object]) -> dict[str, object]:
    return {
        "todo_id": normalize_todo_id(item.get("todo_id")),
        "status": str(item.get("status") or "open"), "done": item.get("done") is True,
        "claimed_by": normalize_todo_claimed_by(item.get("claimed_by")),
        "blocks_agent": normalize_todo_blocks_agent(item.get("blocks_agent")),
        "global_gate": bool(normalize_todo_global_gate(item.get("global_gate"))),
        "unblocks_todo_id": normalize_todo_id(item.get("unblocks_todo_id")),
        "decision_scope": normalize_todo_decision_scope(item.get("decision_scope")),
        "required_decision_scopes": normalize_todo_required_decision_scopes(item.get("required_decision_scopes")),
        "decision_scope_outcomes": normalize_todo_decision_scope_outcomes(item.get("decision_scope_outcomes")),
        "is_gate": is_user_gate_todo_item(item),
    }


def _decision_scope_source(
    summary: dict[str, object] | None, source: Sequence[dict[str, object]] | None, keys: tuple[str, ...],
) -> list[dict[str, object]]:
    if source is not None:
        return [_decision_scope_facts(item) for item in source if isinstance(item, dict)]
    if not isinstance(summary, dict):
        return []
    result, seen = [], set()
    for key in keys:
        values = summary.get(key)
        for item in values if isinstance(values, list) else []:
            if not isinstance(item, dict) or item.get("done") is True or str(item.get("status") or "open") not in {"open", "blocked"}:
                continue
            identity = (item.get("todo_id"), item.get("index"), item.get("text"))
            if identity not in seen:
                seen.add(identity)
                result.append(_decision_scope_facts(item))
    return result


def _standing_authority(authority: dict[str, object] | None) -> dict[str, object] | None:
    if not isinstance(authority, dict) or not isinstance(authority.get("entries"), list):
        return None
    codecs: dict[str, Callable[[object], object]] = {
        "global_gate": normalize_todo_global_gate, "blocks_agent": normalize_todo_blocks_agent,
        "claimed_by": normalize_todo_claimed_by, "decision_scope": normalize_todo_decision_scope,
    }
    def decoded(entry: dict[str, object]) -> dict[str, object]:
        return {**entry, **{key: codec(entry[key]) for key, codec in codecs.items() if key in entry}}
    entries = authority["entries"]
    conflicts = authority.get("conflicts")
    return {
        **authority,
        "entries": [decoded(entry) for entry in entries if isinstance(entry, dict)],
        "conflicts": [decoded(entry) for entry in conflicts if isinstance(entry, dict)] if isinstance(conflicts, list) else [],
    }


def standing_decision_authority_for_agent(
    authority: dict[str, object] | None, *, agent_id: str | None,
) -> dict[str, object] | None:
    normalized = _standing_authority(authority)
    if normalized is None:
        return None
    return _decision_projection(
        "standing",
        _evaluate_decision_scope("standing", authority=normalized, agent_id=normalize_todo_claimed_by(agent_id))["result"],
        schema_versions=frozenset({STANDING_DECISION_AUTHORITY_SCHEMA_VERSION}),
        nullable=True,
    )


def _repair_signature(consistency: Mapping[str, object]) -> tuple[str, ...]:
    errors = consistency.get("errors")
    if not isinstance(errors, list):
        return ()
    return tuple(code for error in errors if isinstance(error, dict) and isinstance(code := error.get("reason_code"), str))


def _validate_repair_plan(value: object) -> dict[str, object]:
    text_fields = ("trigger", "recommended_mode", "blocked_action_scope", "reason", "repair_focus", "spend_policy")
    if (not isinstance(value, dict)
        or value.get("schema_version") != "todo_decision_scope_repair_plan_v0"
        or value.keys() != {"schema_version", "allowed", "notify", *text_fields}
        or value["allowed"] is not True or value["notify"] != "DONT_NOTIFY"
        or any(not isinstance(value[key], str) or not value[key] for key in text_fields)):
        raise TypeError("invalid typed decision scope repair_hint projection")
    return value


def build_required_decision_scope_consistency(
    agent_todo_summary: dict[str, object] | None, user_todo_summary: dict[str, object] | None, *,
    agent_id: str | None, registered_agent_ids: Sequence[str] | None = None,
    agent_source_items: Sequence[dict[str, object]] | None = None,
    user_source_items: Sequence[dict[str, object]] | None = None,
    standing_decision_authority: dict[str, object] | None = None,
) -> dict[str, object]:
    envelope = _evaluate_decision_scope(
        "consistency",
        agent_items=_decision_scope_source(agent_todo_summary, agent_source_items, _AGENT_SUMMARY_ITEM_KEYS),
        user_items=_decision_scope_source(user_todo_summary, user_source_items, _USER_SUMMARY_ITEM_KEYS),
        agent_id=normalize_todo_claimed_by(agent_id),
        registered_agents=sorted({v for raw in registered_agent_ids or [] if (v := normalize_todo_claimed_by(raw))}),
        standing_authority=_standing_authority(standing_decision_authority),
    )
    projection = _ConsistencyProjection(_required_decision_projection(
        "consistency", envelope["result"], schema_version=DECISION_SCOPE_CONSISTENCY_SCHEMA_VERSION,
    ))
    projection._repair_signature = _repair_signature(projection)
    projection._repair_plan = _validate_repair_plan(envelope["repair_plan"]) if "repair_plan" in envelope else None
    return projection


def build_required_decision_scope_repair_hint(consistency: Mapping[str, object]) -> dict[str, object] | None:
    if consistency.get("ok") is not False:
        return None
    signature = _repair_signature(consistency)
    if (isinstance(consistency, _ConsistencyProjection)
        and consistency._repair_plan is not None and consistency._repair_signature == signature):
        plan = consistency._repair_plan
    else:
        plan = _validate_repair_plan(_evaluate_decision_scope("repair_hint", reason_codes=list(signature)).get("repair_plan"))
    return {
        "source": "quota.should-run", "trigger": plan["trigger"], "recommended_mode": plan["recommended_mode"],
        "effective_action": EffectiveAction.TODO_DECISION_SCOPE_PROJECTION_REPAIR.value,
        "blocked_action_scope": plan["blocked_action_scope"], "allowed": plan["allowed"],
        "notify": plan["notify"], "reason": plan["reason"], "repair_focus": plan["repair_focus"],
        "spend_policy": plan["spend_policy"], "consistency": consistency,
    }


def todo_gate_scope_projections(
    gates: Sequence[dict[str, object]], items: Sequence[dict[str, object]], *, agent_id: str | None,
) -> list[dict[str, object]]:
    """Transport one source snapshot to the existing typed dependency owner."""
    def facts(item: dict[str, object]) -> dict[str, object]:
        return {**_decision_scope_facts(item), "action_kind": item.get("action_kind"), "archive_state": item.get("archive_state")}
    result = _required_decision_projection("gate_scopes", _evaluate_decision_scope(
        "gate_scopes", gates=[facts(gate) for gate in gates], items=[facts(item) for item in items],
        agent_id=normalize_todo_claimed_by(agent_id),
    )["result"], schema_version="todo_gate_scope_projections_v0")
    projections = result.get("items")
    if not isinstance(projections, list) or len(projections) != len(items):
        raise TypeError("invalid typed gate scope projection cardinality")
    return [_required_decision_projection("gate_scope", row, schema_version="todo_gate_scope_projection_v0") for row in projections]


def project_global_todo_readiness(payload: Mapping[str, object]) -> dict[str, object]:
    """Decode persisted fields and reuse the shared Python gate selector."""
    def readiness_facts(item: dict[str, object]) -> dict[str, object]:
        return {
            **_decision_scope_facts(item),
            "identity_text": str(item.get("todo_id") or ""),
            "status_text": str(item.get("status") or ""),
            "target_text": str(item.get("unblocks_todo_id") or ""),
        }
    bounded: dict[str, object] = {
        key: payload.get(key) for key in ("selected_todo", "agent_lane_next_action", "normal_delivery_allowed")
    }
    decoded = {f"/{key}": readiness_facts(value) for key, value in bounded.items() if isinstance(value, dict)}
    for container_key in ("agent_todo_summary", "agent_scope_frontier"):
        container = payload.get(container_key)
        lists = {key: value for key, value in container.items() if isinstance(value, list)} if isinstance(container, dict) else {}
        bounded[container_key] = lists
        for key, values in lists.items():
            for index, item in enumerate(values):
                if isinstance(item, dict):
                    decoded[f"/{container_key}/{key}/{index}"] = readiness_facts(item)
    user_summary = payload.get("user_todo_summary")
    result = effect_runtime_result("todo.global_readiness.project", {
        "schema_version": "global_todo_readiness_request_v0",
        "payload": bounded, "decoded": decoded,
        "gates": [readiness_facts(gate) for gate in open_user_gate_todo_items(user_summary if isinstance(user_summary, dict) else None)],
    })
    projection = _required_decision_projection("global_readiness", result, schema_version="global_todo_readiness_v0")
    for key in ("warnings", "candidates"):
        rows = projection.get(key)
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise TypeError("invalid typed decision scope global readiness rows")
    return projection
