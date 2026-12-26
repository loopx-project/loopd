from __future__ import annotations

import json
import shlex
from collections.abc import Mapping
from typing import Any, NamedTuple

from ...command_invocation import candidate_discovery_argv, loopx_cli_argv
from ...install_contract import render_host_cli_command
from ..agents.capability_gate import runtime_capabilities_for_cli_projection
from ..todos.contract import normalize_todo_id


def render_cli_command_prefix(
    *, runtime_root: str | None = None, registry_path: str | None = None, host_shell: bool = False,
) -> str:
    argv = loopx_cli_argv()
    if registry_path:
        argv.extend(("--registry", str(registry_path)))
    if runtime_root:
        argv.extend(("--runtime-root", str(runtime_root)))
    # Parsed command templates retain their shell-neutral shlex grammar.
    return render_host_cli_command(argv) if host_shell else shlex.join(argv)


def parse_todo_choice(raw: str) -> dict[str, str]:
    """Decode one proposed identity. Only a subsequent Quota read admits the work."""
    def single_field(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        # Reject duplicate keys before the decoder can silently select the last one.
        if len(pairs) != 1:
            raise ValueError("Expected exactly one Todo choice")
        return dict(pairs)

    answer = json.loads(raw, object_pairs_hook=single_field)
    todo_id = answer.get("todo_id") if isinstance(answer, dict) else None
    if not isinstance(todo_id, str) or not todo_id or normalize_todo_id(todo_id) != todo_id:
        raise ValueError("Expected one typed Todo choice from the agent")
    return {"todo_id": todo_id}


def action_portfolio_requires_explicit_selection(
    payload: Mapping[str, Any],
) -> bool:
    portfolio = payload.get("action_portfolio")
    if not isinstance(portfolio, Mapping):
        return False
    policy = portfolio.get("selection_policy")
    return bool(
        isinstance(policy, Mapping)
        and policy.get("requires_explicit_turn_binding") is True
    )


def action_portfolio_selection_command_template(
    payload: Mapping[str, Any],
    *,
    scoped_cli_args: str,
    scheduler_args: str,
    turn_instance_id: str | None,
    runtime_root: str | None = None,
    registry_path: str | None = None,
) -> str | None:
    if not action_portfolio_requires_explicit_selection(payload):
        return None
    goal_id = str(payload.get("goal_id") or "").strip()
    if not goal_id:
        return None
    turn_arg = (
        f" --turn-instance-id {shlex.quote(turn_instance_id)}"
        if turn_instance_id
        else ""
    )
    command_prefix = render_cli_command_prefix(
        runtime_root=runtime_root, registry_path=registry_path,
    )
    return (
        f"{command_prefix} --format json quota should-run"
        f" --goal-id {shlex.quote(goal_id)}"
        " --todo-id {todo_id}"
        f"{scoped_cli_args}{scheduler_args}{turn_arg}"
    )


def apply_action_selection_agent_gate(
    channel: dict[str, Any],
    payload: Mapping[str, Any],
) -> None:
    if not action_portfolio_requires_explicit_selection(payload):
        return
    portfolio = payload.get("action_portfolio")
    suggested_actions = (
        portfolio.get("suggested_actions")
        if isinstance(portfolio, Mapping)
        else None
    )
    policy = portfolio.get("selection_policy") if isinstance(portfolio, Mapping) else None
    channel.update(
        {
            "selection_required": True,
            "delivery_allowed": False,
            "primary_action": (
                payload["recommended_action"]
                if isinstance(policy, Mapping) and policy.get("recommendation_role") == "none"
                else "choose any current eligible Todo; recommendations are non-binding"
            ),
            "suggested_action_count": (
                len(suggested_actions)
                if isinstance(suggested_actions, list)
                else 0
            ),
        }
    )


def apply_action_selection_cli_gate(
    channel: dict[str, Any],
    payload: Mapping[str, Any],
) -> None:
    if not action_portfolio_requires_explicit_selection(payload):
        return
    actions = channel.get("next_cli_actions")
    channel["next_cli_actions"] = []
    error = "explicit action selection requires one typed quota command template"
    if not isinstance(actions, list) or len(actions) != 1 or not isinstance(actions[0], str):
        raise RuntimeError(error)
    try:
        tokens = shlex.split(actions[0])
        split = tokens.index("--format") + 2
    except ValueError as exc:
        raise RuntimeError(error) from exc
    if (tokens[0] != loopx_cli_argv()[0] or split < 3
            or tokens[split - 1:split + 2] != ["json", "quota", "should-run"]):
        raise RuntimeError(error)
    goal_id = str(payload.get("goal_id") or "").strip()
    channel.update({
        "selection_required": True,
        "selection_policy_ref": "$.action_portfolio.selection_policy",
        "spend_policy": (
            "no delivery or quota spend until one eligible action is "
            "explicitly bound by rerunning quota in this turn"
        ),
        "selection_command": {
            "schema_version": "action_selection_cli_command_v1",
            "route_prefix": shlex.join(tokens[:split]),
            "command_args_template": shlex.join(tokens[split:]),
            "candidate_discovery_args": shlex.join(candidate_discovery_argv(goal_id)),
        },
    })


def delivery_spend_allowed(
    payload: Mapping[str, Any],
    spend_after_validation: bool,
) -> bool:
    return spend_after_validation and not action_portfolio_requires_explicit_selection(
        payload
    )


def action_selection_context(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Transport bounded current facts; TypeScript owns every admission decision."""
    fields = ("ok", "should_run", "effective_action", "normal_delivery_allowed", "recovery_delivery_allowed",
              "self_repair_allowed", "capability_repair_allowed", "workspace_repair_allowed", "safe_bypass_allowed", "safe_bypass_kind",
              "actionable_by_codex", "spend_allowed_now", "spend_after_validation")
    result = {key: payload[key] for key in fields if key in payload}
    for field, keys in (
        ("selected_todo", ("todo_id", "selection_binding")),
        ("autonomous_replan_obligation", ("selection_binding",)),
        ("action_selection_qualification", ("state", "requested_todo_id", "recovery_action", "reason")),
        ("execution_preparation", ("schema_version", "state", "todo_id", "delivery_allowed")),
    ):
        raw = payload.get(field)
        if isinstance(raw, Mapping):
            result[field] = {key: raw[key] for key in keys if key in raw}
            if field == "selected_todo":
                result[field]["todo_id"] = normalize_todo_id(raw.get("todo_id"))
            if field == "action_selection_qualification" and isinstance(raw.get("selected_todo"), Mapping):
                result[field]["selected_todo"] = {"todo_id": normalize_todo_id(raw["selected_todo"].get("todo_id"))}
    fallback = payload.get("scoped_user_gate_fallback")
    if isinstance(fallback, Mapping) and isinstance(fallback.get("selected_executable"), Mapping):
        result["scoped_user_gate_fallback"] = {"selected_executable": {
            "todo_id": normalize_todo_id(fallback["selected_executable"].get("todo_id")),
        }}
    return result


def _selection_projection(method: str, payload: Mapping[str, Any], *,
                          agent_must_attempt: bool, agent_delivery_allowed: bool | None,
                          requested_todo_id: str | None = None) -> dict[str, Any]:
    from ..effect_runtime import effect_runtime_result

    request = {"packet": action_selection_context(payload), "agent_must_attempt": agent_must_attempt,
               "agent_delivery_allowed": agent_delivery_allowed}
    if requested_todo_id is not None:
        request["requested_todo_id"] = requested_todo_id
    result = effect_runtime_result(method, request)
    if not isinstance(result, dict):
        raise TypeError("typed action selection returned an invalid projection")
    return result


class SelectionAdmission(NamedTuple):
    selected_todo_id: str | None
    admitted: bool
    must_attempt: bool
    delivery_allowed: bool | None


def decision_selection_admission(
    payload: Mapping[str, Any], *, requested_todo_id: str,
) -> SelectionAdmission:
    """Send the same current agent facts to Quota for every selected-work caller."""
    interaction = payload.get("interaction_contract")
    channel = interaction.get("agent_channel") if isinstance(interaction, Mapping) else None
    agent = channel if isinstance(channel, Mapping) else {}
    must_attempt = agent.get("must_attempt") is True
    raw = agent.get("delivery_allowed")
    delivery = raw if isinstance(raw, bool) else None
    result = _selection_projection(
        "work_item.action_selection.admission.project", payload,
        requested_todo_id=requested_todo_id, agent_must_attempt=must_attempt, agent_delivery_allowed=delivery,
    )
    selected, admitted = result.get("selected_todo_id"), result.get("admitted")
    if (selected is not None and not isinstance(selected, str)) or type(admitted) is not bool:
        raise TypeError("typed action selection returned invalid admission facts")
    return SelectionAdmission(selected, admitted, must_attempt, delivery)


def action_selection_needs_recovery(
    payload: Mapping[str, Any], *, agent_must_attempt: bool = False,
    agent_delivery_allowed: bool | None = None,
) -> bool:
    # No selected-request input means there is no recovery projection to read.
    if not isinstance(payload.get("action_selection_qualification"), Mapping):
        return False
    result = _selection_projection("work_item.action_selection.recovery.project", payload,
        agent_must_attempt=agent_must_attempt, agent_delivery_allowed=agent_delivery_allowed)
    required = result.get("required")
    if type(required) is not bool:
        raise TypeError("typed action selection returned an invalid recovery decision")
    return required


def build_action_selection_recovery_fields(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Project only a closed refusal. The caller already resolved the current binding."""
    result = _selection_projection(
        "work_item.action_selection.recovery.project",
        {"action_selection_qualification": payload.get("action_selection_qualification")},
        agent_must_attempt=False, agent_delivery_allowed=False,
    )
    recovery = result.get("fields")
    if result.get("required") is not True or not isinstance(recovery, dict):
        raise RuntimeError("selection recovery requires a deferred or rejected state")
    recovery["execution_obligation"] = {
        "must_attempt_work": False, "kind": recovery["effective_action"], "delivery_allowed": False,
        "notify_is_execution_gate": False, "reason": recovery["recommended_action"],
        "spend_policy": "no quota spend until an eligible Todo is selected",
    }
    return recovery


def apply_action_selection_recovery_projection(payload: dict[str, Any]) -> bool:
    """Replace an unadmitted action with its closed pre-finalization facts."""

    qualification = payload.get("action_selection_qualification")
    if not isinstance(qualification, Mapping) or qualification.get("state") not in {
        "deferred",
        "rejected",
    }:
        return False
    if qualification.get("recovery_action") != "reenter_guard_without_selection":
        raise RuntimeError("rejected action selection omitted its typed recovery action")
    payload.update(build_action_selection_recovery_fields(payload))
    return True


def action_selection_recovery_command(
    *, registry_path: str | None = None, runtime_root: str | None = None,
    goal_id: str, agent_id: str | None, turn_instance_id: str | None,
    scheduler_args: str, available_capabilities: Any = None,
    goal_ref: Mapping[str, object] | None = None,
) -> str:
    argv = loopx_cli_argv()
    if registry_path:
        argv.extend(["--registry", registry_path])
    if runtime_root:
        argv.extend(["--runtime-root", runtime_root])
    argv.extend(["--format", "json", "quota", "should-run", "--goal-id", goal_id])
    if agent_id:
        argv.extend(["--agent-id", agent_id])
    if turn_instance_id:
        argv.extend(["--turn-instance-id", turn_instance_id])
    if goal_ref is not None:
        from ..goals.source_session_registry_state import exact_goal_ref

        normalized_goal_ref = exact_goal_ref(
            str(goal_ref.get("goal_id") or ""),
            str(goal_ref.get("goal_instance_id") or ""),
        )
        if normalized_goal_ref["goal_id"] != goal_id:
            raise ValueError("action selection GoalRef does not match goal_id")
        argv.extend(
            ["--goal-instance-id", normalized_goal_ref["goal_instance_id"]]
        )
    for capability in runtime_capabilities_for_cli_projection(available_capabilities):
        argv.extend(["--available-capability", capability])
    return shlex.join(argv) + scheduler_args


def action_selection_recovery_cli_channel(command: str) -> dict[str, Any]:
    return {
        "next_cli_actions": [command], "selection_required": False,
        "spend_allowed_now": False, "spend_after_validation": False,
        "spend_policy": "rerun this turn's guard before delivery or settlement",
    }


def bind_action_selection_recovery_command(
    payload: dict[str, Any], *, registry_path: str, runtime_root: str,
    goal_id: str, agent_id: str | None, turn_instance_id: str | None,
    scheduler_args: str, available_capabilities: Any = None,
    goal_ref: Mapping[str, object] | None = None,
    caller_guidance: dict[str, Any] | None = None,
) -> None:
    """Bind the existing recovery projection to the invoking CLI's exact argv."""
    if not action_selection_needs_recovery(payload):
        raise RuntimeError("selection recovery binding requires a typed recovery result")
    command = action_selection_recovery_command(
        registry_path=registry_path, runtime_root=runtime_root, goal_id=goal_id,
        agent_id=agent_id, turn_instance_id=turn_instance_id,
        scheduler_args=scheduler_args, available_capabilities=available_capabilities,
        goal_ref=goal_ref,
    )
    if caller_guidance:
        from ..heartbeat.agent import heartbeat_guidance_argument

        command += " " + shlex.quote(heartbeat_guidance_argument(caller_guidance))
    interaction = payload["interaction_contract"]
    interaction["agent_channel"]["primary_action"] = command
    interaction["cli_channel"]["next_cli_actions"] = [command]


TODO_PLANNING_INVENTORY_REQUEST_SCHEMA_VERSION = "todo_planning_inventory_request_v0"
RETAINED_ACTION_SELECTION_REENTRY_REQUEST_SCHEMA_VERSION = "retained_action_selection_reentry_request_v0"
RETAINED_ACTION_SELECTION_REENTRY_SCHEMA_VERSION = "retained_action_selection_reentry_v0"


def _prepare_planning_candidates(values: Any) -> tuple[list[dict[str, Any]], list[str | None]]:
    from .primary_action import protocol_action_text

    sources: list[dict[str, Any]] = []
    texts: list[str | None] = []
    for value in values:
        todo_id = normalize_todo_id(value.get("todo_id"))
        text = protocol_action_text(value.get("text"), limit=500)
        if todo_id and text:
            sources.append(dict(value))
            texts.append(text)
    return sources, texts


def _attach_candidate_metadata(
    sources: list[dict[str, Any]], compacts: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for value, compact in zip(sources, compacts, strict=True):
        for field in ("source", "selected_by", "availability_reason"):
            if value.get(field) is not None:
                compact[field] = value[field]
        result.append(compact)
    return result


def compact_planning_candidates(values: Any) -> list[dict[str, Any]]:
    from ..todos.summary_item import compact_todo_summary_items

    sources, texts = _prepare_planning_candidates(values)
    return _attach_candidate_metadata(sources, compact_todo_summary_items(sources, texts=texts))


def compact_planning_candidate(value: Mapping[str, Any]) -> dict[str, Any] | None:
    compacts = compact_planning_candidates([value])
    return compacts[0] if compacts else None


def actionable_advancement(item: Mapping[str, Any], agent_id: str) -> bool:
    """Read the same Quota source facts for a planning packet and a full-lane wake."""
    from ..todos.contract import TODO_TASK_CLASS_ADVANCEMENT, normalize_todo_claimed_by
    from ..todos.todo_semantics import todo_item_is_actionable_open, todo_item_task_class

    owner = normalize_todo_claimed_by(item.get("claimed_by"))
    return (
        (owner is None or owner == agent_id)
        and todo_item_task_class(item) == TODO_TASK_CLASS_ADVANCEMENT
        and todo_item_is_actionable_open(item)
    )


def build_quota_planning_inventory_request(
    *,
    goal_id: str,
    selected: Mapping[str, Any] | None,
    agent_id: str | None,
    agent_todo_summary: Mapping[str, Any] | None,
    agent_todo_source_items: list[dict[str, Any]],
    capability_gate: Mapping[str, Any] | None,
    blocked_priority_fallback: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Adapt Python Todo sources into one TypeScript inventory request."""
    from ..todos.contract import TODO_TASK_CLASS_MONITOR, normalize_todo_claimed_by
    from ..todos.summary_item import compact_todo_summary_items
    from ..todos.todo_semantics import todo_item_task_class
    from .primary_action import protocol_action_text

    safe_agent_id = normalize_todo_claimed_by(agent_id)
    selected_sources, selected_texts = _prepare_planning_candidates(
        [selected] if selected is not None else []
    )
    if not goal_id or not safe_agent_id or not selected_sources:
        return None
    source_sources, source_texts = _prepare_planning_candidates(agent_todo_source_items)

    raw_runnable: list[dict[str, Any]] = []
    if isinstance(agent_todo_summary, Mapping):
        cap_cands = capability_gate.get("runnable_candidates") if isinstance(capability_gate, Mapping) else None
        buckets = (
            [cap_cands]
            if isinstance(cap_cands, list)
            else [
                agent_todo_summary[f]
                for f in ("active_next_action_executable_items", "first_executable_items", "executable_backlog_items")
                if isinstance(agent_todo_summary.get(f), list)
            ]
        )
        seen: set[str] = set()
        for items in buckets:
            for item in items:
                if not isinstance(item, Mapping):
                    continue
                cand = dict(item)
                if not actionable_advancement(cand, safe_agent_id):
                    continue
                tid = normalize_todo_id(cand.get("todo_id"))
                if not tid or not protocol_action_text(cand.get("text"), limit=500) or tid in seen:
                    continue
                seen.add(tid)
                raw_runnable.append(cand)
    runnable_sources, runnable_texts = _prepare_planning_candidates(raw_runnable)

    raw_unavail: list[dict[str, Any]] = []
    if isinstance(blocked_priority_fallback, Mapping):
        for item in blocked_priority_fallback.get("blocked_items") or []:
            if not isinstance(item, Mapping):
                continue
            cand = dict(item)
            cond = cand.get("resume_condition")
            if cand.get("resume_when") and cand.get("resume_ready") is False:
                reason = str((cond.get("availability_reason") if isinstance(cond, Mapping) else None) or "resume_condition_pending")
            elif todo_item_task_class(cand) == TODO_TASK_CLASS_MONITOR and cand.get("next_due_at"):
                reason = "scheduled_for_future"
            elif cand.get("status"):
                reason = f"status_{str(cand['status']).strip().lower()}"
            else:
                reason = "not_currently_executable"
            cand["availability_reason"] = reason
            raw_unavail.append(cand)
    unavail_sources, unavail_texts = _prepare_planning_candidates(raw_unavail)

    all_sources = [*selected_sources, *source_sources, *runnable_sources, *unavail_sources]
    all_texts = [*selected_texts, *source_texts, *runnable_texts, *unavail_texts]
    attached = _attach_candidate_metadata(all_sources, compact_todo_summary_items(all_sources, texts=all_texts))
    n0 = len(selected_sources)
    n1 = n0 + len(source_sources)
    n2 = n1 + len(runnable_sources)
    source_count = (
        sum(v for v in (agent_todo_summary.get("open_count"), agent_todo_summary.get("deferred_count")) if type(v) is int and v >= 0)
        if isinstance(agent_todo_summary, Mapping)
        else 0
    )
    return {
        "schema_version": TODO_PLANNING_INVENTORY_REQUEST_SCHEMA_VERSION,
        "goal_id": goal_id,
        "agent_id": safe_agent_id,
        "selected_todo": attached[0],
        "source_items": attached[n0:n1],
        "runnable_candidates": attached[n1:n2],
        "unavailable_higher_priority": attached[n2:],
        "source_context_todo_count": source_count,
    }


def build_quota_planning_packet(
    *,
    projection_enabled: bool,
    include_detail: bool,
    goal_id: str,
    selected: Mapping[str, Any] | None,
    agent_id: str | None,
    agent_todo_summary: Mapping[str, Any] | None,
    agent_todo_source_items: list[dict[str, Any]],
    capability_gate: Mapping[str, Any] | None,
    blocked_priority_fallback: Mapping[str, Any] | None,
    goal_frontier_projection: Mapping[str, Any] | None,
    replan_selection_context: Mapping[str, Any] | None = None,
    source_status: Mapping[str, Any] | None = None,
    planning_horizon_goal: bool = True,
    advancement_choice: Mapping[str, Any] | None = None,
    automatic_todo_ids: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Project every requested planning lens through one TypeScript request."""
    from ..coordination.coordination_state_contract_generated import (
        ACTION_PORTFOLIO_PLANNING_PACKET_REQUEST_SCHEMA,
        ACTION_PORTFOLIO_PLANNING_PACKET_RESULT_SCHEMA,
    )
    from ..effect_runtime import EffectRuntimeRejected, effect_runtime_result
    from .replan_context_codec import goal_context_facts

    if not isinstance(planning_horizon_goal, bool):
        raise ValueError("planning_horizon_goal must be a boolean")
    if not projection_enabled and not include_detail and replan_selection_context is None:
        return {}
    inventory_request = build_quota_planning_inventory_request(
        goal_id=goal_id, selected=selected, agent_id=agent_id,
        agent_todo_summary=agent_todo_summary, agent_todo_source_items=agent_todo_source_items,
        capability_gate=capability_gate, blocked_priority_fallback=blocked_priority_fallback,
    )
    if inventory_request is None:
        return {}
    gaps = goal_frontier_projection.get("acceptance_gaps") if isinstance(goal_frontier_projection, Mapping) else None
    goal_facts = (
        goal_context_facts(source_status, goal_id, (agent_todo_summary or {}).get("goal_acceptance_contract"))
        if planning_horizon_goal and source_status and source_status.get("registry") else None
    )
    try:
        projected = effect_runtime_result(
            "work_item.action_portfolio.project",
            {
                "schema_version": ACTION_PORTFOLIO_PLANNING_PACKET_REQUEST_SCHEMA,
                "planning_inventory_request": inventory_request,
                "projection_enabled": projection_enabled,
                **({"automatic_todo_ids": list(automatic_todo_ids)} if automatic_todo_ids else {}),
                **({"advancement_choice": advancement_choice} if advancement_choice else {}),
                "include_detail": include_detail,
                "acceptance_gaps": gaps if isinstance(gaps, list) else [],
                **({"goal_facts": goal_facts} if goal_facts is not None else {}),
                **({"replan_selection_context": dict(replan_selection_context)} if replan_selection_context is not None else {}),
            },
        )
    except EffectRuntimeRejected as exc:
        raise ValueError(str(exc)) from None
    if not isinstance(projected, Mapping) or projected.get("schema_version") != ACTION_PORTFOLIO_PLANNING_PACKET_RESULT_SCHEMA:
        raise RuntimeError("TypeScript quota planning packet shape mismatch")
    result: dict[str, Any] = {}
    for field in ("action_portfolio", "planning_horizon", "agent_todo_planning_inventory"):
        value = projected.get(field)
        if value is not None:
            if not isinstance(value, Mapping):
                raise TypeError(f"TypeScript quota planning packet {field} mismatch")
            result[field] = dict(value)
    return result


def qualify_action_selection_from_inventory(
    *,
    requested_todo_id: str,
    candidate: Mapping[str, Any] | None,
    source_items: list[dict[str, Any]],
    should_run: bool,
    normal_delivery_allowed: bool,
    delivery_preemptions: list[str],
    scoped_fallback_todo_id: str | None = None,
    quota_state: str | None = None,
    goal_health_ok: bool = False,
) -> dict[str, Any]:
    """Resolve the requested task class before invoking the typed selection reducer."""
    from ..coordination.coordination_state_contract_generated import (
        ACTION_PORTFOLIO_SELECTION_REQUEST_SCHEMA,
        ACTION_PORTFOLIO_SELECTION_RESULT_SCHEMA,
    )
    from ..effect_runtime import EffectRuntimeRejected, effect_runtime_result
    from ..todos.contract import normalize_todo_task_class

    requested_item = next(
        (item for item in source_items if normalize_todo_id(item.get("todo_id")) == requested_todo_id),
        None,
    )
    requested_task_class = (
        normalize_todo_task_class(
            requested_item.get("task_class"),
            text=str(requested_item.get("text") or ""),
            action_kind=requested_item.get("action_kind"),
        )
        if requested_item is not None
        else None
    )
    try:
        result = effect_runtime_result(
            "work_item.action_selection.qualify",
            {
                "schema_version": ACTION_PORTFOLIO_SELECTION_REQUEST_SCHEMA,
                "requested_todo_id": requested_todo_id,
                "candidate": compact_planning_candidate(candidate) if candidate is not None else None,
                "requested_task_class": requested_task_class,
                "should_run": should_run,
                "normal_delivery_allowed": normal_delivery_allowed,
                "delivery_preemptions": delivery_preemptions,
                "scoped_fallback_todo_id": scoped_fallback_todo_id,
                "quota_state": quota_state,
                "goal_health_ok": goal_health_ok,
            },
        )
    except EffectRuntimeRejected as exc:
        raise ValueError(str(exc)) from None
    if not isinstance(result, Mapping) or result.get("schema_version") != ACTION_PORTFOLIO_SELECTION_RESULT_SCHEMA:
        raise RuntimeError("TypeScript action-selection qualification shape mismatch")
    return dict(result)


def reconcile_retained_action_selection(
    *,
    retained_todo_id: str,
    projected_todo_id: str | None,
    effective_action: str,
    replan_obligation_id: str | None,
) -> dict[str, Any]:
    """Ask the typed owner whether a reentry may bind its new projection."""
    from ..effect_runtime import EffectRuntimeRejected, effect_runtime_result

    try:
        result = effect_runtime_result(
            "work_item.action_selection.reconcile_retained",
            {
                "schema_version": RETAINED_ACTION_SELECTION_REENTRY_REQUEST_SCHEMA_VERSION,
                "retained_todo_id": retained_todo_id,
                "projected_todo_id": projected_todo_id,
                "effective_action": effective_action,
                "replan_obligation_id": replan_obligation_id,
            },
        )
    except EffectRuntimeRejected as exc:
        raise ValueError(str(exc)) from None
    if not isinstance(result, Mapping) or result.get("schema_version") != RETAINED_ACTION_SELECTION_REENTRY_SCHEMA_VERSION:
        raise RuntimeError("TypeScript retained action-selection reentry shape mismatch")
    return dict(result)
