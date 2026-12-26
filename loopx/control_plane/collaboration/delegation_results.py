"""Version-bound result use; host IO around the typed adoption decision.

Only the requester's existing operations are addressable. These observations do
not promote a Goal or attest to a model's reasoning or the truth of an artifact.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import stat
import time
from collections import deque

from .inbox import _entry, _read, _root, _write
from .peers import input_readiness, require_operation_id, return_result
from ..content_digest import BARE_SHA256_PATTERN
from ..effect_runtime import (
    EffectRuntimeRemoteError,
    effect_runtime_request_scope,
    effect_runtime_result,
)
from ...file_lock import exclusive_file_lock
import re

_DELEGATION_RESULT_USE_MAX_OPERATIONS = 64
_DELEGATION_RESULT_USE_MAX_DEPTH = 16
_DELEGATION_RESULT_USE_MAX_SECONDS = 15
_DELEGATION_OP_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,159}$")


def _artifacts(binding):
    """Bounded host IO; the typed owner decides version/check relationships."""
    workspace = Path(binding["workspace"]).resolve()
    artifacts = []
    for ref in binding["output_refs"]:
        path = workspace / ref
        if not path.resolve().is_relative_to(workspace) or path.is_symlink() or not path.is_file():
            raise ValueError("delegation artifact unavailable or outside workspace")
        if path.stat().st_size > 128_000:
            raise ValueError("delegation artifact exceeds bounded return size")
        with os.fdopen(os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)
                             | getattr(os, "O_NOFOLLOW", 0)), "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ValueError("delegation artifact must be a regular file")
            content = stream.read(128_001)
        if len(content) > 128_000:
            raise ValueError("delegation artifact exceeds bounded return size")
        artifacts.append({"ref": ref, "sha256": hashlib.sha256(content).hexdigest(),
                          "text": content.decode("utf-8")})
    if len(json.dumps(artifacts).encode()) > 64_000:
        raise ValueError("delegation aggregate return exceeds limit")
    return artifacts


def accepted_result(service, binding):
    with effect_runtime_request_scope():
        before = _artifacts(binding)
        validation = service._validate(binding)  # Executes the current canonical rules.
        after = _artifacts(binding)
        observation = effect_runtime_result("collaboration.delegation.checked_artifacts", {
            "binding": binding, "plan": validation["plan"],
            "before": [{"ref": row["ref"], "sha256": row["sha256"]} for row in before],
            "after": [{"ref": row["ref"], "sha256": row["sha256"]} for row in after],
            "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        })
        return {"artifacts": after, "validation": observation}


def publish_accepted_conclusion(service, binding, request_id, artifacts):
    conclusion = _root(service.root) / "replies" / request_id / "conclusion.json"
    try:
        _read(conclusion)
    except FileNotFoundError:
        return_result(
            service.root, service.goal_id, binding["agent_id"], request_id,
            json.dumps({
                "todo_id": binding["todo_id"], "status": "accepted",
                "artifacts": [{k: v for k, v in item.items() if k != "text"} for item in artifacts],
            }),
            registry=service.registry, caller_goal_ref=service._caller_goal_ref(),
        )


def operation_brief(service, row):
    from .goal_instance_scope import collaboration_goal_scope, decide_collaboration_lifecycle

    identity = row["identity"]
    with collaboration_goal_scope(service.registry, goal_id=service.goal_id, agents=(),
            caller_goal_ref=service._caller_goal_ref()) as scope:
        try:
            entry = _entry(service.root, service.goal_id, identity["binding"]["agent_id"], identity["request_id"], scope=scope)
        except OSError as exc:
            raise ValueError("delegation request brief unavailable for the captured Goal instance") from exc
        decide_collaboration_lifecycle(scope, operation="history_inspect", record=entry)
        return entry["brief"]


class _ResultUseRead:
    """One admission's authorized host IO, with no eligibility decision cache."""

    def __init__(self, service):
        self.service = service
        self.limits = {
            "max_operations": _DELEGATION_RESULT_USE_MAX_OPERATIONS,
            "max_depth": _DELEGATION_RESULT_USE_MAX_DEPTH,
            "max_seconds": _DELEGATION_RESULT_USE_MAX_SECONDS,
        }
        self.deadline = time.monotonic() + self.limits["max_seconds"]
        self.nodes = {}
        self.truncated = False

    def inputs(self, binding, brief):
        inputs = [item for item in brief["inputs"] if "delegation" in item]
        if not inputs:
            return []
        materials = input_readiness(
            self.service.registry, self.service.goal_id, {"inputs": inputs},
            workspace=binding["workspace"], configured_workspace=True,
        )
        return [{**item["delegation"], "sha256": item["sha256"], "input_ref": item["ref"],
                 "input_available": material["status"] == "available"}
                for item, material in zip(inputs, materials, strict=True)]

    def collect(self, roots):
        pending = deque((item["operation_id"], 1) for item in roots)
        while pending:
            operation, depth = pending.popleft()
            if operation in self.nodes:
                continue
            if (len(self.nodes) >= self.limits["max_operations"]
                    or depth > self.limits["max_depth"] or time.monotonic() >= self.deadline):
                self.truncated = True
                continue
            # path/_bound enforce the requester's existing operation grant.
            node = {"operation_id": operation, "accepted": False, "artifacts": [], "inputs": []}
            self.nodes[operation] = node
            try:
                source = self.service._read_current(operation)
                row = _read(self.service.path(operation))
                binding = self.service._bound(row)
                node.update(accepted=source["status"] == "accepted",
                            artifacts=[{"ref": item["ref"], "sha256": item["sha256"]}
                                       for item in source.get("artifacts", [])],
                            inputs=self.inputs(binding, operation_brief(self.service, row)))
                pending.extend((item["operation_id"], depth + 1) for item in node["inputs"])
            except (OSError, ValueError, KeyError, EffectRuntimeRemoteError):
                # Only the typed owner interprets unavailable observations.
                # Private paths, validator output and exception text never escape.
                node.update(accepted=False, artifacts=[], inputs=[])
        if time.monotonic() > self.deadline:
            self.truncated = True

    def qualify(self, roots):
        return _qualify_delegation_result_use(roots, list(self.nodes.values()), self.truncated)


def _qualify_delegation_result_use(roots: list[dict[str, object]], raw_nodes: list[dict[str, object]], truncated: bool) -> dict[str, object]:
    def _req(cond: bool, msg: str) -> None:
        if not cond:
            raise ValueError(msg)

    def _op(v: object) -> str:
        _req(isinstance(v, str) and bool(_DELEGATION_OP_ID_RE.match(v)), "valid delegation operation required")
        return str(v)

    def _ref(v: object) -> str:
        _req(isinstance(v, str) and 0 < len(v) <= 1024 and not v.startswith("/") and "\\" not in v and ".." not in v.split("/"),
             "local delegation artifact reference required")
        return str(v)

    def _ver(v: object) -> str:
        _req(isinstance(v, str) and bool(BARE_SHA256_PATTERN.match(v)), "delegation version required")
        return str(v)

    def _parse_inputs(val: object) -> list[dict[str, object]]:
        _req(isinstance(val, list) and len(val) <= 32, "bounded delegation inputs required")
        out = []
        for row in val:
            _req(isinstance(row, dict) and isinstance(row.get("input_available"), bool), "current input observation required")
            out.append({
                "operation_id": _op(row.get("operation_id")), "ref": _ref(row.get("ref")),
                "sha256": _ver(row.get("sha256")), "input_ref": _ref(row.get("input_ref")),
                "input_available": row["input_available"],
            })
        return out

    parsed_roots = _parse_inputs(roots)
    _req(isinstance(raw_nodes, list) and len(raw_nodes) <= _DELEGATION_RESULT_USE_MAX_OPERATIONS,
         "bounded delegation source observations required")
    nodes: dict[str, dict[str, object]] = {}
    for row in raw_nodes:
        _req(isinstance(row, dict), "delegation source observation must be an object")
        op_id = _op(row.get("operation_id"))
        _req(op_id not in nodes, "duplicate delegation source observation")
        arts = row.get("artifacts")
        _req(isinstance(row.get("accepted"), bool) and isinstance(arts, list) and len(arts) <= 20,
             "current source acceptance and artifacts required")
        nodes[op_id] = {
            "operation_id": op_id, "accepted": row["accepted"],
            "artifacts": [{"ref": _ref(a.get("ref")), "sha256": _ver(a.get("sha256"))} for a in arts if isinstance(a, dict)],
            "inputs": _parse_inputs(row.get("inputs")),
        }
    checked: set[str] = set()
    complete: set[str] = set()
    visiting: set[str] = set()

    def _unavail(reason: str, path: list[str], **extra: object) -> dict[str, object]:
        return {
            "state": "unavailable", "reason": reason,
            **({"blocking_operation_id": path[-1]} if path else {}),
            "path": path, "checked_operation_count": len(checked), **extra,
        }

    def _visit(inp: dict[str, object], path: list[str]) -> dict[str, object] | None:
        if not inp["input_available"]:
            return _unavail("input_unavailable", path, blocking_input_ref=inp["input_ref"])
        op_id = str(inp["operation_id"])
        nxt = [*path, op_id]
        if len(nxt) > _DELEGATION_RESULT_USE_MAX_DEPTH:
            return _unavail("verification_budget_exhausted", nxt)
        if op_id in visiting:
            return _unavail("dependency_cycle", nxt)
        source = nodes.get(op_id)
        if source is None:
            return _unavail("verification_budget_exhausted" if truncated else "source_unavailable", nxt)
        checked.add(op_id)
        if not source["accepted"]:
            return _unavail("source_unavailable", nxt)
        if not any(a["ref"] == inp["ref"] and a["sha256"] == inp["sha256"] for a in source["artifacts"]):
            return _unavail("source_version_changed", nxt)
        if op_id in complete:
            return None
        visiting.add(op_id)
        for anc in source["inputs"]:
            fail = _visit(anc, nxt)
            if fail is not None:
                return fail
        visiting.remove(op_id)
        complete.add(op_id)
        return None

    for inp in parsed_roots:
        fail = _visit(inp, [])
        if fail is not None:
            return fail
    if truncated:
        return _unavail("verification_budget_exhausted", [str(parsed_roots[0]["operation_id"])] if parsed_roots else [])
    return {"state": "current", "checked_operation_count": len(checked)}


def _dependency_observation(service, binding, brief):
    if not any("delegation" in item for item in brief["inputs"]):
        return [], None  # Ordinary reads preserve their existing wire shape.
    with effect_runtime_request_scope():
        current = _ResultUseRead(service)
        roots = current.inputs(binding, brief)
        current.collect(roots)
        links = []
        for item in roots:
            decision = current.qualify([item])
            links.append({key: value for key, value in item.items() if key != "input_available"}
                         | {"state": decision["state"]})
        # Account for time spent qualifying links before the admission decision.
        current.truncated |= time.monotonic() >= current.deadline
        aggregate = current.qualify(roots)
        if current.truncated:
            for link in links:
                link["state"] = aggregate["state"]
        return links, aggregate


def require_dependencies(service, binding, brief):
    _, aggregate = _dependency_observation(service, binding, brief)
    if aggregate is not None and aggregate["state"] != "current":
        raise ValueError("delegation input version unavailable; reconcile source and receiver input")


def adoption_evidence(service, operation_id, consumer_operation_id):
    require_operation_id(operation_id)
    require_operation_id(consumer_operation_id)
    source = service._read_current(operation_id)
    consumer = service._read_current(consumer_operation_id)
    row = _read(service.path(consumer_operation_id))
    binding = service._bound(row)
    brief = operation_brief(service, row)
    links, aggregate = _dependency_observation(service, binding, brief)
    return effect_runtime_result("collaboration.delegation.adoption", {
        "source": source, "consumer": consumer, "inputs": brief["inputs"],
        "inputs_current": bool(links) and aggregate["state"] == "current",
    })


def adopt_result(service, operation_id, consumer_operation_id):
    path = service.path(require_operation_id(operation_id))
    # Accepted rows are terminal; serialize with the original worker and other decisions.
    with exclusive_file_lock(path):
        evidence = adoption_evidence(service, operation_id, consumer_operation_id)
        row = _read(path)
        service._bound(row, require_active=True)
        records = row.setdefault("adoptions", [])
        previous = next((item for item in records if item["consumer_operation_id"] == consumer_operation_id), None)
        if previous is not None and previous != evidence:
            raise ValueError("adoption evidence changed; reconcile original executions")
        if previous is None:
            if len(records) >= 12:
                raise ValueError("delegation adoption record limit reached")
            records.append(evidence)
            _write(path, row)
    return service.read(operation_id)


def result_relationships(service, operation_id):
    row = _read(service.path(operation_id))
    binding = service._bound(row)
    links, current_use = _dependency_observation(service, binding, operation_brief(service, row))
    adoptions = []
    for recorded in row.get("adoptions", []):
        current = False
        try:
            current = adoption_evidence(service, operation_id, recorded["consumer_operation_id"]) == recorded
        except (OSError, ValueError, KeyError, EffectRuntimeRemoteError):
            pass
        adoptions.append({**recorded, "requester_agent_id": service.agent_id,
                          "state": "current" if current else "unavailable"})
    # Preserve feature-off shape; ordinary reads never gain an inferred relationship.
    return {**({"dependencies": links, "current_use": current_use} if links else {}),
            **({"adoptions": adoptions} if adoptions else {})}
