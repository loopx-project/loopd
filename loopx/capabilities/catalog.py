from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from ..extensions.runtime import extension_catalog_entries
from ..python_install_owner import inspect_cli_compatibility_distribution, monolithic_cli_available
from .explore.catalog_entry import EXPLORE_CATALOG_ENTRY
from .progress_review.catalog_entry import PROGRESS_REVIEW_CATALOG_ENTRY
from .goal_capability_organization.catalog_entry import GOAL_CAPABILITY_ORGANIZATION_CATALOG_ENTRY
from .turn_memory.catalog_entry import TURN_MEMORY_CATALOG_ENTRY
from .registry import CapabilityRegistry

CAPABILITY_CATALOG_SCHEMA_VERSION = "loopx_capability_catalog_v0"
CAPABILITY_OUTCOMES_SCHEMA_VERSION = "loopx_capability_outcomes_v0"
CAPABILITY_DETAIL_SCHEMA_VERSION = "loopx_capability_detail_v0"


BUILTIN_CAPABILITIES: tuple[dict[str, Any], ...] = (
    EXPLORE_CATALOG_ENTRY,
    PROGRESS_REVIEW_CATALOG_ENTRY,
    GOAL_CAPABILITY_ORGANIZATION_CATALOG_ENTRY,
    TURN_MEMORY_CATALOG_ENTRY,
)
# Preserve the original import surface while routing all reads through the registry.
CAPABILITIES = BUILTIN_CAPABILITIES


def _summary(record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "id": record["id"],
        "title": record["title"],
        "status": record["status"],
        "origin": record["origin"],
        "visibility": record["visibility"],
        "provider_id": record["provider_id"],
        "provider_state": record["provider_state"],
        "real_world_anchor": record["real_world_anchor"],
        "entry_command": record["entry_command"],
        "documentation_route": record.get("documentation_route"),
        "implemented_protocol_count": len(record.get("implemented_protocols") or []),
        "implementation_provider_count": len(
            record.get("implementation_providers") or []
        ),
        "smoke_count": len(record.get("smokes") or []),
        "next_real_step": record["next_real_step"],
    }


def _register_declared_implementation_providers(
    registry: CapabilityRegistry,
    record: Mapping[str, object],
) -> None:
    """Register implementation providers a builtin entry declares by id.

    A declared provider has no manifest or state file of its own: an npm
    plugin lives outside the Python extension lifecycle, and a bundled
    default-off provider such as the Git hook is installed per repository
    rather than per runtime. The owning capability declares the id so the
    catalog projects `declared=true` and `installed=enabled=ready=false`
    until a real lifecycle proves otherwise. Both origins take the same
    path; otherwise a builtin declaration leaks into the record as a raw
    dict with no `provider_state` and never reaches the provider list.
    """

    implementations = record.get("implementation_providers") or []
    if not isinstance(implementations, Iterable):
        raise ValueError("implementation_providers must be iterable")
    for implementation in implementations:
        if not isinstance(implementation, Mapping):
            continue
        origin = str(implementation.get("origin") or "")
        if origin not in {"builtin", "extension"}:
            raise ValueError(
                f"capability `{record['id']}` declares implementation provider "
                f"`{implementation.get('provider_id')}` with unsupported origin "
                f"`{origin}`"
            )
        provider_id = str(implementation["provider_id"])
        if not any(provider["id"] == provider_id for provider in registry.providers()):
            registry.register_provider(
                {
                    "id": provider_id,
                    "origin": origin,
                    "declared": True,
                    "installed": False,
                    "enabled": False,
                    "ready": False,
                }
            )
        registry.register_implementation(
            {
                "capability_id": record["id"],
                "provider_id": provider_id,
                "protocol": implementation["protocol"],
                "package": implementation.get("package"),
                "status": implementation.get("status"),
            }
        )


def _register_companion_provider(registry: CapabilityRegistry, state: Mapping[str, Any]) -> str:
    provider_id = str(state["distribution"])
    registry.register_provider(
        {
            "id": provider_id,
            "origin": "builtin",
            "installed": state["installed"],
            "ready": state["ready"],
            **{
                key: value for key, value in (
                    ("version", state["version"]),
                    ("core_version", state["core_version"]),
                    ("unavailable_reason", state["reason"]),
                ) if value is not None
            },
        }
    )
    return provider_id


def build_capability_registry(
    extension_manifest_paths: Iterable[str | Path] = (),
    *,
    extension_state_file: str | Path | None = None,
) -> CapabilityRegistry:
    registry = CapabilityRegistry()
    registry.register_provider(
        {
            "id": "loopx-core",
            "origin": "builtin",
            "declared": True,
            "installed": True,
            "enabled": True,
            "ready": True,
        }
    )
    for record in BUILTIN_CAPABILITIES:
        registry.register_capability(record)
    for record in BUILTIN_CAPABILITIES:
        _register_declared_implementation_providers(registry, record)
    for manifest in extension_catalog_entries(
        extension_manifest_paths,
        state_file=extension_state_file,
    ):
        registry.register_provider(manifest["provider"])
        for record in manifest["capabilities"]:
            registry.register_capability(record)
        for implementation in manifest["implementations"]:
            registry.register_implementation(implementation)
    return registry


def capability_ids(
    extension_manifest_paths: Iterable[str | Path] = (),
    *,
    include_internal: bool = False,
    extension_state_file: str | Path | None = None,
) -> list[str]:
    return build_capability_registry(
        extension_manifest_paths,
        extension_state_file=extension_state_file,
    ).capability_ids(include_internal=include_internal)


def get_capability(
    capability_id: str,
    extension_manifest_paths: Iterable[str | Path] = (),
    *,
    include_internal: bool = False,
    extension_state_file: str | Path | None = None,
) -> dict[str, Any]:
    return build_capability_registry(
        extension_manifest_paths,
        extension_state_file=extension_state_file,
    ).get(
        capability_id,
        include_internal=include_internal,
    )


# These entry commands use the full parser even though their providers are
# available to Core in-process. Do not infer routing from command examples.
_FULL_CLI_ENTRY_IDS: frozenset[str] = frozenset()


def _annotate_entry_commands(records: Iterable[dict[str, object]]) -> None:
    affected = [record for record in records if record["id"] in _FULL_CLI_ENTRY_IDS]
    if not affected or monolithic_cli_available():
        return
    state = inspect_cli_compatibility_distribution()
    if state["ready"]:
        return
    hint = (
        "The entry command requires the ordinary LoopX installation."
        if not state["installed"]
        else "The entry command requires a working loopx-cli-compat installation. "
        "Run loopx doctor --installation-only --deep."
    )
    for record in affected:
        record["entry_command_unavailable_reason"] = state["reason"]
        record["next_real_step"] = f"{hint} {record['next_real_step']}"


def _render_entry(record: Mapping[str, object]) -> str:
    reason = record.get("entry_command_unavailable_reason")
    label = f"entry unavailable ({reason})" if reason else "entry"
    return f"- {label}: `{record.get('entry_command')}`"


def build_capability_catalog_packet(
    extension_manifest_paths: Iterable[str | Path] = (),
    *,
    extension_state_file: str | Path | None = None,
    outcomes_page: int | None = None,
) -> dict[str, Any]:
    registry = build_capability_registry(
        extension_manifest_paths,
        extension_state_file=extension_state_file,
    )
    if outcomes_page is not None:
        # Browse declarations without ranking them or expanding every provider.
        ids = registry.capability_ids()
        size = 8
        start = (outcomes_page - 1) * size
        if outcomes_page < 1 or (start and start >= len(ids)):
            raise ValueError("--outcomes page is outside the public capability catalog")
        records = [registry.get(key) for key in ids[start : start + size]]
        _annotate_entry_commands(records)
        return {
            "ok": True,
            "schema_version": CAPABILITY_OUTCOMES_SCHEMA_VERSION,
            "read_only": True,
            "execution_authorized": False,
            "page": outcomes_page,
            "next_page": outcomes_page + 1 if start + size < len(ids) else None,
            "total": len(ids),
            "capabilities": [
                {
                    "id": record["id"],
                    "user_value": record["user_value"],
                    "provider_ready": record["provider_state"]["ready"],
                    "entry_command_unavailable_reason": record.get("entry_command_unavailable_reason"),
                }
                for record in records
            ],
        }
    capabilities = [_summary(record) for record in registry.records()]
    _annotate_entry_commands(capabilities)
    return {
        "ok": True,
        "schema_version": CAPABILITY_CATALOG_SCHEMA_VERSION,
        "capabilities": capabilities,
        "providers": registry.providers(),
    }


def build_capability_detail_packet(
    capability_id: str,
    extension_manifest_paths: Iterable[str | Path] = (),
    *,
    extension_state_file: str | Path | None = None,
) -> dict[str, Any]:
    record = get_capability(
        capability_id,
        extension_manifest_paths,
        extension_state_file=extension_state_file,
    )
    _annotate_entry_commands([record])
    return {
        "ok": True,
        "schema_version": CAPABILITY_DETAIL_SCHEMA_VERSION,
        "capability": record,
    }


def render_capability_catalog_markdown(payload: dict[str, Any]) -> str:
    if payload.get("schema_version") == CAPABILITY_OUTCOMES_SCHEMA_VERSION:
        lines = [
            f"# Capability outcomes · page {payload['page']} · {payload['total']} public capabilities",
            "",
            "Read-only declarations. Check `capability show <id>` and Goal permissions before use.",
            "",
        ]
        for item in payload["capabilities"]:
            note = item["entry_command_unavailable_reason"]
            if not item["provider_ready"]:
                note = "provider unavailable"
            suffix = f" ({note})" if note else ""
            value = " ".join(item["user_value"].split())
            lines.append(f"- `{item['id']}`{suffix} — {value}")
        if payload["next_page"] is not None:
            lines.extend(["", f"Continue with `capability list --outcomes {payload['next_page']}` on the same route."])
        return "\n".join(lines) + "\n"
    lines = ["# LoopX Capabilities", ""]
    for item in payload.get("capabilities") or []:
        if not isinstance(item, Mapping):
            continue
        lines.extend(
            [
                f"## {item.get('id')}: {item.get('title')}",
                "",
                f"- status: `{item.get('status')}`",
                f"- provider: `{item.get('provider_id')}` ({item.get('origin')})",
                f"- provider_state: `{item.get('provider_state')}`",
                f"- visibility: `{item.get('visibility')}`",
                f"- anchor: {item.get('real_world_anchor')}",
                _render_entry(item),
                f"- implemented_protocol_count: `{item.get('implemented_protocol_count')}`",
                f"- implementation_provider_count: `{item.get('implementation_provider_count')}`",
                f"- smoke_count: `{item.get('smoke_count')}`",
                f"- next: {item.get('next_real_step')}",
                "",
            ]
        )
    return "\n".join(lines).rstrip() + "\n"


def render_capability_detail_markdown(payload: dict[str, Any]) -> str:
    record = payload.get("capability")
    if not isinstance(record, Mapping):
        return "# LoopX Capability\n\nNo capability found.\n"
    lines = [
        f"# LoopX Capability: {record.get('title')}",
        "",
        f"- id: `{record.get('id')}`",
        f"- status: `{record.get('status')}`",
        f"- provider: `{record.get('provider_id')}` ({record.get('origin')})",
        f"- provider_state: `{record.get('provider_state')}`",
        f"- visibility: `{record.get('visibility')}`",
        f"- anchor: {record.get('real_world_anchor')}",
        f"- value: {record.get('user_value')}",
        _render_entry(record),
        "",
        "## Commands",
        "",
    ]
    for item in record.get("commands") or []:
        if not isinstance(item, Mapping):
            continue
        lines.extend(
            [
                f"- `{item.get('command')}`",
                f"  - purpose: {item.get('purpose')}",
                f"  - boundary: {item.get('write_boundary')}",
            ]
        )
    agent_usage = record.get("agent_usage")
    if isinstance(agent_usage, Mapping):
        lines.extend(["", "## Agent Usage", ""])
        start_hint = agent_usage.get("benchmark_start_hint") or agent_usage.get(
            "start_hint"
        )
        if start_hint:
            lines.extend([str(start_hint), ""])
        for step in agent_usage.get("required_sequence") or []:
            lines.append(f"- `{step}`")
        board_commands = agent_usage.get("board_commands")
        if isinstance(board_commands, Mapping):
            lines.append("")
            for name, command in board_commands.items():
                lines.append(f"- {name}: `{command}`")
        selection_rule = agent_usage.get("selection_rule")
        if selection_rule:
            lines.extend(["", f"- selection rule: {selection_rule}"])
    lines.extend(["", "## Implemented Protocols", ""])
    for item in record.get("implemented_protocols") or []:
        if not isinstance(item, Mapping):
            continue
        lines.append(
            f"- `{item.get('schema_version')}` in `{item.get('module')}` "
            f"([{item.get('doc')}]({item.get('doc')}))"
        )
    lines.extend(["", "## Smokes", ""])
    for smoke in record.get("smokes") or []:
        lines.append(f"- `{smoke}`")
    lines.extend(["", "## Boundaries", ""])
    for boundary in record.get("boundaries") or []:
        lines.append(f"- {boundary}")
    lines.extend(["", "## Next Real Step", "", str(record.get("next_real_step"))])
    return "\n".join(lines).rstrip() + "\n"
