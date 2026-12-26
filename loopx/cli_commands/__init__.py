"""Modular CLI command registrations.

Command modules expose two small functions:

- ``register_*_command(subparsers)`` wires argparse for one command group.
- ``handle_*_command(args, print_payload)`` executes the parsed command.

The top-level CLI keeps global options, registry fallback, and dispatch order.

The historical function re-exports remain available, but each requested symbol
loads only its owning command submodule rather than importing every CLI command.
"""

from importlib import import_module

_EXPORT_SUBMODULES: dict[str, str] = {
    "handle_turn_command": "turn",
    "register_turn_commands": "turn",
    "handle_host_mode_plan_command": "host_mode_plan",
    "register_host_mode_plan_command": "host_mode_plan",
    "handle_bootstrap_connect_command": "bootstrap_connect",
    "register_bootstrap_connect_command": "bootstrap_connect",
    "handle_authority_archive_command": "authority_archive",
    "register_authority_archive_command": "authority_archive",
    "handle_coordination_shadow_command": "coordination_shadow",
    "register_coordination_shadow_command": "coordination_shadow",
    "handle_capability_command": "capability",
    "register_capability_commands": "capability",
    "handle_extension_command": "extension",
    "register_extension_commands": "extension",
    "handle_doctor_command": "doctor",
    "register_doctor_command": "doctor",
    "handle_handoff_mode_command": "handoff_mode",
    "register_handoff_mode_command": "handoff_mode",
    "handle_history_command": "history",
    "register_history_command": "history",
    "handle_project_lifecycle_command": "project_lifecycle",
    "register_project_lifecycle_commands": "project_lifecycle",
    "handle_project_command": "project",
    "register_project_commands": "project",
    "handle_quota_command": "quota",
    "register_quota_command": "quota",
    "handle_registry_admin_command": "registry_admin",
    "register_registry_admin_commands": "registry_admin",
    "handle_slash_commands_command": "slash_commands",
    "register_slash_commands_command": "slash_commands",
    "handle_codex_cli_bootstrap_message_command": "starter_bootstrap",
    "handle_loopx_bootstrap_command_pack_command": "starter_bootstrap",
    "handle_new_project_prompt_command": "starter_bootstrap",
    "handle_starter_bootstrap_command": "starter_bootstrap",
    "register_starter_bootstrap_commands": "starter_bootstrap_registration",
    "handle_summary_all_command": "summary_all",
    "register_summary_all_command": "summary_all",
    "handle_check_command": "status",
    "handle_diagnose_command": "status",
    "handle_review_packet_command": "status",
    "handle_status_command": "status",
    "register_status_commands": "status",
    "handle_support_control_command": "support_control",
    "register_support_control_commands": "support_control",
    "handle_authority_shadow_command": "authority_shadow",
    "register_authority_shadow_command": "authority_shadow",
    "handle_task_lease_command": "task_lease",
    "register_task_lease_command": "task_lease",
    "handle_todo_command": "todo",
    "register_todo_command": "todo_registration",
    "handle_version_command": "version",
    "register_version_command": "version",
    "handle_usage_ping_command": "usage_ping",
    "register_usage_ping_command": "usage_ping",
    "handle_workflow_skills_command": "workflow_skills",
    "register_workflow_skills_command": "workflow_skills",
}

__all__ = sorted(_EXPORT_SUBMODULES)


def __getattr__(name: str) -> object:
    module_name = _EXPORT_SUBMODULES.get(name)
    if module_name is None or name not in __all__:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(f".{module_name}", __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
