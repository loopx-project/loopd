from __future__ import annotations

if __name__ == "__main__":
    from .entrypoint import main as _entrypoint_main

    raise SystemExit(_entrypoint_main())

import argparse
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import argparse

from .capabilities.machine_configuration.cli import (
    handle_machine_configuration_command,
    register_machine_configuration_commands,
)
from .capabilities.multi_subagent.cli import (
    handle_native_child_command,
    register_native_child_commands,
)
from .cli_commands import (
    handle_authority_shadow_command,
    handle_capability_command,
    handle_history_command,
    handle_project_command,
    handle_registry_admin_command,
    handle_support_control_command,
    handle_usage_ping_command,
    handle_version_command,
    handle_workflow_skills_command,
    register_authority_archive_command,
    register_authority_shadow_command,
    register_bootstrap_connect_command,
    register_capability_commands,
    register_coordination_shadow_command,
    register_doctor_command,
    register_extension_commands,
    register_handoff_mode_command,
    register_history_command,
    register_host_mode_plan_command,
    register_project_commands,
    register_project_lifecycle_commands,
    register_quota_command,
    register_registry_admin_commands,
    register_slash_commands_command,
    register_starter_bootstrap_commands,
    register_status_commands,
    register_summary_all_command,
    register_support_control_commands,
    register_task_lease_command,
    register_todo_command,
    register_turn_commands,
    register_usage_ping_command,
    register_version_command,
    register_workflow_skills_command,
)
from .cli_commands.agent_capabilities import register_agent_capabilities
from .cli_commands.agent_context import register_agent_context
from .cli_commands.agent_directory import register_agent_directory
from .cli_commands.automation_cadence import (
    handle_automation_cadence_command,
    register_automation_cadence_command,
)
from .cli_commands.delegation import register_delegation
from .cli_commands.goal_acceptance import register_goal_acceptance_command
from .cli_commands.goal_amendment_proposal import (
    handle_goal_amendment_proposal_command,
    register_goal_amendment_proposal_command,
)
from .cli_commands.goal_direction import handle_goal_direction, register_goal_direction
from .cli_commands.remote_authority import (
    handle_remote_authority_command,
    register_remote_authority_command,
)
from .cli_commands.shared_goal_alignment import (
    handle_shared_goal_alignment_command,
    register_shared_goal_alignment_command,
)
from .cli_commands.spend_ceiling import (
    handle_spend_ceiling_command,
    register_spend_ceiling_command,
)
from .cli_commands.todo_continuation import register_todo_continuation
from .cli_runtime import (
    LoopXArgumentParser,
    add_subcommand_format,
    build_cli_parser,
    cli_invocation_route,
    dispatch_common_command,
    enforce_native_controller_guard,
    output_format,
    parse_cli_args,
    print_payload,
    resolve_cli_registry,
    resolve_global_output_format,
    user_supplied_registry,
)
from .help_surface import (
    register_command_reference,
    render_concise_help,
    top_level_help_requested,
)
from .paths import effective_runtime_root


def build_parser() -> LoopXArgumentParser:
    parser, sub = build_cli_parser()

    register_version_command(sub, add_subcommand_format)
    register_command_reference(sub)
    register_bootstrap_connect_command(sub)
    register_starter_bootstrap_commands(sub)
    register_doctor_command(sub, add_subcommand_format)
    register_usage_ping_command(sub, add_subcommand_format)
    register_support_control_commands(sub, add_subcommand_format)
    register_capability_commands(sub, add_subcommand_format)
    register_extension_commands(sub, add_subcommand_format)
    register_machine_configuration_commands(sub, add_subcommand_format)
    register_turn_commands(sub, add_subcommand_format)
    register_host_mode_plan_command(sub, add_subcommand_format)
    register_project_commands(sub, add_subcommand_format)
    register_registry_admin_commands(sub)
    register_history_command(sub)
    register_project_lifecycle_commands(sub, add_subcommand_format)
    register_delegation(sub, add_subcommand_format)
    register_agent_capabilities(sub, add_subcommand_format)
    register_agent_context(sub, add_subcommand_format)
    register_native_child_commands(sub, add_subcommand_format)
    register_agent_directory(sub, add_subcommand_format)
    register_status_commands(sub, add_subcommand_format)
    register_summary_all_command(sub, add_subcommand_format)
    register_slash_commands_command(sub, add_subcommand_format)
    register_workflow_skills_command(sub, add_subcommand_format)
    register_todo_command(sub, add_subcommand_format)
    register_coordination_shadow_command(sub, add_subcommand_format)
    register_automation_cadence_command(sub, add_subcommand_format)
    register_spend_ceiling_command(sub, add_subcommand_format)
    register_authority_archive_command(sub, add_subcommand_format)
    register_remote_authority_command(sub, add_subcommand_format)
    register_task_lease_command(sub, add_subcommand_format)
    register_authority_shadow_command(sub, add_subcommand_format)
    register_todo_continuation(sub, add_subcommand_format)
    register_handoff_mode_command(sub, add_subcommand_format)
    register_shared_goal_alignment_command(sub, add_subcommand_format)
    register_goal_acceptance_command(sub, add_subcommand_format)
    register_goal_amendment_proposal_command(sub, add_subcommand_format)
    register_goal_direction(sub, add_subcommand_format)
    register_quota_command(sub)

    return parser


def main(argv: list[str] | None = None) -> int:
    raw_argv = sys.argv[1:] if argv is None else list(argv)
    with cli_invocation_route(raw_argv):
        return _main(argv)


def _main(argv: list[str] | None = None) -> int:
    raw_argv = sys.argv[1:] if argv is None else list(argv)
    if top_level_help_requested(raw_argv):
        print(render_concise_help(sys.argv[0] if argv is None else "loopx"), end="")
        return 0
    parser = build_parser()
    args = parse_cli_args(parser, raw_argv)
    from .control_plane.effect_runtime import effect_runtime_request_scope

    with effect_runtime_request_scope():
        return _dispatch_parsed_cli(args, raw_argv)


def _dispatch_parsed_cli(args: argparse.Namespace, raw_argv: list[str]) -> int:
    from .usage_ping import select_operation

    select_operation(args)
    args.format = resolve_global_output_format(args)
    guard_result = enforce_native_controller_guard(args)
    if guard_result is not None:
        return guard_result
    registry_path, registry_was_configured = resolve_cli_registry(args, raw_argv)

    common_command_result = dispatch_common_command(
        args,
        registry_path=registry_path,
        allow_missing_registry=not user_supplied_registry(raw_argv),
        registry_was_configured=registry_was_configured,
    )
    if common_command_result is not None:
        return common_command_result

    version_result = handle_version_command(args, output_format=output_format, print_payload=print_payload)
    if version_result is not None:
        return version_result

    from .cli_commands.starter_bootstrap import handle_starter_bootstrap_command

    starter_bootstrap_result = handle_starter_bootstrap_command(
        args, print_payload,
    )
    if starter_bootstrap_result is not None:
        return starter_bootstrap_result

    workflow_skills_result = handle_workflow_skills_command(
        args,
        output_format=output_format,
        print_payload=print_payload,
    )
    if workflow_skills_result is not None:
        return workflow_skills_result

    if args.command == "usage-ping":
        return handle_usage_ping_command(args, print_payload)

    remote_authority_result = handle_remote_authority_command(
        args, registry_path=registry_path, print_payload=print_payload, output_format=output_format,
    )
    if remote_authority_result is not None:
        return remote_authority_result

    support_control_result = handle_support_control_command(
        args,
        registry_path=registry_path,
        registry_was_supplied=user_supplied_registry(raw_argv),
        print_payload=print_payload,
        output_format=output_format,
    )
    if support_control_result is not None:
        return support_control_result

    capability_result = handle_capability_command(
        args,
        registry_path=registry_path,
        registry_was_configured=registry_was_configured,
        runtime_root_arg=args.runtime_root,
        output_format=output_format,
        print_payload=print_payload,
    )
    if capability_result is not None:
        return capability_result

    project_result = handle_project_command(
        args,
        registry_path=registry_path,
        runtime_root_arg=args.runtime_root,
        output_format=output_format,
        print_payload=print_payload,
    )
    if project_result is not None:
        return project_result

    machine_configuration_result = handle_machine_configuration_command(
        args,
        runtime_root_arg=args.runtime_root,
        registry_path=registry_path,
        output_format=output_format,
        print_payload=print_payload,
    )
    if machine_configuration_result is not None:
        return machine_configuration_result

    registry_admin_result = handle_registry_admin_command(
        args,
        registry_path=registry_path,
        print_payload=print_payload,
        registry_was_supplied=registry_was_configured,
    )
    if registry_admin_result is not None:
        return registry_admin_result

    if args.command == "history":
        return handle_history_command(
            args,
            registry_path=registry_path,
            runtime_root_arg=args.runtime_root,
            print_payload=print_payload,
        )

    if args.command == "native-child":
        return handle_native_child_command(
            args, registry_path, effective_runtime_root(registry_path, args.runtime_root),
            print_payload, output_format,
        )

    cadence_result = handle_automation_cadence_command(
        args, registry_path=registry_path, runtime_root_arg=args.runtime_root,
        print_payload=print_payload, output_format=output_format,
    )
    if cadence_result is not None:
        return cadence_result

    spend_result = handle_spend_ceiling_command(
        args, registry_path=registry_path, runtime_root_arg=args.runtime_root,
        print_payload=print_payload, output_format=output_format,
    )
    if spend_result is not None:
        return spend_result

    authority_shadow_result = handle_authority_shadow_command(
        args,
        registry_path=registry_path,
        runtime_root_arg=args.runtime_root,
        output_format=output_format,
        print_payload=print_payload,
    )
    if authority_shadow_result is not None:
        return authority_shadow_result

    shared_goal_alignment_result = handle_shared_goal_alignment_command(
        args,
        registry_path=registry_path,
        runtime_root_arg=args.runtime_root,
        output_format=output_format,
        print_payload=print_payload,
    )
    if shared_goal_alignment_result is not None:
        return shared_goal_alignment_result

    direction_result = handle_goal_direction(
        args, registry_path=registry_path, output_format=output_format, print_payload=print_payload,
    )
    if direction_result is not None:
        return direction_result

    goal_amendment_proposal_result = handle_goal_amendment_proposal_command(
        args,
        registry_path=registry_path,
        runtime_root_arg=args.runtime_root,
        output_format=output_format,
        print_payload=print_payload,
    )
    if goal_amendment_proposal_result is not None:
        return goal_amendment_proposal_result

    return 2
