"""Provider-neutral collaboration contracts owned by the typed control plane."""

from __future__ import annotations

from typing import Any, cast


def conversation_scope(session: dict[str, Any], *, origin: str | None = None) -> dict[str, Any]:
    # Core distinguishes an absent legacy Goal field from an explicit project null.
    from ..effect_runtime import effect_runtime_result

    return cast(dict[str, Any], effect_runtime_result("collaboration.conversation.scope", {
        **{key: session[key] for key in (
            "channel_id", "goal_id", "project_context", "steward_context", "managed_agent_id", "session_mode",
        ) if key in session},
        **({"origin": origin} if origin is not None else {}),
    }))
