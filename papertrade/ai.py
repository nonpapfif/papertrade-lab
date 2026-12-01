"""Shared isolation, schema and event parsing for Codex reviews."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


def strict_object_schema(properties: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "required": list(properties),
        "properties": properties,
    }


DISABLED_FEATURES = (
    "apps",
    "plugins",
    "hooks",
    "shell_tool",
    "unified_exec",
    "code_mode_host",
    "computer_use",
    "browser_use",
    "browser_use_external",
    "in_app_browser",
    "image_generation",
    "view_image",
    "multi_agent",
    "skill_search",
    "sleep_tool",
    "workspace_dependencies",
    "goals",
    "memories",
    "daemon_auto_start",
)
def parse_codex_events(stdout: str) -> tuple[dict[str, Any] | None, str | None, list[str]]:
    usage = None
    final_text = None
    actions = []
    action_types = {
        "command_execution",
        "mcp_tool_call",
        "web_search",
        "file_change",
        "image_generation",
        "collab_tool_call",
        "code_execution",
        "tool_call",
    }
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") == "turn.completed":
            usage = event.get("usage")
        item = event.get("item")
        if not isinstance(item, dict):
            continue
        kind = str(item.get("type", ""))
        if kind in action_types or kind.endswith("_tool_call"):
            actions.append(kind)
        if event.get("type") == "item.completed" and kind == "agent_message":
            final_text = item.get("text")
    return usage, final_text, actions


def sandbox_profile(binary: Path, protected: list[Path]) -> str:
    def literal(path: Path) -> str:
        return json.dumps(str(path.resolve()))

    lines = [
        "(version 1)",
        "(allow default)",
        "(deny process-exec)",
        f"(allow process-exec (literal {literal(binary)}))",
    ]
    for path in protected:
        lines.extend(
            [
                f"(deny file-read* (subpath {literal(path)}))",
                f"(deny file-write* (subpath {literal(path)}))",
            ]
        )
    return "\n".join(lines)


def codex_environment() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key in ("HOME", "PATH", "LANG", "LC_ALL", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR")
    }
