"""Request isolated, schema-bound model reviews."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import tempfile
from pathlib import Path
from typing import Any

from papertrade.ai import (
    DISABLED_FEATURES,
    codex_environment,
    parse_codex_events,
    sandbox_profile,
)
from papertrade.core import SafetyError, Settings
from papertrade.jsonio import paper_json as encode

SOL = "gpt-6.1-sol"
ASTRA = "gpt-6-astra"


async def request_review(
    settings: Settings,
    payload: dict[str, Any],
    instructions: str,
    response_schema: dict[str, Any],
    model: str,
) -> Any:
    """Request schema-bound data using the isolated, tool-disabled Codex CLI."""
    binary_name = settings.data["ai"].get("binary") or shutil.which("codex")
    if not binary_name:
        raise SafetyError("Codex CLI is not available")
    binary = Path(binary_name).resolve()
    sandbox = Path("/usr/bin/sandbox-exec")
    if not binary.is_file() or not sandbox.is_file():
        raise SafetyError("Codex and macOS sandbox-exec are required for isolated reviews")

    with tempfile.TemporaryDirectory(prefix="papertrade-ai-") as temporary:
        working = Path(temporary)
        schema = working / "response.schema.json"
        schema.write_text(encode(response_schema))
        command = [
            str(sandbox),
            "-p",
            sandbox_profile(binary, [settings.secrets_dir, settings.state_dir]),
            str(binary),
            "exec",
            "--ignore-user-config",
            "--ephemeral",
            "--skip-git-repo-check",
            "--sandbox",
            "read-only",
            "--cd",
            str(working),
            "--model",
            model,
            "--output-schema",
            str(schema),
            "--json",
            "-c",
            'model_reasoning_effort="medium"',
            "-c",
            'approval_policy="never"',
            "-c",
            'web_search="disabled"',
            "-c",
            "mcp_servers={}",
        ]
        for feature in DISABLED_FEATURES:
            command.extend(["--disable", feature])
        command.append("-")
        launch = asyncio.create_task(
            asyncio.create_subprocess_exec(
                *command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env=codex_environment(),
                cwd=working,
                start_new_session=True,
            )
        )
        try:
            process = await asyncio.shield(launch)
            stdout, _ = await process.communicate((instructions + "\n" + encode(payload)).encode())
        except asyncio.CancelledError:
            process = await launch
            if process.returncode is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            await process.communicate()
            raise
        except OSError:
            raise SafetyError("Could not run the isolated Codex review") from None

    _, final, actions = parse_codex_events(stdout.decode(errors="replace"))
    if process.returncode != 0 or actions or not isinstance(final, str):
        raise SafetyError("Codex did not complete a tool-free review")
    try:
        return json.loads(final)
    except json.JSONDecodeError:
        raise SafetyError("Invalid AI response JSON") from None
