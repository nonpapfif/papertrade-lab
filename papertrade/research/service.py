"""Run the pinned TradingAgents graph with Papertrade Lab's research settings."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import _codex, _evidence, _graph
from ._service import ResearchLifecycle
from .reporting import ResearchResult
from .reporting import json_text as json_text  # noqa: PLC0414 - Public import.
from .reporting import publish_reports as publish_reports  # noqa: PLC0414 - Public import.
from .reporting import read_result as read_result  # noqa: PLC0414 - Public import.

ALLOWED_ITEM_TYPES = _codex.ALLOWED_ITEM_TYPES
DISABLED_FEATURES = _codex.DISABLED_FEATURES
SYSTEM_INSTRUCTIONS = _codex.SYSTEM_INSTRUCTIONS
INPUT_GROUPS = _evidence.INPUT_GROUPS
ANALYSTS = _graph.ANALYSTS
DEBATE_ROLES = _graph.DEBATE_ROLES
GRAPH_SETUP_LOCK = _graph.GRAPH_SETUP_LOCK
RESEARCH_PROTOCOL_VERSION = _graph.RESEARCH_PROTOCOL_VERSION
ROLE_INSTRUCTIONS = _graph.ROLE_INSTRUCTIONS
UPSTREAM_REVISION = _graph.UPSTREAM_REVISION

_schema_for = _codex.schema_for
_timestamp = _evidence.timestamp
_GraphProgress = _graph.GraphProgress

# Keep the process modules available to existing offline adapter checks.
os = _codex.os
shutil = _codex.shutil
subprocess = _codex.subprocess
time = _codex.time


class ResearchError(RuntimeError):
    """Research could not produce a complete set of reports."""


class ResearchUnavailableError(ResearchError):
    """The isolated Codex runtime could not be found or started."""

    reason = "cli_unavailable"


class ResearchChildError(ResearchError):
    """The isolated child exited unsuccessfully before producing a usable response."""

    reason = "child_nonzero"

    def __init__(self, exit_code: int) -> None:
        super().__init__("Codex research child exited unsuccessfully")
        self.exit_code = exit_code


class ResearchTimeoutError(ResearchError):
    """An isolated role exceeded its execution timeout."""

    reason = "timeout"


class ResearchResponseError(ResearchError):
    """A child response did not satisfy the required protocol or schema."""

    reason = "invalid_response"


class ResearchClosed(ResearchError):
    """The session has stopped accepting or running research."""


class ResearchActionError(ResearchError):
    """Codex emitted an action outside the permitted response protocol."""

    reason = "prohibited_action"


@dataclass(frozen=True)
class CodexSettings(_codex.CodexSettings):
    """Settings for this application's isolated Codex process."""


def _parse_codex_response(stdout: str) -> dict:
    return _codex.parse_response(
        stdout, response_error=ResearchResponseError, action_error=ResearchActionError
    )


def _codex_command(settings: _codex.CodexSettings, working: Path, schema: Path) -> list[str]:
    return _codex.codex_command(
        settings, working, schema, unavailable_error=ResearchUnavailableError
    )


class CodexModel(_codex.CodexModel):
    """Adapt the shared Codex protocol to this application's error contract."""

    _working_prefix = "papertrade-research-"
    _closed_error = ResearchClosed
    _timeout_error = ResearchTimeoutError
    _unavailable_error = ResearchUnavailableError
    _action_error = ResearchActionError
    _response_error = ResearchResponseError

    def with_structured_output(self, schema: Any) -> CodexModel:
        return type(self)(self.settings, schema, self.stopped, self.blocked)

    def _command(self, working: Path, schema: Path) -> list[str]:
        return _codex_command(self.settings, working, schema)

    def _read_response(self, stdout: bytes, returncode: int) -> dict:
        if returncode != 0:
            raise ResearchChildError(returncode)
        return _parse_codex_response(stdout.decode(errors="replace"))


def _research_evidence(snapshot: dict, inputs: dict | None) -> dict:
    status = getattr(inputs, "provider_status", {})
    return _evidence.research_evidence(snapshot, inputs, status, shape_error=TypeError)


def _collect_reports(
    progress: _GraphProgress, evidence: dict, *, incomplete: bool = False
) -> dict[str, tuple[str, str]]:
    return _graph.collect_reports(progress, evidence, ResearchError, incomplete=incomplete)


def _run_graph(
    model: Any, evidence: dict, atr_summary: str, progress: _GraphProgress
) -> tuple[dict, tuple[str, ...]]:
    return _graph.run_graph(
        model,
        evidence,
        atr_summary,
        progress,
        error_type=ResearchError,
        missing_dependency_message="Install papertrade-lab with its pinned research extra",
    )


class ResearchService(ResearchLifecycle):
    """Coalesce identical research requests and keep model and report IO off the loop."""

    _closed_error = ResearchClosed

    def __init__(
        self,
        output_dir: Path,
        settings: CodexSettings | None = None,
        *,
        model: Any = None,
    ) -> None:
        super().__init__(
            output_dir,
            settings,
            model=model,
            settings_type=CodexSettings,
            protected_paths=lambda output: (
                Path.home() / ".config/secrets",
                Path.home() / ".aws",
                output,
                Path(__file__).resolve().parents[2],
            ),
        )

    def _prepare(self, snapshot: dict, inputs: dict | None) -> tuple[str, dict]:
        evidence = _research_evidence(snapshot, inputs)
        return self._evidence_key(evidence), evidence

    def _analyze(self, run_id: str, evidence: dict) -> ResearchResult:
        return self._analyze_graph(
            run_id,
            evidence,
            model_type=CodexModel,
            run_graph=_run_graph,
            collect_reports=_collect_reports,
            error_type=ResearchError,
            publish_closed_failure=True,
        )
