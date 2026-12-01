"""Run the pinned TradingAgents graph on point-in-time research evidence."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import _codex, _evidence, _graph
from ._service import ResearchLifecycle
from .evidence import EvidenceResult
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


class ResearchError(RuntimeError):
    """Research could not produce a complete set of reports."""


class ResearchClosed(ResearchError):
    """The session has stopped accepting or running research."""


class ResearchActionError(ResearchError):
    """Codex emitted an action outside the permitted response protocol."""


@dataclass(frozen=True)
class CodexSettings(_codex.CodexSettings):
    """Settings for this application's isolated Codex process."""


def _parse_codex_response(stdout: str) -> dict:
    return _codex.parse_response(
        stdout, response_error=ResearchError, action_error=ResearchActionError
    )


def _codex_command(settings: _codex.CodexSettings, working: Path, schema: Path) -> list[str]:
    return _codex.codex_command(settings, working, schema, unavailable_error=ResearchError)


class CodexModel(_codex.CodexModel):
    """Adapt the shared Codex protocol to this application's error contract."""

    _working_prefix = "tosslab-codex-"
    _closed_error = ResearchClosed
    _timeout_error = ResearchError
    _unavailable_error = ResearchError
    _action_error = ResearchActionError
    _response_error = ResearchError

    def with_structured_output(self, schema: Any) -> CodexModel:
        return CodexModel(self.settings, schema, self.stopped, self.blocked)

    def _command(self, working: Path, schema: Path) -> list[str]:
        return _codex_command(self.settings, working, schema)

    def _read_response(self, stdout: bytes, returncode: int) -> dict:
        result = _parse_codex_response(stdout.decode(errors="replace"))
        if returncode != 0:
            raise ResearchError(f"Codex research role exited with status {returncode}")
        return result


def _research_evidence(snapshot: dict, inputs: dict | None) -> dict:
    status = inputs.provider_status if isinstance(inputs, EvidenceResult) else {}
    return _evidence.research_evidence(snapshot, inputs, status, shape_error=ValueError)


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
        missing_dependency_message="Install TossTradingLab with its pinned research dependencies",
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
                output,
                Path(__file__).resolve().parents[1],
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
        )
