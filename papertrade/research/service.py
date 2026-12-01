"""Run the pinned TradingAgents graph with Papertrade Lab's research settings."""

from __future__ import annotations

import asyncio
import hashlib
import re
import threading
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from uuid import uuid4

from . import _codex, _evidence, _graph
from .reporting import ResearchResult, json_text, publish_reports, read_result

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


class ResearchService:
    """Coalesce identical research requests and keep model and report IO off the loop."""

    def __init__(
        self,
        output_dir: Path,
        settings: CodexSettings | None = None,
        *,
        model: Any = None,
    ) -> None:
        self.output_dir = Path(output_dir).resolve()
        self.settings = settings or CodexSettings()
        self._stopped = threading.Event()
        protected = (
            *self.settings.protected_paths,
            Path.home() / ".config/secrets",
            Path.home() / ".aws",
            self.output_dir,
            Path(__file__).resolve().parents[2],
        )
        self._codex_settings = replace(self.settings, protected_paths=protected)
        self._model = model
        self.model_name = (
            self.settings.model
            if model is None
            else f"{type(model).__module__}.{type(model).__qualname__}"
        )
        self._active: dict[str, asyncio.Task[ResearchResult]] = {}

    async def analyze(self, snapshot: dict, inputs: dict | None = None) -> ResearchResult:
        if self._stopped.is_set():
            raise ResearchClosed("Research session closed")
        run_id, evidence = await asyncio.to_thread(self._prepare, snapshot, inputs)
        if self._stopped.is_set():
            raise ResearchClosed("Research session closed")
        task = self._active.get(run_id)
        if task is None:
            task = asyncio.create_task(asyncio.to_thread(self._analyze, run_id, evidence))
            self._active[run_id] = task
            task.add_done_callback(lambda done: self._finished(run_id, done))
        return await asyncio.shield(task)

    async def aclose(self) -> None:
        self._stopped.set()
        await asyncio.gather(*self._active.values(), return_exceptions=True)

    def _prepare(self, snapshot: dict, inputs: dict | None) -> tuple[str, dict]:
        evidence = _research_evidence(snapshot, inputs)
        key_payload = {
            "protocol": RESEARCH_PROTOCOL_VERSION,
            "revision": UPSTREAM_REVISION,
            "executable": str(self.settings.executable),
            "model": self.model_name,
            "reasoning_effort": self.settings.reasoning_effort,
            "evidence": evidence,
        }
        canonical = json_text(key_payload)
        return hashlib.sha256(canonical.encode()).hexdigest(), evidence

    def _finished(self, run_id: str, task: asyncio.Task[ResearchResult]) -> None:
        self._active.pop(run_id, None)
        if not task.cancelled():
            task.exception()

    def _analyze(self, run_id: str, evidence: dict) -> ResearchResult:
        directory = self.output_dir / run_id
        existing = read_result(directory)
        if existing is not None:
            return existing
        atr_summary = _evidence.atr_summary(evidence["snapshot"])
        progress = _GraphProgress()
        model = (
            self._model
            if self._model is not None
            else CodexModel(self._codex_settings, stopped=self._stopped)
        )
        try:
            state, visited = _run_graph(model, evidence, atr_summary, progress)
            reports = _collect_reports(progress, evidence)
            rating = state.get("final_rating")
            if not isinstance(rating, str) or not rating:
                raise ResearchError("Portfolio Manager did not produce a rating")
            if self._stopped.is_set():
                raise ResearchClosed("Research session closed")
        except Exception as original_error:  # noqa: BLE001 - Preserve roles before reraising.
            error = (
                ResearchClosed("Research session closed")
                if self._stopped.is_set()
                else original_error
            )
            kind = type(error).__name__
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", kind):
                kind = "ResearchError"
            try:
                failed = publish_reports(
                    self.output_dir / "failed" / f"{run_id}-{uuid4().hex}",
                    evidence,
                    UPSTREAM_REVISION,
                    self.model_name,
                    None,
                    tuple(progress.updates),
                    _collect_reports(progress, evidence, incomplete=True),
                    atr_summary,
                    failure=kind,
                )
                error.add_note(f"Partial role reports: {failed.directory}")
            except (OSError, ValueError, RuntimeError):
                error.add_note("Could not publish partial role reports")
            raise error
        return publish_reports(
            directory,
            evidence,
            UPSTREAM_REVISION,
            self.model_name,
            rating,
            visited,
            reports,
            atr_summary,
        )
