"""Run the pinned TradingAgents graph with Papertrade Lab's research settings."""

from __future__ import annotations

import asyncio
import hashlib
import re
import threading
import tomllib
import unicodedata
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import papertrade

from . import _codex, _evidence, _graph
from .reporting import BundleIntegrity, ResearchResult, json_text, publish_reports, verified_result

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

    repository: Path | None = None
    protected_state: tuple[Path, ...] = ()


def _directory_identity(path: Path) -> tuple[Path, int, int]:
    try:
        target = path.resolve(strict=True)
        info = target.stat()
        if target.is_dir():
            return target, info.st_dev, info.st_ino
    except (OSError, RuntimeError):
        pass
    raise _graph.IsolationError("A required research directory is unavailable")


type _PathIdentity = tuple[Path, int | None, int | None]


def _path_identity(path: Path) -> _PathIdentity:
    try:
        target = path.resolve()
        try:
            info = target.stat()
        except FileNotFoundError:
            return target, None, None
        return target, info.st_dev, info.st_ino
    except (OSError, RuntimeError):
        raise _graph.IsolationError("Invalid protected research path") from None


def _recheck_paths(paths: dict[Path, _PathIdentity]) -> None:
    for path, previous in paths.items():
        current = _path_identity(path)
        if current[0] != previous[0] or previous[1] is not None and current != previous:
            raise _graph.IsolationError("A protected research path changed")
        if previous[1] is None and current[1] is not None:
            paths[path] = current


def _checkout_marker(root: Path) -> bool:
    marker = root / ".git"
    if marker.is_dir():
        return (marker / "HEAD").is_file() and (marker / "objects").is_dir()
    if not marker.is_file() or marker.is_symlink():
        return False
    try:
        reference = marker.read_text(encoding="utf-8").strip()
        if not reference.startswith("gitdir: "):
            return False
        gitdir = (root / reference.removeprefix("gitdir: ")).resolve(strict=True)
        return (gitdir / "HEAD").is_file() and (gitdir / "commondir").is_file()
    except (OSError, UnicodeError, RuntimeError, ValueError):
        return False


def _protected_settings(settings: CodexSettings) -> tuple[CodexSettings, dict[Path, _PathIdentity]]:
    module = Path(__file__).resolve()
    package_root = module.parents[2]
    source = False
    metadata = package_root / "pyproject.toml"
    if (
        module == package_root / "papertrade/research/service.py"
        and module.is_file()
        and Path(papertrade.__file__).resolve() == package_root / "papertrade/__init__.py"
        and _checkout_marker(package_root)
        and metadata.is_file()
    ):
        try:
            with metadata.open("rb") as handle:
                source = tomllib.load(handle).get("project", {}).get("name") == "papertrade-lab"
        except (OSError, ValueError):
            source = False
    if settings.repository is None and not source:
        raise ValueError("An explicit research repository is required")
    if not settings.protected_state:
        raise ValueError("An explicit protected state directory is required")
    required = [package_root, *settings.protected_state]
    if settings.repository is not None:
        required.append(settings.repository)
    home = Path.home().resolve()
    identities: dict[Path, _PathIdentity] = {}
    paths: list[Path] = []
    for path in (*required, *settings.protected_paths, home / ".aws", home / ".config/secrets"):
        if not path.is_absolute() or any(unicodedata.category(c) == "Cc" for c in str(path)):
            raise ValueError("Invalid research protection path")
        identity: _PathIdentity
        if path in required:
            identity = _directory_identity(path)
            target = identity[0]
            if home.is_relative_to(target):
                raise ValueError("Invalid required research directory")
            identities[path] = identity
        else:
            identity = _path_identity(path)
            target = identity[0]
            identities[path] = identity
        if any(unicodedata.category(c) == "Cc" for c in str(target)):
            raise ValueError("Invalid research protection path")
        paths.extend((path, target))
    return replace(settings, protected_paths=tuple(dict.fromkeys(paths))), identities


def _parse_codex_response(stdout: str) -> dict:
    return _codex.parse_response(
        stdout, response_error=ResearchResponseError, action_error=ResearchActionError
    )


def _codex_command(settings: _codex.CodexSettings, working: Path, schema: Path) -> list[str]:
    if not isinstance(settings, CodexSettings):
        raise TypeError("Missing research isolation settings")
    checked, _ = _protected_settings(settings)
    return _codex.codex_command(
        checked, working, schema, unavailable_error=ResearchUnavailableError
    )


class CodexModel(_codex.CodexModel):
    """Adapt the shared Codex protocol to this application's error contract."""

    settings: CodexSettings
    _working_prefix = "papertrade-research-"
    _closed_error = ResearchClosed
    _timeout_error = ResearchTimeoutError
    _unavailable_error = ResearchUnavailableError
    _action_error = ResearchActionError
    _response_error = ResearchResponseError

    def __init__(
        self,
        settings: CodexSettings,
        schema: Any = None,
        stopped: threading.Event | None = None,
        blocked: threading.Event | None = None,
    ) -> None:
        checked, self._directories = _protected_settings(settings)
        self._original_settings = checked
        super().__init__(checked, schema, stopped, blocked)

    def _check_directories(self) -> None:
        if self.settings != self._original_settings:
            raise _graph.IsolationError("Research isolation settings changed")
        _recheck_paths(self._directories)

    def with_structured_output(self, schema: Any) -> CodexModel:
        self._check_directories()
        return type(self)(self.settings, schema, self.stopped, self.blocked)

    def _command(self, working: Path, schema: Path) -> list[str]:
        self._check_directories()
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
            Path(output_dir).absolute(),
            self.output_dir,
            Path(__file__).resolve().parents[2],
        )
        self._codex_settings = replace(self.settings, protected_paths=protected)
        self._directories: dict[Path, _PathIdentity] = {}
        if model is None or isinstance(model, CodexModel):
            base = model.settings if isinstance(model, CodexModel) else self._codex_settings
            self._codex_settings, self._directories = _protected_settings(
                replace(base, protected_paths=(*base.protected_paths, *protected))
            )
            if isinstance(model, CodexModel):
                model._check_directories()
                model = type(model)(
                    self._codex_settings, model.schema, model.stopped, model.blocked
                )
        self._model = model
        self.model_name = (
            self.settings.model
            if model is None
            else f"{type(model).__module__}.{type(model).__qualname__}"
        )
        self._trusted: dict[str, BundleIntegrity] = {}
        self._active: dict[str, asyncio.Task[ResearchResult]] = {}

    async def analyze(
        self, snapshot: dict, inputs: dict | None = None, *, trusted: BundleIntegrity | None = None
    ) -> ResearchResult:
        if self._stopped.is_set():
            raise ResearchClosed("Research session closed")
        _recheck_paths(self._directories)
        run_id, evidence = await asyncio.to_thread(self._prepare, snapshot, inputs)
        if self._stopped.is_set():
            raise ResearchClosed("Research session closed")
        directory = self.output_dir / run_id
        if trusted is not None or os.path.lexists(directory):
            record = trusted if trusted is not None else self._trusted.get(run_id)
            if record is None and run_id not in self._active:
                raise ValueError("A trusted research integrity record is required")
            if record is not None:
                return await asyncio.to_thread(
                    verified_result, directory, evidence, UPSTREAM_REVISION, self.model_name, record
                )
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
        if not task.cancelled() and task.exception() is None:
            integrity = task.result().integrity
            if integrity is not None:
                self._trusted[run_id] = integrity

    def _analyze(self, run_id: str, evidence: dict) -> ResearchResult:
        directory = self.output_dir / run_id
        if os.path.lexists(directory):
            raise ValueError("Research destination already exists")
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
        except _graph.IsolationError:
            raise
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
                publish_reports(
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
                error.add_note("Partial role reports were published")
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
