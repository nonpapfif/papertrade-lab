"""Share research coalescing, evidence keys and report publication across applications."""

from __future__ import annotations

import asyncio
import hashlib
import re
import threading
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any, ClassVar, Protocol
from uuid import uuid4

from . import _evidence, _graph
from ._codex import CodexModel, CodexSettings
from .reporting import ResearchResult, json_text, publish_reports, read_result


class CollectReports(Protocol):
    def __call__(
        self, progress: _graph.GraphProgress, evidence: dict, *, incomplete: bool = False
    ) -> dict[str, tuple[str, str]]: ...


class ResearchLifecycle(ABC):
    _closed_error: ClassVar[type[RuntimeError]]

    def __init__(
        self,
        output_dir: Path,
        settings: CodexSettings | None,
        *,
        model: Any,
        settings_type: type[CodexSettings],
        protected_paths: Callable[[Path], tuple[Path, ...]],
    ) -> None:
        self.output_dir = Path(output_dir).resolve()
        self.settings = settings or settings_type()
        self._stopped = threading.Event()
        protected = (*self.settings.protected_paths, *protected_paths(self.output_dir))
        self._codex_settings = replace(self.settings, protected_paths=protected)
        self._model = model
        self.model_name = (
            self.settings.model
            if model is None
            else f"{type(model).__module__}.{type(model).__qualname__}"
        )
        self._active: dict[str, asyncio.Task[ResearchResult]] = {}

    async def analyze(self, snapshot: dict, inputs: dict | None = None) -> ResearchResult:
        self._check_open()
        run_id, evidence = await asyncio.to_thread(self._prepare, snapshot, inputs)
        self._check_open()
        task = self._active.get(run_id)
        if task is None:
            task = asyncio.create_task(asyncio.to_thread(self._analyze, run_id, evidence))
            self._active[run_id] = task
            task.add_done_callback(lambda done: self._finished(run_id, done))
        return await asyncio.shield(task)

    async def aclose(self) -> None:
        self._stopped.set()
        await asyncio.gather(*self._active.values(), return_exceptions=True)

    def _check_open(self) -> None:
        if self._stopped.is_set():
            raise self._closed_error("Research session closed")

    @abstractmethod
    def _prepare(self, snapshot: dict, inputs: dict | None) -> tuple[str, dict]: ...

    def _evidence_key(self, evidence: dict) -> str:
        payload = {
            "protocol": _graph.RESEARCH_PROTOCOL_VERSION,
            "revision": _graph.UPSTREAM_REVISION,
            "executable": str(self.settings.executable),
            "model": self.model_name,
            "reasoning_effort": self.settings.reasoning_effort,
            "evidence": evidence,
        }
        return hashlib.sha256(json_text(payload).encode()).hexdigest()

    def _finished(self, run_id: str, task: asyncio.Task[ResearchResult]) -> None:
        self._active.pop(run_id, None)
        if not task.cancelled():
            task.exception()

    @abstractmethod
    def _analyze(self, run_id: str, evidence: dict) -> ResearchResult: ...

    def _analyze_graph(
        self,
        run_id: str,
        evidence: dict,
        *,
        model_type: type[CodexModel],
        run_graph: Callable[[Any, dict, str, _graph.GraphProgress], tuple[dict, tuple[str, ...]]],
        collect_reports: CollectReports,
        error_type: type[RuntimeError],
        publish_closed_failure: bool = False,
    ) -> ResearchResult:
        directory = self.output_dir / run_id
        existing = read_result(directory)
        if existing is not None:
            return existing
        atr_summary = _evidence.atr_summary(evidence["snapshot"])
        progress = _graph.GraphProgress()
        model = (
            self._model
            if self._model is not None
            else model_type(self._codex_settings, stopped=self._stopped)
        )
        try:
            state, visited = run_graph(model, evidence, atr_summary, progress)
            reports = collect_reports(progress, evidence)
            rating = state.get("final_rating")
            if not isinstance(rating, str) or not rating:
                raise error_type("Portfolio Manager did not produce a rating")
            if publish_closed_failure:
                self._check_open()
        except Exception as original_error:
            error = original_error
            if self._stopped.is_set():
                error = self._closed_error("Research session closed")
                if not publish_closed_failure:
                    raise error from None
            self._publish_failure(run_id, evidence, progress, atr_summary, collect_reports, error)
            if publish_closed_failure:
                raise error
            raise
        if not publish_closed_failure:
            self._check_open()
        return publish_reports(
            directory, evidence, _graph.UPSTREAM_REVISION, self.model_name,
            rating, visited, reports, atr_summary,
        )

    def _publish_failure(
        self,
        run_id: str,
        evidence: dict,
        progress: _graph.GraphProgress,
        atr_summary: str,
        collect_reports: CollectReports,
        error: Exception,
        *,
        sanitize_kind: bool = True,
    ) -> None:
        kind = type(error).__name__
        if sanitize_kind and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", kind):
            kind = "ResearchError"
        try:
            failed = publish_reports(
                self.output_dir / "failed" / f"{run_id}-{uuid4().hex}",
                evidence,
                _graph.UPSTREAM_REVISION,
                self.model_name,
                None,
                tuple(progress.updates),
                collect_reports(progress, evidence, incomplete=True),
                atr_summary,
                failure=kind,
            )
            error.add_note(f"Partial role reports: {failed.directory}")
        except (OSError, ValueError, RuntimeError):
            error.add_note("Could not publish partial role reports")
