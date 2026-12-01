"""Check ambient graph tracing with synthetic data and no network."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import socket
import tempfile
import threading
import unittest
from contextvars import ContextVar
from pathlib import Path
from typing import Any
from unittest.mock import patch

from papertrade.research.service import ResearchError, ResearchService
from tests.test_research_graph import _SNAPSHOT, OfflineModel


class GraphTracingTests(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless(
        importlib.util.find_spec("tradingagents"), "requires pinned research extra"
    )
    async def test_graph_drops_external_tracing_and_restores_caller_context(self) -> None:
        from langchain_core.callbacks.base import BaseCallbackHandler
        from langchain_core.callbacks.manager import CallbackManager
        from langchain_core.runnables.config import var_child_runnable_config
        from langchain_core.tracers.context import tracing_v2_callback_var
        from langsmith.run_helpers import tracing_context
        from langsmith.utils import tracing_is_enabled

        events = []

        class Recorder(BaseCallbackHandler):
            def __init__(self, **kwargs: object) -> None:
                self.run_map: dict = {}

            def on_chain_start(self, *args: object, **kwargs: object) -> None:
                events.append("start")

        with (
            tempfile.TemporaryDirectory() as directory,
            patch("langchain_core.tracers.langchain.LangChainTracer", Recorder),
            patch.object(socket.socket, "connect", side_effect=AssertionError),
            patch.object(socket, "getaddrinfo", side_effect=AssertionError),
            tracing_context(enabled=True),
        ):
            CallbackManager.configure().on_chain_start({}, {"marker": "control"})
            self.assertEqual(events, ["start"])
            events.clear()
            marker: ContextVar[str] = ContextVar("test_unrelated_context")
            marker.set("preserved")
            recorder = Recorder()
            tracing_v2_callback_var.set(recorder)
            var_child_runnable_config.set(
                {
                    "callbacks": [recorder],
                    "tags": ["private"],
                    "metadata": {"private": True},
                    "run_name": "private",
                }
            )

            class LocalModel(OfflineModel):
                def _invoke(self, prompt: Any, schema: Any) -> Any:
                    if marker.get() != "preserved" or tracing_is_enabled():
                        raise AssertionError("Incorrect context in graph worker")
                    return super()._invoke(prompt, schema)

            for variable in ("LANGSMITH_TRACING", "LANGSMITH_TRACING_V2", "LANGCHAIN_TRACING_V2"):
                with self.subTest(variable=variable), patch.dict(os.environ, {variable: "true"}):
                    services = [
                        ResearchService(Path(directory) / variable / str(i), model=LocalModel())
                        for i in range(2)
                    ]
                    results = await asyncio.gather(*(s.analyze(_SNAPSHOT) for s in services))
                    self.assertEqual([r.rating for r in results], ["Hold", "Hold"])
                    self.assertEqual(events, [])
                    self.assertTrue(tracing_is_enabled())
            with patch.dict(os.environ, {"LANGCHAIN_TRACING": "true"}):
                service = ResearchService(Path(directory) / "legacy", model=OfflineModel())
                with self.assertRaisesRegex(ValueError, "tracing"):
                    await service.analyze(_SNAPSHOT)
                self.assertFalse(service.output_dir.exists())

            entered, release = threading.Event(), threading.Event()

            class InterruptedModel(LocalModel):
                def invoke(self, prompt: Any) -> Any:
                    entered.set()
                    if not release.wait(3):
                        raise AssertionError("Fixture did not release the graph")
                    raise RuntimeError("Synthetic interruption")

            interrupted = ResearchService(Path(directory) / "closed", model=InterruptedModel())
            pending = asyncio.create_task(interrupted.analyze(_SNAPSHOT))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 2))
                pending.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await pending
            finally:
                release.set()
                await interrupted.aclose()
            self.assertEqual(events, [])
            self.assertIs(tracing_v2_callback_var.get(), recorder)
            self.assertTrue(tracing_is_enabled())

            class BoundModel(OfflineModel):
                callbacks = (Recorder(),)

            model = BoundModel()
            service = ResearchService(Path(directory) / "callback", model=model)
            with self.assertRaisesRegex(ValueError, "callback"):
                await service.analyze(_SNAPSHOT)
            self.assertEqual(events, [])
            self.assertTrue(tracing_is_enabled())

    @unittest.skipIf(importlib.util.find_spec("tradingagents"), "requires a base install")
    async def test_missing_graph_dependency_has_clear_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            service = ResearchService(Path(directory), model=OfflineModel())
            with self.assertRaisesRegex(ResearchError, "pinned research extra"):
                await service.analyze(_SNAPSHOT)
