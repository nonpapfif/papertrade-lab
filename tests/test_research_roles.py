"""Test the upstream graph adapter without using any provider or broker."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

from papertrade.research.reporting import ROLES, safe_markdown
from papertrade.research.service import (
    UPSTREAM_REVISION,
    CodexModel,
    CodexSettings,
    ResearchClosed,
    ResearchError,
    ResearchService,
    _parse_codex_response,
    _research_evidence,
    _schema_for,
)

SNAPSHOT = {
    "market": "US",
    "symbol": "AAPL",
    "as_of": "2026-10-30T15:40:00-04:00",
    "atr": {
        "status": "available",
        "method": "Wilder",
        "period": 14,
        "timeframe": "1m",
        "timestamp": "2026-10-30T15:39:00-04:00",
        "value": "0.123",
        "currency": "USD",
        "history_available": False,
    },
    "bars": [{"timestamp": "2026-10-30T15:39:00-04:00", "close": "345.0", "volume": 200}],
}


class FakeModel:
    def __init__(self, *, empty_market: bool = False, fail_trader: bool = False) -> None:
        self.calls: list[tuple[str, str]] = []
        self.empty_market = empty_market
        self.fail_trader = fail_trader
        self.market_entered = threading.Event()
        self.release_market = threading.Event()
        self.release_market.set()

    def with_structured_output(self, schema: Any) -> Any:
        return SimpleNamespace(invoke=lambda prompt: self._invoke(prompt, schema))

    def invoke(self, prompt: Any) -> Any:
        return self._invoke(prompt, None)

    def _invoke(self, prompt: Any, schema: Any) -> Any:
        if isinstance(prompt, list):
            prompt = "\n".join(str(getattr(item, "content", item)) for item in prompt)
        name = schema.__name__ if schema is not None else "text"
        self.calls.append((name, prompt))
        if prompt.startswith("You are the Market Analyst."):
            self.market_entered.set()
            if not self.release_market.wait(10):
                raise RuntimeError("Test did not release the market analyst")
            if self.empty_market:
                return SimpleNamespace(content="")
        if self.fail_trader and "You are a trading agent analyzing market data" in prompt:
            raise RuntimeError("Deliberate provider detail")
        if schema is None:
            return SimpleNamespace(
                content="Research text with <script> and ![x](https://test.invalid)"
            )
        results = {
            "ResearchPlan": {
                "recommendation": "Hold",
                "rationale": "Rationale",
                "strategic_actions": "Wait",
            },
            "TraderProposal": {"action": "Hold", "reasoning": "Rationale"},
            "PortfolioDecision": {
                "rating": "Hold",
                "executive_summary": "Research only",
                "investment_thesis": "ATR",
            },
            "SentimentReport": {
                "overall_band": "Mixed",
                "overall_score": 5,
                "confidence": "low",
                "narrative": "One supplied source",
            },
        }
        return schema.model_validate(results[name])


@unittest.skipUnless(importlib.util.find_spec("tradingagents"), "Install the research extra")
class TradingAgentsGraphTests(unittest.IsolatedAsyncioTestCase):
    async def test_original_debates_publish_twelve_roles_without_network(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeModel()
            service = ResearchService(Path(directory), model=fake)
            with patch.object(socket.socket, "connect", side_effect=AssertionError("network")):
                result = await service.analyze(SNAPSHOT)
                cached = await service.analyze(SNAPSHOT)
            self.assertEqual(result, cached)
            self.assertEqual(len(result.reports), 12)
            self.assertEqual(len(result.executed_nodes), 12)
            self.assertEqual(len(fake.calls), 9)
            self.assertEqual(result.rating, "Hold")
            self.assertEqual(set(result.reports), {slug for slug, _ in ROLES})
            sequence = [
                "Bull Researcher",
                "Bear Researcher",
                "Research Manager",
                "Trader",
                "Aggressive Analyst",
                "Conservative Analyst",
                "Neutral Analyst",
                "Portfolio Manager",
            ]
            self.assertEqual(list(result.executed_nodes)[4:], sequence)
            for group in ("sentiment", "news", "fundamentals"):
                skipped = result.reports[f"{group}-analyst"].read_text(encoding="utf-8")
                self.assertIn("Status: skipped", skipped)
                self.assertIn("Status is unavailable", skipped)
            final = result.reports["portfolio-manager"].read_text(encoding="utf-8")
            self.assertIn('"value":"0.123"', final)
            self.assertIn('"history_available":false', final)
            self.assertIn('"method":"Wilder"', final)
            manager_prompt = next(
                prompt for name, prompt in fake.calls if name == "PortfolioDecision"
            )
            self.assertIn('"timeframe":"1m"', manager_prompt)
            self.assertIn('"value":"0.123"', manager_prompt)
            manifest = json.loads((result.directory / "manifest.json").read_text())
            self.assertEqual(manifest["tradingagents_revision"], UPSTREAM_REVISION)
            self.assertEqual(manifest["reports"]["news-analyst"], "skipped")
            market = result.reports["market-analyst"].read_text()
            self.assertNotIn("<script>", market)
            self.assertNotIn("![x](", market)

    async def test_identical_concurrent_request_shares_one_worker(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeModel()
            fake.release_market.clear()
            service = ResearchService(Path(directory), model=fake)
            one = asyncio.create_task(service.analyze(SNAPSHOT))
            try:
                self.assertTrue(await asyncio.to_thread(fake.market_entered.wait, 10))
                two = asyncio.create_task(service.analyze(SNAPSHOT))
                await asyncio.sleep(0)
                one.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await one
                self.assertEqual(list(Path(directory).iterdir()), [])
            finally:
                fake.release_market.set()
            result = await asyncio.wait_for(two, 10)
            self.assertEqual(len(fake.calls), 9)
            self.assertEqual(len(result.reports), 12)

    async def test_eligible_optional_inputs_execute_their_analysts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeModel()
            service = ResearchService(Path(directory), model=fake)
            records = [
                {
                    "source": "Fixture archive",
                    "published_at": "2026-10-30T14:20:00-04:00",
                    "data": "Available fact",
                },
                {
                    "source": "Future archive",
                    "published_at": "2026-10-30T16:05:00-04:00",
                    "data": "Future fact",
                },
            ]
            result = await service.analyze(
                SNAPSHOT, inputs={group: records for group in ("news", "fundamentals", "sentiment")}
            )
            self.assertEqual(len(fake.calls), 12)
            self.assertTrue(all("Future fact" not in prompt for _, prompt in fake.calls))
            self.assertIn("Status: completed", result.reports["sentiment-analyst"].read_text())
            self.assertIn("Overall Sentiment", result.reports["sentiment-analyst"].read_text())
            evidence = json.loads((result.directory / "evidence.json").read_text())
            self.assertEqual(evidence["inputs"]["news"], records[:1])
            self.assertEqual(evidence["input_availability"]["news"]["future_records_excluded"], 1)

    async def test_empty_market_report_blocks_research_before_debate(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeModel(empty_market=True)
            service = ResearchService(Path(directory), model=fake)
            with self.assertRaisesRegex(ResearchError, "Market Analyst returned an empty report"):
                await service.analyze(SNAPSHOT)
            self.assertEqual(len(fake.calls), 1)
            self.assertEqual([path.name for path in Path(directory).iterdir()], ["failed"])
            (partial,) = (Path(directory) / "failed").iterdir()
            manifest = json.loads((partial / "manifest.json").read_text())
            self.assertEqual(manifest["reports"]["market-analyst"], "failed")
            self.assertEqual(manifest["reports"]["portfolio-manager"], "not_run")
            self.assertIsNone(manifest["rating"])

    async def test_late_failure_keeps_prior_role_reports_and_can_retry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            model = FakeModel(fail_trader=True)
            service = ResearchService(Path(directory), model=model)
            with (
                self.assertLogs("tradingagents.agents.structured", level="WARNING"),
                self.assertRaises(RuntimeError),
            ):
                await service.analyze(SNAPSHOT)
            (partial,) = (Path(directory) / "failed").iterdir()
            manifest = json.loads((partial / "manifest.json").read_text())
            self.assertEqual(manifest["error_type"], "RuntimeError")
            self.assertEqual(manifest["reports"]["research-manager"], "completed")
            self.assertEqual(manifest["reports"]["trader"], "failed")
            self.assertEqual(manifest["reports"]["portfolio-manager"], "not_run")
            self.assertIn("Recommendation", (partial / "research-manager.md").read_text())
            self.assertFalse(
                any("Deliberate provider detail" in path.read_text() for path in partial.iterdir())
            )
            model.fail_trader = False
            completed = await service.analyze(SNAPSHOT)
            self.assertEqual(completed.rating, "Hold")
            self.assertNotEqual(completed.directory, partial)


class ResearchInputAndCodexTests(unittest.TestCase):
    def test_subprocess_poll_preserves_original_stdin(self) -> None:
        model = CodexModel(CodexSettings(timeout=2, protected_state=(Path(__file__).parent,)))
        script = (
            "import sys, time; time.sleep(0.3); sys.stdout.buffer.write(sys.stdin.buffer.read())"
        )
        with subprocess.Popen(
            [sys.executable, "-c", script],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            start_new_session=True,
        ) as child:
            self.assertEqual(model._communicate(child, b"payload"), b"payload")
            self.assertEqual(child.returncode, 0)

    def test_close_terminates_the_active_child_and_stops_reuse(self) -> None:
        model = CodexModel(CodexSettings(protected_state=(Path(__file__).parent,)))
        with subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(20)"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            start_new_session=True,
        ) as child:
            model.stopped.set()
            with self.assertRaises(ResearchClosed):
                model._communicate(child, b"")
            self.assertIsNotNone(child.returncode)
        with self.assertRaises(ResearchClosed):
            model.invoke("A closed session cannot run the model")

    def test_codex_accepts_completed_json_and_rejects_actions(self) -> None:
        result = json.dumps(
            {
                "type": "item.completed",
                "item": {"type": "agent_message", "text": '{"text":"report"}'},
            }
        )
        diagnostic = '{"type":"item.completed","item":{"type":"error","message":"startup"}}'
        started = '{"type":"turn.started"}'
        completed = '{"type":"turn.completed"}'
        events = f"{diagnostic}\n{started}\n{result}\n{completed}"
        self.assertEqual(_parse_codex_response(events), {"text": "report"})
        for kind in ("command_execution", "mcp_tool_call", "new_tool_kind", "error"):
            action = json.dumps({"type": "item.started", "item": {"type": kind}})
            with self.subTest(kind=kind), self.assertRaises(ResearchError):
                _parse_codex_response(f"{started}\n{action}\n{result}\n{completed}")
        with self.assertRaises(ResearchError):
            _parse_codex_response(result)

    def test_output_fields_include_explicit_nullables(self) -> None:
        schema = SimpleNamespace(
            model_json_schema=lambda: {
                "type": "object",
                "properties": {
                    "stop": {"anyOf": [{"type": "number"}, {"type": "null"}], "default": None}
                },
            }
        )
        definition = _schema_for(schema)
        self.assertEqual(definition["required"], ["stop"])
        self.assertFalse(definition["additionalProperties"])
        self.assertNotIn("default", definition["properties"]["stop"])

    def test_optional_publication_requires_timezone(self) -> None:
        with self.assertRaisesRegex(ValueError, "timezone"):
            _research_evidence(
                SNAPSHOT,
                {"news": [{"source": "Source", "published_at": "2026-10-30", "data": "Fact"}]},
            )

    def test_report_model_text_disables_unsafe_markdown(self) -> None:
        raw = "![logo](https://test.invalid/logo.webp) <script>bad</script> [url][x]\n[x]: x"
        output = safe_markdown(raw)
        for token in ("![", "https://", "<script>", "][", "[x]:"):
            self.assertNotIn(token, output)
