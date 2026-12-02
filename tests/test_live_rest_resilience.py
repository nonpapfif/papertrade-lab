"""Exercise transient acquisition failures with an isolated US campaign."""

import asyncio
import gzip
import json
import tempfile
import time
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

from papertrade.api import ApiError
from tools import run_async_live_validation as runner
from tools.probe_toss_websocket import TokenLifetimeError


class ResilienceTests(unittest.IsolatedAsyncioTestCase):
    async def scenario(
        self, kind: str, status: int | None, *, cached_fx: bool = False, usable_feature: bool = False
    ) -> tuple[dict, Mock]:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        error = ApiError("fixture", status=status, retry_at=time.time() + 1000,
                         code="http_error" if status else "transport_error")
        client = Mock()
        client.settings = SimpleNamespace(data={"limits": {}})
        client.listed.return_value = [{"symbol": "A"}]
        client.stocks.return_value = [{
            "symbol": "A", "currency": "USD", "status": "ACTIVE",
            "securityType": "STOCK", "isCommonShare": True,
        }]
        client.calendar.return_value = {}
        client.prices.return_value = []
        client.get.return_value = {"midRate": "1000"}
        client.access_token.return_value = "fixture"
        client.candles.side_effect = ApiError("fixture", status=503)
        operation = {"universe": client.listed, "stocks": client.stocks, "fx": client.get}[kind]
        operation.side_effect = [client.get.return_value, error] if cached_fx else error

        async def stream(*args: Any, **kwargs: Any) -> None:
            # Trigger exactly one extra collector cycle without waiting a minute.
            kwargs["resync"].set()
            await asyncio.Future()

        out = root / "run"
        with (
            patch.object(runner.Settings, "load", return_value=client.settings),
            patch.object(runner, "CachedTokenClient", return_value=client),
            patch.object(runner, "read_spec", return_value=b"{}"),
            patch.object(runner, "receive_market_stream", stream),
            (patch.object(runner.Runtime, "_feature_at", return_value=object())
             if usable_feature else nullcontext()),
            patch.object(runner, "rank_candidates", return_value=(["A"], {})),
        ):
            if status in (401, 403):
                expected = "IP not in the allowed list" if status == 403 else "Live validation failed"
                with self.assertRaisesRegex(SystemExit, expected):
                    await runner.campaign(out, 1, 100, profile="broker-constrained")
            else:
                await asyncio.wait_for(
                    runner.campaign(out, 1, 100, profile="broker-constrained"), 4
                )
        if cached_fx:
            with gzip.open(out / "market.jsonl.gz", "rt") as market:
                fx_rows = [row["result"] for line in market if (row := json.loads(line))["kind"] == "fx"]
            self.assertEqual(fx_rows, [{"midRate": "1000"}])
        result = json.loads((out / "status.json").read_text())
        comparison = json.loads((out / "comparison.json").read_text())
        self.assertEqual(result["chart_gaps"], comparison["chart_gaps"])
        return result, client

    async def test_transient_reads_skip_and_honor_cooldown_at_cutoff(self) -> None:
        for kind in ("universe", "stocks", "fx"):
            for status in (429, 503, None):
                with self.subTest(kind=kind, status=status):
                    result, client = await self.scenario(kind, status)
                    self.assertEqual(result["state"], "incomplete")
                    self.assertGreaterEqual(result["rest_read_skips"][kind], 1)
                    operation = {"universe": client.listed, "stocks": client.stocks,
                                 "fx": client.get}[kind]
                    self.assertEqual(operation.call_count, 1)
                    client.candles.assert_not_called()

    async def test_authentication_remains_terminal(self) -> None:
        for kind in ("universe", "stocks", "fx"):
            for status in (401, 403):
                with self.subTest(kind=kind, status=status):
                    result, _ = await self.scenario(kind, status)
                    self.assertEqual(result["state"], "failed")
                    self.assertEqual(result["api_status"], status)
                    self.assertEqual(result["rest_read_skips"][kind], 0)
                    if status == 403:
                        self.assertIn("Toss WTS > Open API >", result["message"])

    async def test_last_fx_keeps_chart_reads_and_gaps_visible(self) -> None:
        result, client = await self.scenario("fx", 503, cached_fx=True)
        self.assertEqual(client.get.call_count, 2)
        gaps = result["chart_gaps"]
        self.assertEqual(gaps["selected"], 2)
        self.assertEqual(gaps["missing"], 2)
        self.assertEqual(gaps["fraction"], 1)
        self.assertEqual([c["missing_by_class"] for c in gaps["cycles"]], [{"5xx": 1}] * 2)

    async def test_failed_chart_with_usable_feature_is_not_a_gap(self) -> None:
        result, _ = await self.scenario("fx", 503, cached_fx=True, usable_feature=True)
        self.assertEqual(result["chart_gaps"]["missing"], 0)
        self.assertEqual(result["chart_gaps"]["fraction"], 0)

    async def test_short_cache_refuses_before_spec_or_market_request(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        settings = runner.Settings(root, {"limits": {}})
        with (
            patch.object(runner.Settings, "load", return_value=settings),
            patch("tools.probe_toss_websocket.secret_file", return_value=json.dumps({
                "access_token": "fixture", "expires_at": time.time() + 60,
            })),
            patch.object(runner, "read_spec", side_effect=AssertionError) as spec,
            patch.object(runner.MarketClient, "_request", side_effect=AssertionError) as request,
            self.assertRaisesRegex(SystemExit, "hours remaining"),
        ):
            await runner.campaign(root / "run", 60, 100)
        spec.assert_not_called()
        request.assert_not_called()
        result = json.loads((root / "run/status.json").read_text())
        self.assertEqual(result["state"], "failed")
        self.assertIn("hours remaining", result["message"])

    def test_first_chart_after_lower_reported_limit_waits(self) -> None:
        client = runner.MarketClient(runner.Settings(Path("/synthetic"),
                                                     {"limits": {"minimum_request_interval": 0.08}}))
        group = client.group("/api/v1/candles")
        with (
            patch("papertrade.api.time.time", return_value=1000),
            patch("papertrade.api.time.sleep") as sleep,
        ):
            client._reserve(group)
            client._rate_result(group, {"X-RateLimit-Limit": "5"}, False)
            client._reserve(group)
            self.assertAlmostEqual(sleep.call_args.args[0], 0.2)

    def test_token_lifetime_and_no_issuance(self) -> None:
        settings = Mock()
        settings.secrets_dir = Path("/synthetic")
        client = runner.DeadlineMarketClient(settings, 1600)
        for expiry, accepted in ((999, False), (1899, False), (1900, True)):
            with (
                self.subTest(expiry=expiry),
                patch("tools.probe_toss_websocket.time.time", return_value=1000),
                patch("tools.probe_toss_websocket.secret_file",
                      return_value=json.dumps({"access_token": "fixture", "expires_at": expiry})),
                patch.object(runner.MarketClient, "access_token", side_effect=AssertionError),
            ):
                if accepted:
                    self.assertEqual(client.access_token(valid_until=1900), "fixture")
                else:
                    with self.assertRaisesRegex(TokenLifetimeError, "hours remaining"):
                        client.access_token(valid_until=1900)
