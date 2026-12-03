"""Exercise the runner's shared acquisition path with synthetic observations."""

import asyncio
import copy
import gzip
import hashlib
import importlib.util
import json
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from io import StringIO
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

from papertrade.api import ApiError, MarketClient
from papertrade.core import Settings
from tests.test_async_layered_paper import kr_event
from tools.adaptive_journal import AdaptiveJournal
from tools.market_data_adapter import MarketDataAdapter
from tools.market_data_gateway import DataResult, MarketDataGateway
from tools.market_data_repository import DataRequest, MarketDataRepository
from tools.market_stream import receive_market_stream
from tools.paper_market import KR
from tools.run_async_live_validation import (
    CampaignCutoff,
    Runtime,
    campaign,
    completed_candle_before,
    fetch_rest_book,
    journal_identity,
    publish_rest_mark,
    recover_held_quotes,
    wait_for_rest_cooldown,
)
from tools.schedule_async_live_validation import retryable_exit

START = datetime(2026, 11, 10, 15, 0, 15, tzinfo=UTC)


class SharedDataIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repository = MarketDataRepository(Path(directory.name) / "data.sqlite3")
        self.addCleanup(self.repository.close)
        self.current = START
        self.client = Mock(spec=MarketClient)
        self.gateway = MarketDataGateway(
            self.repository, MarketDataAdapter(self.client), clock=lambda: self.current.isoformat()
        )
        self.addAsyncCleanup(self.gateway.close)

    def book(self, timestamp: datetime) -> dict[str, object]:
        return {
            "timestamp": timestamp.isoformat(),
            "currency": "USD",
            "asks": [{"price": "10", "volume": "100"}],
            "bids": [{"price": "9.99", "volume": "100"}],
        }

    async def test_held_rest_mark_never_confirms_an_exit(self) -> None:
        for case in ("fresh", "stale_receipt", "crossed", "one_sided", "suspended", "cutoff"):
            with self.subTest(case=case):
                runtime = Runtime(25_000, Mock(), market=KR, profile="broker-constrained")
                self.addAsyncCleanup(runtime.close)
                symbol = "000001"
                self.assertEqual(runtime.identifier(symbol), 0)
                account = runtime.account
                account.policy = "trend"
                await account.submit(kr_event(0))
                await account.submit(kr_event(2))
                decision = kr_event(65)
                decision["feature"] = replace(decision["feature"], r15=-0.01)
                await account.submit(decision)
                self.assertEqual(account.pending[0].side, "SELL")
                # The last change was at decision time. A new REST receipt cannot confirm it.
                book = copy.deepcopy(decision["book"])
                if case == "crossed":
                    book["bids"][0]["price"] = "5010"
                elif case == "one_sided":
                    book["asks"] = []
                self.client.book.return_value = book
                self.current = datetime.fromisoformat(kr_event(126)["received_at"])
                receipt = self.current.timestamp()
                window = (receipt - 200, receipt if case == "cutoff" else receipt + 500)
                info = {"koreanMarketDetail": {"krxTradingSuspended": case == "suspended"}}
                before = copy.deepcopy((account._books, account.book.liquidity, account.pending,
                                        account.book.trades, account.book.order_attempts))
                failure, executable = AsyncMock(), Mock()
                await fetch_rest_book(
                    self.gateway, symbol, StringIO(), executable, failure, market=KR,
                    valuation=partial(publish_rest_mark, runtime=runtime, info=info, window=window),
                )
                failure.assert_awaited_once()
                self.assertEqual(failure.await_args_list[0].args[1].code, "stale_market_data")
                executable.assert_not_called()
                at = kr_event(187 if case == "stale_receipt" else 126)["received_at"]
                if not runtime.queue.empty():
                    seq, kind, payload, received, _ = runtime.queue.get_nowait()
                    self.assertEqual(kind, "unchanged_book_mark")
                    await runtime._consume_event({
                        "sequence": seq, "kind": kind, "payload": payload, "received": received,
                        "at": at,
                    }, 0)
                report = runtime.status(at)
                self.assertEqual(account.quote_health(at)["comparison_eligible"], case == "fresh")
                self.assertFalse(account.quote_health(at, source_only=True)["comparison_eligible"])
                self.assertEqual(report["paper"]["comparison_eligible"], case == "fresh")
                self.assertEqual(runtime.counts["unchanged_book_mark"], int(case == "fresh"))
                position = report["paper"]["positions"]["0"]
                if case == "fresh":
                    self.assertEqual(position["mark_basis"], "unchanged_book_mark")
                    self.assertEqual(position["provider_age_seconds"], 61)
                    self.assertEqual(position["receipt_age_seconds"], 0)
                    self.assertEqual(position["receipt_time"], at)
                    self.assertEqual(position["provider_time"], book["timestamp"])
                    self.assertFalse(account.summary(kr_event(187)["received_at"])["comparison_eligible"])
                else:
                    self.assertNotEqual(position["mark_basis"], "unchanged_book_mark")
                self.assertIsNone(report["paper"]["account"]["bid_liquidation_equity_estimate_krw"])
                self.assertEqual(before, (account._books, account.book.liquidity, account.pending,
                                          account.book.trades, account.book.order_attempts))

    async def test_rest_publication_retains_response_completion_through_cache_hit(self) -> None:
        def response(symbol: str) -> dict[str, object]:
            self.current += timedelta(seconds=2)
            return self.book(START)

        self.client.book.side_effect = response
        publish = Mock()
        await fetch_rest_book(self.gateway, "A", StringIO(), publish, AsyncMock())
        completion = (START + timedelta(seconds=2)).isoformat()
        publish.assert_called_once_with("book", ("A", self.book(START)), received=completion)
        self.current += timedelta(seconds=3)
        cached = await self.gateway.book("US", "A", max_age=60)
        self.assertIn("A", cached.cache_hits)
        self.assertEqual(cached.require("A").received_time, completion)

    async def test_ws_book_prevents_duplicate_rest_and_account_lag_does_not_trigger_repair(
        self,
    ) -> None:
        ws = self.gateway.ingest_book(
            "US", "A", self.book(START - timedelta(seconds=1)),
            received_time=START.isoformat(),
        )
        raw = StringIO()
        publish = Mock()
        failure = AsyncMock()
        await fetch_rest_book(self.gateway, "A", raw, publish, failure)
        self.client.book.assert_not_called()
        publish.assert_not_called()
        self.assertEqual(raw.getvalue(), "")

        runtime = Mock(spec=Runtime)
        runtime.protected.return_value = {"A"}
        runtime.stale_held_symbols.return_value = {"A"}
        repair = AsyncMock()
        await recover_held_quotes(runtime, repair, {}, float("inf"), gateway=self.gateway)
        repair.assert_not_awaited()
        runtime.stale_held_symbols.assert_not_called()

        self.current += timedelta(seconds=62)
        await recover_held_quotes(runtime, repair, {}, float("inf"), gateway=self.gateway)
        repair.assert_awaited_once_with("A")
        rest = self.book(self.current - timedelta(seconds=1))
        self.client.book.return_value = rest
        await fetch_rest_book(self.gateway, "A", raw, publish, failure, repair=True)
        self.client.book.assert_called_once_with("A")
        publish.assert_called_once_with("book", ("A", rest), received=self.current.isoformat())
        payload = json.loads(raw.getvalue())
        self.assertEqual(payload["received_at"], self.current.isoformat())
        self.assertEqual(payload["source_identity"], "toss-rest")
        self.assertGreater(payload["published_sequence"], ws.published_sequence)

    async def test_fixed_candle_boundary_reuses_provider_call_and_respects_inclusive_end(self) -> None:
        first = completed_candle_before(self.current.isoformat(), timestamp_is_end=True)
        self.client.candles.return_value = {
            "candles": [{"timestamp": first, "closePrice": "10", "highPrice": "10.1"}]
        }
        one = await self.gateway.candles("US", "A", first, 90, max_age=90)
        self.current += timedelta(seconds=30)
        second = completed_candle_before(self.current.isoformat(), timestamp_is_end=True)
        two = await self.gateway.candles("US", "A", second, 90, max_age=90)
        self.assertEqual(second, first)
        self.assertEqual(two.require("A"), one.require("A"))
        self.assertEqual(two.cache_hits, ("A",))
        self.client.candles.assert_called_once_with("A", first, 90)
        self.assertEqual(
            completed_candle_before(self.current.isoformat(), timestamp_is_end=False),
            "2026-11-10T14:59:00+00:00",
        )

    async def test_watch_and_held_repair_share_retry_gate_after_stale_response(self) -> None:
        monotonic = 100.0
        clock = SimpleNamespace(monotonic=lambda: monotonic)
        runtime = Mock(spec=Runtime)
        raw, publish, failure = StringIO(), Mock(), AsyncMock()
        self.client.book.side_effect = lambda symbol: {
            **self.book(self.current - timedelta(seconds=61)), "symbol": symbol,
        }
        stale_until: dict[str, float] = {}

        async def repair(symbol: str) -> None:
            await fetch_rest_book(
                self.gateway, symbol, raw, publish, failure, repair=True,
                stale_until=stale_until if symbol == "B" else None,
            )

        with patch("tools.run_async_live_validation.time", clock):
            for symbol, shared in (("A", False), ("B", True)):
                attempts: dict[str, float] = {}
                runtime.protected.return_value = {symbol}
                await fetch_rest_book(
                    self.gateway, symbol, raw, publish, failure,
                    attempted_at=attempts if shared else None,
                    stale_until=stale_until if shared else None,
                )
                await recover_held_quotes(
                    runtime, repair, attempts, 200, gateway=self.gateway,
                    stale_until=stale_until if shared else None,
                )
            self.assertEqual(
                [call.args for call in self.client.book.call_args_list],
                [("A",), ("A",), ("B",)],
            )

            monotonic += 6
            await recover_held_quotes(
                runtime, repair, attempts, 200, gateway=self.gateway, stale_until=stale_until,
            )
            self.assertEqual(self.client.book.call_count, 3)
            monotonic += 4
            await recover_held_quotes(
                runtime, repair, attempts, 200, gateway=self.gateway, stale_until=stale_until,
            )
            await fetch_rest_book(
                self.gateway, "B", raw, publish, failure, attempted_at=attempts,
                stale_until=stale_until,
            )
            self.assertEqual(self.client.book.call_count, 4)
            self.gateway.ingest_book(
                "US", "B", self.book(self.current), received_time=self.current.isoformat(),
            )
            monotonic += 1
            await recover_held_quotes(
                runtime, repair, attempts, 200, gateway=self.gateway, stale_until=stale_until,
            )
            self.assertNotIn("B", stale_until)
            monotonic += 4
            await fetch_rest_book(
                self.gateway, "B", raw, publish, failure, attempted_at=attempts,
                stale_until=stale_until,
            )
        self.assertEqual(self.client.book.call_count, 4)
        self.assertEqual([call.args[1].code for call in failure.await_args_list], [
            "stale_market_data", "stale_market_data", "stale_market_data", "stale_market_data",
        ])
        self.assertEqual(raw.getvalue(), "")
        publish.assert_not_called()

    async def test_unusable_cached_book_does_not_bypass_response_freshness(self) -> None:
        self.gateway.ingest_book(
            "US", "A", {**self.book(START), "asks": []}, received_time=START.isoformat(),
        )
        self.client.book.return_value = self.book(START - timedelta(seconds=61))
        raw, publish, failure = StringIO(), Mock(), AsyncMock()
        await fetch_rest_book(self.gateway, "A", raw, publish, failure)
        self.client.book.assert_called_once_with("A")
        (failed,) = failure.await_args_list
        self.assertEqual(failed.args[1].code, "stale_market_data")
        self.assertEqual(raw.getvalue(), "")
        publish.assert_not_called()

    async def test_due_held_book_can_publish_before_chart_cooldown_ends(self) -> None:
        monotonic = 100.0
        clock = SimpleNamespace(time=lambda: self.current.timestamp(), monotonic=lambda: monotonic)
        raw, publish, failure = StringIO(), Mock(), AsyncMock()
        runtime = Mock(spec=Runtime)
        runtime.protected.return_value = {"A"}
        self.client.book.return_value = self.book(START)

        async def repair(symbol: str) -> None:
            nonlocal monotonic
            await fetch_rest_book(self.gateway, symbol, raw, publish, failure, repair=True)
            monotonic += 1
            self.current += timedelta(seconds=1)

        async def recover() -> None:
            await recover_held_quotes(runtime, repair, {}, 104, gateway=self.gateway)

        async def sleep(remaining: float) -> None:
            self.assertEqual(remaining, 3)
            publish.assert_called_once_with(
                "book", ("A", self.book(START)), received=START.isoformat(),
            )

        retry = ApiError("fixture chart cooldown", status=429, retry_at=START.timestamp() + 8)
        with (
            patch("tools.run_async_live_validation.time", clock),
            patch("tools.run_async_live_validation.asyncio", SimpleNamespace(sleep=sleep)),
        ):
            await wait_for_rest_cooldown(retry, 104, before_wait=recover)
            await wait_for_rest_cooldown(retry, monotonic, before_wait=recover)
        self.client.book.assert_called_once_with("A")
        failure.assert_not_awaited()

    async def test_pending_stream_frame_cannot_refresh_rest_book(self) -> None:
        self.client.book.return_value = self.book(START)
        original = (await self.gateway.book("US", "A")).require("A")
        self.current += timedelta(seconds=5)
        message = json.dumps({"type": "message", "topic": "orderbook:us:A",
                              "data": self.book(self.current)})
        ws = Mock(send=AsyncMock(), recv=AsyncMock(side_effect=[message, asyncio.CancelledError()]))
        conn = AsyncMock()
        conn.__aenter__.return_value = ws
        target = Mock(desired=["A"])
        target.protected.return_value = set()
        stats: dict[str, Any] = {"connections": 0, "acks": [], "faults": []}
        raw = StringIO()
        with (
            patch("tools.market_stream.connect_market_stream", return_value=conn),
            self.assertRaises(asyncio.CancelledError),
        ):
            await receive_market_stream(
                target, self.gateway, market="US", token="fixture",
                deadline=asyncio.get_running_loop().time() + 10, started=0, duration=10,
                adaptive=True, raw=raw, stats=stats, record=Mock(), resync=asyncio.Event(),
                audit=Mock(), clock=self.current.isoformat,
            )
        cached = self.gateway.cached(DataRequest("US", "book", ("A",), max_age=30))
        self.assertEqual(cached["A"], original)
        self.assertEqual(stats["ignored_market_frames"], {"before_first_ack": 1})
        self.assertEqual(stats.get("market_messages", 0), 0)
        target.publish.assert_not_called()
        self.assertNotIn("published_sequence", raw.getvalue())

    async def test_rest_cannot_replace_newer_stream_source_when_response_arrives_later(self) -> None:
        ws = self.gateway.ingest_book(
            "US", "A", self.book(START), received_time=START.isoformat(),
        )
        self.current += timedelta(seconds=5)
        self.client.book.return_value = self.book(START - timedelta(seconds=1))
        fetched = (await self.gateway.book("US", "A")).require("A")
        self.assertGreater(fetched.published_sequence, ws.published_sequence)
        latest = self.gateway.cached(DataRequest("US", "book", ("A",), max_age=30))
        self.assertEqual(latest["A"], ws)


    async def test_campaign_price_collector_writes_real_gateway_store(self) -> None:
        settings = SimpleNamespace(data={"limits": {}})
        self.client.settings = settings
        self.client.access_token.return_value = "fixture-token"
        self.client.listed.return_value = [{"symbol": "A"}]
        self.client.calendar.return_value = {}
        self.client.get.return_value = {}
        self.client.prices.return_value = [
            {
                "symbol": "A",
                "currency": "USD",
                "timestamp": START.isoformat(),
                "lastPrice": "10",
            }
        ]
        client_module = ModuleType("websockets.asyncio.client")
        vars(client_module)["connect"] = Mock(side_effect=AssertionError("fixture needs no connection"))
        errors = ModuleType("websockets.exceptions")
        vars(errors)["ConnectionClosed"] = type("ConnectionClosed", (Exception,), {})
        vars(errors)["InvalidStatus"] = type("InvalidStatus", (Exception,), {})
        vars(errors)["WebSocketException"] = type("WebSocketException", (Exception,), {})
        modules = {
            "websockets": ModuleType("websockets"),
            "websockets.asyncio": ModuleType("websockets.asyncio"),
            "websockets.asyncio.client": client_module,
            "websockets.exceptions": errors,
        }
        reached = asyncio.Event()
        read_prices = MarketDataGateway.prices

        async def capture_prices(
            gateway: MarketDataGateway, market: str, symbols: list[str],
        ) -> DataResult:
            result = await read_prices(gateway, market, symbols)
            reached.set()
            return result

        async def park(_runtime: Runtime) -> None:
            await asyncio.Future()

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict("sys.modules", modules),
            patch("tools.run_async_live_validation.Settings.load", return_value=settings),
            patch("tools.run_async_live_validation.CachedTokenClient", return_value=self.client),
            patch("tools.run_async_live_validation.read_spec", return_value=b"{}"),
            patch("tools.run_async_live_validation.now", return_value=START.isoformat()),
            patch.object(MarketDataGateway, "prices", new=capture_prices),
            patch.object(Runtime, "consume", new=park),
        ):
            output = Path(directory) / "run"
            task = asyncio.create_task(campaign(output, 30, 100))
            try:
                await asyncio.wait_for(reached.wait(), 3)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.client.prices.assert_called_once_with(["A"])
            repository = MarketDataRepository(output / "market-data.sqlite3")
            try:
                rows = repository.lookup(
                    DataRequest("US", "price", ("A",), max_age=30), now=START.isoformat()
                )
                self.assertEqual(rows["A"].payload["lastPrice"], "10")
                self.assertEqual(rows["A"].received_time, START.isoformat())
                self.assertEqual(rows["A"].source_identity, "toss-rest")
            finally:
                repository.close()
            self.assertTrue((output / "runtime-audit.sqlite3").is_file())


    async def test_held_repair_respects_shared_price_cooldown_through_cutoff(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            settings = Settings(root, {"limits": {"minimum_request_interval": 0.08}})
            db = sqlite3.connect(root / "fixture.sqlite3", check_same_thread=False)
            self.addCleanup(db.close)
            db.execute(
                "CREATE TABLE rate_limits(name TEXT PRIMARY KEY, next_at REAL, interval REAL,"
                " failures INTEGER DEFAULT 0, data TEXT)"
            )
            store = SimpleNamespace(db=db, transaction=lambda *, write: db, role="fixture")
            client = MarketClient(settings, store=store)
            retry_at = client._rate_result("MARKET_DATA", {"Retry-After": "60"}, True)

            async def parked(*args: object, **kwargs: object) -> None:
                await asyncio.Future()

            with (
                patch("tools.run_async_live_validation.receive_market_stream", parked),
                patch("tools.run_async_live_validation.Settings.load", return_value=settings),
                patch("tools.run_async_live_validation.CachedTokenClient", return_value=client),
                patch("tools.run_async_live_validation.read_spec", return_value=b"{}"),
                patch.object(client, "access_token", return_value="fixture") as token,
                patch.object(client, "listed", return_value=[{"symbol": "005930"}]),
                patch.object(client, "calendar", return_value={}),
                patch.object(client.opener, "open", side_effect=AssertionError) as http,
                patch.object(client, "prices", wraps=client.prices) as prices,
                patch.object(client, "book", wraps=client.book) as book,
                patch.object(Runtime, "protected",
                             side_effect=lambda: {"005930"} if prices.called else set()),
            ):
                output = root / "run"
                await campaign(output, 2, 100000, market=KR, profile="broker-constrained")
            prices.assert_called_once()
            book.assert_called_once_with("005930")
            token.assert_called_once()
            http.assert_not_called()
            self.assertEqual(store.db.execute(
                "SELECT next_at FROM rate_limits WHERE name='MARKET_DATA'"
            ).fetchone()[0], retry_at)
            status = json.loads((output / "status.json").read_text())
            comparison = json.loads((output / "comparison.json").read_text())
            self.assertEqual(status["state"], "incomplete")
            self.assertEqual(status["price_sweeps"], comparison["price_sweeps"])
            self.assertFalse(comparison["complete"])
            metrics = status["price_sweeps"]
            self.assertEqual(metrics["successful"], 0)
            self.assertTrue(metrics["replacement_pending"])
            self.assertEqual(metrics["last_sweep_outcome"], "cutoff")
            self.assertEqual(metrics["delays"], 1)
            self.assertGreater(metrics["wait_seconds"], 1)
            lines = (output / "events.jsonl").read_text().splitlines()
            events = [json.loads(line) for line in lines]
            failures = [row for row in events if row["kind"] == "rest_symbol_failure"]
            self.assertEqual([(row["code"], row["retry_at"]) for row in failures],
                             [("cooldown", retry_at)])

    async def test_campaign_cutoff_after_prior_sweep(self) -> None:
        settings = SimpleNamespace(data={"limits": {}})
        symbols = [f"{n:06}" for n in range(201)]
        self.client.settings = settings
        self.client.access_token.return_value = "fixture"
        self.client.listed.return_value = [{"symbol": symbol} for symbol in symbols]
        self.client.calendar.return_value = {}

        async def scripted_stream(target: Runtime, gateway: MarketDataGateway, **kwargs: Any) -> None:
            tick = 200 - float(case.split("_")[-1]) if case.startswith("initial_age_") else 100.0
            steps = iter(script)
            wanted = symbols[:1]
            target.desired = wanted
            declaration: list[dict[str, Any]] = []

            async def send(wire: str) -> None:
                if wire != "PING":
                    declaration[:] = json.loads(wire)

            async def recv() -> str:
                nonlocal tick
                step = next(steps, "end")
                if step.startswith("cut"):
                    tick = 200
                    await asyncio.Future()
                if step == "end":
                    tick = 200
                    return '{"type":"pong"}'
                if step.startswith("at"):
                    tick = float(step[2:])
                    return '{"type":"pong"}'
                tick += 1
                keys = [f"{d['type']}:{v}" for d in declaration[1:] for v in d["codes"]]
                if step in ("ack", "reject"):
                    return json.dumps({
                        "type": "subscriptions", **declaration[0],
                        "subscribed": keys if step == "ack" else [],
                        "rejected": [] if step == "ack" else [
                            {"target": key, "code": "stock-not-found", "message": "fixture"}
                            for key in keys
                        ],
                    })
                if step == "trade":
                    return json.dumps({"type": "message", "topic": keys[0], "data": {}})
                if step in ("fail", "down"):
                    return json.dumps({"type": "error", **declaration[0], "error": {
                        "code": "no-codes" if step == "fail" else "server-shutdown",
                        "message": "fixture",
                    }})
                target.desired = {"replace": symbols[1:2], "change": symbols[2:3], "none": []}[step]
                return '{"type":"pong"}'

            async def sleep(delay: float) -> None:
                nonlocal tick
                tick += delay
                if not target.desired:
                    tick = 200

            connections = 0

            def connect(*args: Any) -> Any:
                nonlocal connections, tick
                connections += 1
                if "open_failure" in case and connections == 2:
                    if "recovered" not in case:
                        tick = 200
                    raise OSError("fixture")
                connection = AsyncMock()
                connection.__aenter__.return_value = Mock(send=send, recv=recv, close=AsyncMock())
                return connection

            with (
                patch("tools.market_stream.connect_market_stream", connect),
                patch("tools.market_stream.time", SimpleNamespace(monotonic=lambda: tick)),
                patch("tools.market_stream.asyncio", SimpleNamespace(sleep=sleep, wait_for=asyncio.wait_for)),
            ):
                await receive_market_stream(target, gateway, **(kwargs | {"started": 100, "deadline": 200}))

        def rows(batch: list[str]) -> list[dict]:
            return [{"symbol": s, "currency": "KRW", "timestamp": START.isoformat(),
                     "lastPrice": "1"} for s in batch]

        good = ["ack", "trade"]
        cases = [
            ("healthy", good, None), ("sweep_retry", good, None),
            ("routine_reconnect", good + ["at190", "down"], None),
            ("routine_replacement", good + ["at190", "replace"], None),
            ("no_symbols", good + ["none"], None), ("never_ack", [], "ack_timeout"),
            ("all_rejected", ["reject"], "no_usable_symbols"),
            ("rejected_recovered", ["reject", "change", "ack", "trade"], None),
            ("open_failure", good + ["down"], "connection_failed"),
            ("open_failure_recovered", good + ["down", "ack"], None),
            ("disconnect", good + ["at185", "down", "down"], "connection_failed"),
            ("disconnect_recovered", good + ["down", "down", "ack"], None),
            ("declined", good + ["replace", "fail"], "declaration_failed"),
            ("declined_none", good + ["replace", "fail", "none"], "declaration_failed"),
            ("initial_declined_retry", ["fail", "change", "ack", "trade"], None),
            ("declined_recovered", good + ["replace", "fail", "change", "ack"], None),
            ("timeout", good + ["replace", "at190"], "ack_timeout"),
            ("timeout_recovered", good + ["replace", "at190", "ack"], None),
        ]
        for age in (19.9, 20, 20.1):
            cases.append((f"initial_age_{age}", ["cut"], "ack_timeout" if age > 20 else None))
        for transition, offset in (("replace", 1), ("down", 3)):
            for age in (19.9, 20, 20.1):
                cases.append((f"{transition}_{age}", good + [
                    f"at{200 - age - offset}", transition, "cut",
                ], "ack_timeout" if age > 20 else None))
        for case, script, problem in cases:
            retry = case == "sweep_retry"
            with (
                self.subTest(case=case),
                tempfile.TemporaryDirectory() as directory,
                patch("tools.run_async_live_validation.Settings.load", return_value=settings),
                patch("tools.run_async_live_validation.read_spec", return_value=b"{}"),
                patch("tools.run_async_live_validation.DeadlineMarketClient",
                      return_value=self.client),
                patch("tools.run_async_live_validation.receive_market_stream", scripted_stream),
            ):
                sequence: list = [rows(symbols[:200]), rows(symbols[200:]), rows(symbols[:200])]
                if retry:
                    sequence.extend([ApiError("fixture", code="cooldown"), rows(symbols[200:])])
                sequence.append(CampaignCutoff())
                def read_batch(_symbols: list[str], replies: list = sequence) -> list[dict]:
                    reply = replies.pop(0)
                    if isinstance(reply, ApiError):
                        reply.retry_at = datetime.now(UTC).timestamp() + 0.05
                    if isinstance(reply, BaseException):
                        raise reply
                    return reply

                self.client.prices.side_effect = read_batch
                output = Path(directory) / "run"
                await campaign(output, 2, 100000, market=KR, profile="broker-constrained",
                               adaptive=True, end_epoch=datetime.now(UTC).timestamp() + 1.5)
                status = json.loads((output / "status.json").read_text())
                comparison = json.loads((output / "comparison.json").read_text())
                self.assertEqual(sequence, [])
                self.assertEqual(status["price_sweeps"]["successful"], 1)
                self.assertEqual(status["price_sweeps"]["last_sweep_outcome"], "cutoff")
                self.assertEqual(status["price_sweeps"]["replacement_pending"], retry)
                self.assertEqual(status["checks"]["price_sweep_coverage"], not retry)
                covered = problem is None and not case.startswith("initial_age_")
                self.assertEqual(status["stream_coverage_problem"], problem)
                self.assertEqual(status["checks"]["stream_observed"], covered)
                self.assertEqual(status["stream_symbols"], 0)
                self.assertEqual(status["state"], "complete" if covered and not retry else "incomplete")
                self.assertEqual(comparison["complete"], covered and not retry)
                self.assertEqual(comparison["stream_coverage_problem"], problem)

    async def test_kr_price_publication_keeps_batch_receipts(self) -> None:
        settings = SimpleNamespace(data={"limits": {}})
        symbols = [f"{n:06}" for n in range(201)]
        self.client.settings = settings
        self.client.access_token.return_value = "fixture"
        self.client.listed.return_value = [{"symbol": symbol} for symbol in symbols]
        self.client.calendar.return_value = {}
        self.client.prices.side_effect = lambda batch: [
            {"symbol": symbol, "currency": "KRW", "timestamp": START.isoformat(), "lastPrice": "1"}
            for symbol in batch
        ]
        published = asyncio.Event()
        commit = Runtime._commit

        def committed(runtime: Runtime, entry: dict) -> None:
            commit(runtime, entry)
            if entry["kind"] == "selection":
                published.set()

        with (
            tempfile.TemporaryDirectory() as directory,
            patch("tools.run_async_live_validation.Settings.load", return_value=settings),
            patch("tools.run_async_live_validation.DeadlineMarketClient", return_value=self.client),
            patch("tools.run_async_live_validation.read_spec", return_value=b"{}"),
            patch.object(Runtime, "_commit", committed),
            patch("tools.market_stream.connect_market_stream", side_effect=AssertionError),
        ):
            output = Path(directory) / "run"
            path = Path(directory) / "journal.sqlite3"
            cutoff = datetime.now(UTC).timestamp() + 30
            run = asyncio.create_task(campaign(
                output, 30, 100000, market=KR, profile="broker-constrained",
                adaptive=True, journal_path=path, end_epoch=cutoff,
            ))
            try:
                await asyncio.wait_for(published.wait(), 3)
            finally:
                run.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await run
            with gzip.open(output / "market.jsonl.gz", "rt") as stream:
                events = [json.loads(line) for line in stream]
            batch_rows = [row for row in events if row.get("kind") == "prices"]
            sweep, = [row for row in events if row.get("kind") == "rest_prices"]
            self.assertEqual([len(row["rows"]) for row in batch_rows], [200, 1])
            receipts = {item["symbol"]: item["received_at"] for item in sweep["observations"]}
            for row in batch_rows:
                self.assertEqual(row["received_at"], sweep["received_at"])
                self.assertEqual(row["observation_receipts"],
                                 {s: receipts[s] for s in row["symbols"]})
                self.assertLess(max(row["observation_receipts"].values()), row["received_at"])
                self.assertLess(events.index(row), events.index(sweep))
            self.assertLess(receipts[symbols[0]], receipts[symbols[-1]])
            with AdaptiveJournal.open(path, journal_identity(100000, cutoff, KR),
                                      resume=True) as journal:
                entries = list(journal.events())
                selection, = [entry for entry in entries if entry["kind"] == "selection"]
                self.assertGreaterEqual(selection["received"], sweep["received_at"])
                replay = Runtime(100000, Mock(), profile="broker-constrained", adaptive=True,
                                 market=KR, end_epoch=cutoff, concurrent_accounts=True)
                try:
                    await replay.restore(journal)
                    self.assertEqual(replay.sequence, entries[-1]["sequence"])
                finally:
                    await replay.close()

    async def test_rejected_stream_frames_are_recorded_without_payload(self) -> None:
        settings = SimpleNamespace(data={"limits": {}})
        self.client.settings = settings
        self.client.access_token.return_value = "fixture-token"
        self.client.listed.return_value = []
        self.client.calendar.return_value = {}
        self.client.get.return_value = {}
        ws = Mock()
        ws.send = AsyncMock()
        connection = AsyncMock()
        connection.__aenter__.return_value = ws
        client_module = ModuleType("websockets.asyncio.client")
        connect = Mock(return_value=connection)
        vars(client_module)["connect"] = connect
        errors = ModuleType("websockets.exceptions")
        for name in ("ConnectionClosed", "InvalidStatus", "WebSocketException"):
            vars(errors)[name] = type(name, (Exception,), {})
        modules = {
            "websockets": ModuleType("websockets"),
            "websockets.asyncio": ModuleType("websockets.asyncio"),
            "websockets.asyncio.client": client_module,
            "websockets.exceptions": errors,
        }

        async def select(runtime: Runtime) -> None:
            runtime.desired = ["A"]
            await asyncio.Future()

        malformed = b'{"secret-fixture"'
        unsubscribed = json.dumps({"type": "message", "topic": "orderbook:us:secret-fixture"})
        bad_book = json.dumps({"type": "message", "topic": "orderbook:us:A", "data": []})
        acknowledgement = json.dumps({
            "type": "subscriptions", "id": "req-1", "rejected": [], "subscribed": ["trade:us:A", "orderbook:us:A"],
        })
        invalid_ack = '{"type":"subscriptions","id":"req-1","rejected":[],"subscribed":[42]}'
        mismatched_ack = '{"type":"subscriptions","id":"req-1","rejected":[],"subscribed":["trade:us:A"]}'
        accepted = json.dumps({
            "type": "message", "topic": "orderbook:us:A", "data": self.book(START),
        })
        denied = json.dumps({
            "type": "subscriptions", "id": "req-1", "subscribed": ["trade:us:A"],
            "rejected": [{"target": "orderbook:us:A", "code": "stock-not-found",
                          "message": "secret-fixture"}],
        })
        fixtures: list[tuple[tuple[str | bytes, ...], tuple[tuple[str | bytes, str], ...], bool]] = [
            ((malformed,), ((malformed, "invalid_json"),), False),
            ((accepted, accepted, acknowledgement, accepted, malformed),
             ((accepted, "before_first_ack"), (malformed, "invalid_json")), True),
            ((denied, accepted, malformed),
             ((accepted, "rejected_symbol"), (malformed, "invalid_json")), False),
            ((denied,), ((denied, "protected_subscription_rejected"),), False),
            (('["secret-fixture"]',), (('["secret-fixture"]', "non_object"),), False),
            ((acknowledgement, '{"type": "secret-fixture"}', accepted, malformed),
             (('{"type": "secret-fixture"}', "unknown_type"), (malformed, "invalid_json")), True),
            ((invalid_ack,), ((invalid_ack, "invalid_subscription"),), False),
            ((mismatched_ack,), ((mismatched_ack, "subscription_mismatch"),), False),
            ((acknowledgement, unsubscribed, accepted, malformed),
             ((unsubscribed, "unexpected_topic"), (malformed, "invalid_json")), True),
            ((acknowledgement, bad_book, accepted, malformed),
             ((bad_book, "invalid_orderbook_data"), (malformed, "invalid_json")), True),
        ]
        for offered, expected_code in (
            ("auth-revoked", "auth-revoked"), ("no-codes", "provider_error"),
            ("secret-fixture", "provider_error"),
        ):
            wire_error = json.dumps({
                "type": "error", "id": "secret-fixture",
                "error": {"code": offered, "message": "fixture-token"},
            })
            fixtures.append(((wire_error,), ((wire_error, expected_code),), False))
            if offered == "auth-revoked":
                fixtures.append(((acknowledgement, wire_error), ((wire_error, expected_code),),
                                 False))
        malformed_error = '{"type":"error","error":{"code":"server-shutdown"}}'
        fixtures.append(((malformed_error,), ((malformed_error, "provider_error"),), False))
        rejection = '{"type":"subscriptions","id":"req-1","subscribed":[],"rejected":["secret-fixture"]}'
        fixtures.append(((rejection,), ((rejection, "invalid_subscription"),), False))
        for frames, rejected, valid_book_expected in fixtures:
            with (
                self.subTest(code=rejected[0][1]),
                tempfile.TemporaryDirectory() as directory,
                patch.dict("sys.modules", modules),
                patch("tools.market_stream.connect_market_stream", connect),
                patch("tools.run_async_live_validation.Settings.load", return_value=settings),
                patch("tools.run_async_live_validation.CachedTokenClient", return_value=self.client),
                patch("tools.run_async_live_validation.read_spec", return_value=b"{}"),
                patch("tools.run_async_live_validation.now", return_value=START.isoformat()),
                patch.object(Runtime, "consume", new=select),
                patch.object(Runtime, "protected", return_value={"A"} if frames == (denied,) else set()),
            ):
                connect.reset_mock()
                ws.send.reset_mock()
                ws.recv = AsyncMock(side_effect=frames)
                output = Path(directory) / "run"
                with self.assertRaisesRegex(SystemExit, "Live validation failed"):
                    await campaign(output, 30, 100, profile="broker-constrained")
                connect.assert_called_once()
                self.assertEqual(ws.recv.await_count, len(frames))
                self.assertEqual(ws.send.await_count, 2)
                subscription, ping = (call.args[0] for call in ws.send.await_args_list)
                self.assertEqual(json.loads(subscription), [
                    {"id": "req-1"},
                    {"type": "trade:us", "codes": ["A"]},
                    {"type": "orderbook:us", "codes": ["A"]},
                ])
                self.assertEqual(ping, "PING")
                status = json.loads((output / "status.json").read_text())
                self.assertEqual(status["connections"], 1)
                self.assertEqual(len(status["acks"]), int(acknowledgement in frames or denied in frames))
                if denied in frames:
                    comparison = json.loads((output / "comparison.json").read_text())
                    for evidence in (status, comparison):
                        self.assertEqual(evidence["subscription_rejection_codes"], {"stock-not-found": 1})
                        self.assertEqual(evidence["rejected_topics"], 1)
                        self.assertEqual(evidence["stream_symbols"], 0)
                    self.assertFalse(comparison["complete"])
                if rejected[0][1] in ("auth-revoked", "provider_error", "protected_subscription_rejected"):
                    self.assertEqual(status["api_code"], rejected[0][1])
                    self.assertFalse(retryable_exit({"returncode": 1}, status))
                    if rejected[0][1] == "auth-revoked":
                        self.assertIsNone(status["api_status"])
                self.assertEqual(
                    status.get("market_messages", 0),
                    int(valid_book_expected) + int(rejected[0][1] == "invalid_orderbook_data"),
                )
                with gzip.open(output / "market.jsonl.gz", "rt") as stream:
                    raw = stream.read()
                self.assertNotIn("secret-fixture", raw)
                self.assertNotIn("fixture-token", raw)
                rows = [json.loads(line) for line in raw.splitlines()]
                observed = [row for row in rows if row.get("kind") == "websocket_frame_failure"]
                expected = []
                for wire, code in rejected:
                    data = wire.encode("utf-8") if isinstance(wire, str) else wire
                    expected.append({
                        "kind": "websocket_frame_failure",
                        "received_at": START.isoformat(),
                        "frame_type": "text" if isinstance(wire, str) else "binary",
                        "byte_length": len(data),
                        "sha256": hashlib.sha256(data).hexdigest(),
                        "code": code,
                    })
                    if code in ("provider_error", "auth-revoked") and wire != rejection:
                        detail = json.loads(wire)["error"]
                        safe_code = detail.get("code") if "message" in detail else None
                        expected[-1]["provider_code"] = (
                            safe_code if safe_code in ("auth-revoked", "no-codes") else "other"
                        )
                self.assertEqual(observed, expected)
                published = [row for row in rows if "published_sequence" in row]
                self.assertEqual(len(published), int(valid_book_expected))
                if valid_book_expected:
                    self.assertEqual(published[0]["frame"]["topic"], "orderbook:us:A")


    @unittest.skipUnless(importlib.util.find_spec("websockets"), "Optional WebSocket dependency")
    async def test_local_stream_processing_errors_do_not_reconnect(self) -> None:
        wire = json.dumps({
            "type": "message", "topic": "orderbook:us:A", "data": self.book(START),
        })
        for operation in ("ingest_book", "publish", "write"):
            with self.subTest(operation=operation):
                error = OSError("fixture local failure")
                gateway = Mock(wraps=self.gateway)
                target = Mock(desired=["A"])
                raw = Mock(wraps=StringIO())
                record = Mock()
                audit = Mock()
                ack = json.dumps({"type": "subscriptions", "id": "req-1", "rejected": [],
                                  "subscribed": ["trade:us:A", "orderbook:us:A"]})
                target.protected.return_value = set()
                ws = Mock(send=AsyncMock(), recv=AsyncMock(side_effect=[ack, wire]))
                connection = AsyncMock()
                connection.__aenter__.return_value = ws
                local_operation = {
                    "ingest_book": gateway.ingest_book,
                    "publish": target.publish,
                    "write": raw.write,
                }[operation]
                local_operation.side_effect = error
                with (
                    patch("tools.market_stream.connect_market_stream", return_value=connection) as connect,
                    self.assertRaises(OSError) as raised,
                ):
                    await asyncio.wait_for(
                        receive_market_stream(
                            target, gateway, market="US", token="fixture-token",
                            deadline=asyncio.get_running_loop().time() + 10,
                            started=asyncio.get_running_loop().time(), duration=10,
                            adaptive=True, raw=raw, stats={"connections": 0, "acks": []}, record=record,
                            resync=asyncio.Event(), audit=audit, clock=START.isoformat,
                        ),
                        timeout=1,
                    )
                self.assertIs(raised.exception, error)
                connect.assert_called_once()
                connection.__aexit__.assert_awaited_once()
                self.assertEqual(record.call_count, 2)
                audit.report_exception.assert_not_called()
