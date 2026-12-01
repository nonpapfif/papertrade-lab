"""Quote classification at the decoded market-data boundary."""

import io
import json
import math
import unittest
from typing import Any

from papertrade.api import MarketClient
from tools.live_execution import classify_book
from tools.paper_market import KR, US


class QuoteContractTests(unittest.TestCase):
    def test_decoded_quantities_in_rest_and_stream_shapes(self) -> None:
        cases: tuple[tuple[Any, bool], ...] = (
            ("0", True), ("-0", True), (0, True), (-0.0, True),
            ("-1e-400", True), (math.nextafter(0.0, -1.0), False),
            ("1e400", False), ("Infinity", False), ("NaN", False),
            (True, False), (None, False), ({}, False),
        )
        for market in (KR, US):
            for side in ("asks", "bids"):
                for value, valid in cases:
                    with self.subTest(market=market.code, side=side, value=value):
                        book: dict[str, Any] = {"currency": market.currency,
                                "asks": [{"price": 5010, "volume": "2"}],
                                "bids": [{"price": "5000", "volume": 2.0}]}
                        book[side].append({"price": "5000", "volume": value})
                        response = io.BytesIO(json.dumps({"result": book}).encode())
                        stream = json.loads(json.dumps({"data": book}))
                        for quote in (MarketClient._payload(response)["result"], stream["data"]):
                            kind, asks, bids = classify_book(market, quote)
                            self.assertEqual(kind, "two_sided" if valid else "quote_invalid")
                            if valid:
                                self.assertEqual((asks, bids), ({5010: 2}, {5000: 2}))

    def test_zero_volume_off_grid_and_signed_padding_on_either_side(self) -> None:
        for side in ("asks", "bids"):
            for price, expected in ((5005, "quote_invalid"), (-0.0, "two_sided")):
                with self.subTest(side=side, price=price):
                    book: dict[str, Any] = {"currency": "KRW", "asks": [{"price": 5010, "volume": 1}],
                            "bids": [{"price": 5000, "volume": 1}]}
                    book[side].insert(0, {"price": price, "volume": "-0.0"})
                    self.assertEqual(classify_book(KR, book)[0], expected)
                    book["currency"] = "USD"
                    self.assertEqual(classify_book(US, book)[0],
                                     "quote_invalid" if price == 0 else "two_sided")


class ProductionBidsOnlyTests(unittest.IsolatedAsyncioTestCase):
    async def test_acknowledged_stream_exits_at_upper_limit(self) -> None:
        await self.check_exit(rest=False)

    async def test_rest_recovery_exits_at_upper_limit(self) -> None:
        await self.check_exit(rest=True)

    async def check_exit(self, *, rest: bool) -> None:
        import asyncio
        import tempfile
        from dataclasses import replace
        from datetime import datetime
        from io import StringIO
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, Mock, patch

        from tests.test_async_layered_paper import kr_event
        from tools.market_data_gateway import MarketDataGateway
        from tools.market_data_repository import MarketDataRepository
        from tools.market_stream import receive_market_stream
        from tools.run_async_live_validation import Runtime, fetch_rest_book

        with tempfile.TemporaryDirectory() as folder:
            run = Runtime(25_000, Mock(), profile="broker-constrained", market=KR)
            self.addAsyncCleanup(run.close)
            symbol = "005930"
            run.desired = run.candidates = [symbol]
            run.regular_window = (0, float("inf"))
            run.features[symbol] = kr_event(0)["feature"]
            provider = Mock()
            repo = MarketDataRepository(Path(folder) / "quotes.db")
            self.addCleanup(repo.close)
            tick = 0
            def timestamp() -> str:
                return kr_event(tick)["received_at"]

            gateway = MarketDataGateway(repo, provider, clock=timestamp, batch_window=0)
            self.addAsyncCleanup(gateway.close)
            stop = False
            topics = [f"trade:kr:{symbol}", f"orderbook:kr:{symbol}"]
            raw = StringIO()
            async def recv() -> str:
                nonlocal tick, stop
                await run.queue.join()
                tick += 1
                if tick == 1:
                    return json.dumps({"type": "subscriptions", "id": "req-1",
                                       "subscribed": topics, "rejected": []})
                if tick == 6:
                    stop = True
                    return '{"type":"pong"}'
                event = kr_event(tick)
                if tick >= 4:
                    run.features[symbol] = replace(event["feature"], r15=-0.01)
                    event["book"]["asks"] = []
                if tick == 5 and rest:
                    event["book"]["asks"], event["book"]["bids"] = event["book"]["bids"], []
                return json.dumps({"type": "message", "topic": topics[1], "data": event["book"]})

            conn = AsyncMock()
            conn.__aenter__.return_value = Mock(recv=recv, send=AsyncMock())
            timer = SimpleNamespace(monotonic=lambda: 300 if stop else 100 + tick)
            with (
                patch("tools.market_stream.connect_market_stream", return_value=conn),
                patch("tools.market_stream.time", timer),
                patch("tools.run_async_live_validation.now", side_effect=timestamp),
            ):
                consumer = asyncio.create_task(run.consume())
                try:
                    await receive_market_stream(
                        run, gateway, market="KR", token="fixture", deadline=200,
                        started=100, duration=100, adaptive=True, raw=raw,
                        stats={"connections": 0, "acks": [], "faults": []}, record=Mock(),
                        resync=asyncio.Event(), audit=Mock(), clock=timestamp,
                    )
                    if rest:
                        self.assertEqual(run.account.pending[0].side, "SELL")
                        row = kr_event(tick)["book"]
                        row["asks"] = []
                        provider.fetch.return_value = {symbol: row}
                        failure = AsyncMock()
                        await fetch_rest_book(gateway, symbol, raw, run.publish, failure,
                                              market=KR)
                        failure.assert_not_awaited()
                    await run.queue.join()
                    self.assertEqual([t["quantity_normalized"] for t in run.account.book.trades],
                                     [4, -4])
                    self.assertFalse(run.account.pending)
                    self.assertFalse(run.account.book.positions)
                    assert run.account.last_at is not None
                    self.assertLessEqual(datetime.fromisoformat(run.account.last_at),
                                         datetime.fromisoformat(timestamp()))
                finally:
                    consumer.cancel()
                    await asyncio.gather(consumer, return_exceptions=True)
