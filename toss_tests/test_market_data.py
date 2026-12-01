from __future__ import annotations

import asyncio
import json
import re
import time
import unittest
from collections.abc import AsyncIterator
from contextlib import aclosing, asynccontextmanager
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

from tosslab.market_data import (
    HttpResponse,
    MarketDataError,
    Params,
    TokenFromEnvironment,
    TossMarketData,
)
from tosslab.market_stream import TossOrderbookStream

ORDERBOOK = "/api/v1/orderbook"
PRICES = "/api/v1/prices"
CANDLES = "/api/v1/candles"
LISTINGS = "/api/v1/stocks/all"
STAMP = "2026-11-04T12:30:00+09:00"


def book(currency: str = "USD", timestamp: str | None = STAMP) -> dict:
    return {
        "timestamp": timestamp,
        "currency": currency,
        "bids": [{"price": "10.01", "volume": "12.7"}, {"price": "10", "volume": "0.75"}],
        "asks": [{"price": "10.05", "volume": "6"}],
    }


def ok(value: object, headers: dict[str, str] | None = None) -> HttpResponse:
    return HttpResponse(200, headers or {}, {"result": value})


class RestTests(unittest.IsolatedAsyncioTestCase):
    async def test_identical_waiter_cancellation_preserves_shared_response(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            nonlocal calls
            calls += 1
            self.assertEqual((path, dict(params), token), (ORDERBOOK, {"symbol": "AAPL"}, "token"))
            started.set()
            await release.wait()
            return ok(book())

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        first = asyncio.create_task(client.quote("US", "AAPL"))
        second = asyncio.create_task(client.quote("US", "AAPL", held=True))
        await started.wait()
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        release.set()
        quote = await second
        self.assertEqual(quote.bids, ((Decimal("10.01"), 12),))
        self.assertEqual(quote.asks, ((Decimal("10.05"), 6),))
        self.assertEqual(quote.source_at, datetime.fromisoformat(STAMP))
        self.assertEqual(quote.received_at.utcoffset(), timedelta(0))
        self.assertEqual(await client.quote("US", "AAPL"), quote)
        self.assertEqual(calls, 1)

    async def test_held_caller_promotes_identical_request_across_countries(self) -> None:
        attempts: list[str] = []

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            symbol = dict(params)["symbol"]
            attempts.append(symbol)
            if len(attempts) == 1:
                return ok(
                    book(), {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "0.08"}
                )
            return ok(book("KRW" if symbol == "005930" else "USD"))

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        await client.quote("US", "AAPL")
        waiting = [
            asyncio.create_task(client.quote("US", "TSLA")),
            asyncio.create_task(client.quote("KR", "005930")),
            asyncio.create_task(client.quote("KR", "005930", held=True)),
        ]
        await asyncio.gather(*waiting)
        self.assertEqual(attempts, ["AAPL", "005930", "TSLA"])
        self.assertEqual(client.usage()["MARKET_DATA"], {ORDERBOOK: 3})

    async def test_held_has_reserved_inflight_capacity(self) -> None:
        all_normal_started = asyncio.Event()
        held_started = asyncio.Event()
        release = asyncio.Event()
        active_normal = 0

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            nonlocal active_normal
            if dict(params)["symbol"] == "005930":
                held_started.set()
                return ok(book("KRW"))
            active_normal += 1
            if active_normal == 3:
                all_normal_started.set()
            await release.wait()
            return ok(book())

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        normal = [asyncio.create_task(client.quote("US", f"A{i}")) for i in range(4)]
        try:
            await asyncio.wait_for(all_normal_started.wait(), 1)
            held = asyncio.create_task(client.quote("KR", "005930", held=True))
            await asyncio.wait_for(held_started.wait(), 1)
            await held
            self.assertEqual(active_normal, 3)
        finally:
            release.set()
            await asyncio.gather(*normal)

    async def test_last_waiter_cancelled_while_queued_prevents_request(self) -> None:
        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            return ok(book(), {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "0.1"})

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        await client.quote("US", "AAPL")
        abandoned = asyncio.create_task(client.quote("US", "TSLA"))
        await asyncio.sleep(0)
        abandoned.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await abandoned
        await asyncio.sleep(0.12)
        self.assertEqual(client.usage()["MARKET_DATA"], {ORDERBOOK: 1})
        await client.quote("US", "TSLA")
        self.assertEqual(client.usage()["MARKET_DATA"], {ORDERBOOK: 2})

    async def test_429_blocks_other_market_and_paths_in_same_group_only(self) -> None:
        throttled = asyncio.Event()
        blocked_at = 0.0
        attempts: list[tuple[str, float]] = []

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            nonlocal blocked_at
            attempts.append((path, time.monotonic()))
            if len(attempts) == 1:
                blocked_at = time.monotonic()
                throttled.set()
                return HttpResponse(429, {"Retry-After": "0.15"})
            if path == PRICES:
                return ok([{"symbol": "005930", "currency": "KRW", "timestamp": None}])
            if path == CANDLES:
                return ok({"candles": [], "nextBefore": None})
            return ok(book())

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        first = asyncio.create_task(client.quote("US", "AAPL"))
        await throttled.wait()
        await client.candles("US", "AAPL")
        _, prices = await asyncio.gather(first, client.prices("KR", ["005930"]))
        self.assertEqual(prices[0]["timestamp"], None)
        self.assertEqual([path for path, _ in attempts], [ORDERBOOK, CANDLES, ORDERBOOK, PRICES])
        for _, ts in attempts[2:]:
            self.assertGreaterEqual(ts - blocked_at, 0.145)
        self.assertEqual(client.usage()["MARKET_DATA"], {ORDERBOOK: 2, PRICES: 1})

    async def test_reply_cooldown_clamps_group_to_provider_rate(self) -> None:
        attempts: list[float] = []

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            attempts.append(time.monotonic())
            return ok(book(), {"X-RateLimit-Limit": "2"})

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        await client.quote("US", "AAPL", held=True)
        await client.quote("US", "MSFT", held=True)
        self.assertGreaterEqual(attempts[1] - attempts[0], 0.49)

    async def test_prices_cover_all_batches_and_cache_returns_copies(self) -> None:
        batch_sizes: list[int] = []

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            self.assertEqual(path, PRICES)
            batch = dict(params)["symbols"].split(",")
            batch_sizes.append(len(batch))
            return ok([{"symbol": symbol, "currency": "USD"} for symbol in batch])

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        symbols = [f"A{i:04}" for i in range(410)]
        prices = await client.prices("US", symbols)
        prices[0]["symbol"] = "MUTATED"
        reordered = await client.prices("US", reversed(symbols))
        self.assertEqual([row["symbol"] for row in reordered], symbols)
        self.assertEqual(batch_sizes, [200, 200, 10])

    async def test_exchange_calendar_and_candle_query_parameters(self) -> None:
        attempts: list[tuple[str, dict[str, str]]] = []

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            arguments = dict(params)
            attempts.append((path, arguments))
            if path == LISTINGS:
                return ok([{"exchange": arguments["market"]}])
            if path == CANDLES:
                return ok({"candles": [{"currency": "USD"}], "nextBefore": STAMP})
            return ok({"today": {"date": arguments["date"]}})

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        listings = await client.listings("KR")
        self.assertEqual([row["exchange"] for row in listings], ["KOSPI", "KOSDAQ", "KR_ETC"])
        self.assertEqual(await client.listings("KR"), listings)
        self.assertEqual(
            await client.calendar("US", date(2026, 11, 4)), {"today": {"date": "2026-11-04"}}
        )
        page = await client.candles("US", "AAPL", interval="1d", count=30, adjusted=False)
        await client.candles("US", "AAPL", before=page["nextBefore"])
        self.assertEqual(sum(path == LISTINGS for path, _ in attempts), 3)
        self.assertIn(("/api/v1/market-calendar/US", {"date": "2026-11-04"}), attempts)
        self.assertEqual(attempts[-2][1]["adjusted"], "false")
        self.assertEqual(attempts[-1][1]["before"], STAMP)

    async def test_invalid_books_are_not_cached_and_market_identity_is_checked(self) -> None:
        outcomes = iter([book(timestamp=None), book("KRW"), book()])

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            return ok(next(outcomes))

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        with self.assertRaisesRegex(MarketDataError, "timestamp"):
            await client.quote("US", "AAPL")
        with self.assertRaisesRegex(MarketDataError, "currency"):
            await client.quote("US", "AAPL")
        self.assertEqual((await client.quote("US", "AAPL")).market, "US")
        await asyncio.sleep(0.16)
        self.assertEqual(await client.prices("US", []), [])

    async def test_cache_eviction_and_expiration(self) -> None:
        seen: list[str] = []

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            seen.append(dict(params)["symbol"])
            return ok(book())

        client = TossMarketData(token=lambda: "token", transport=transport, cache_size=1)
        self.addAsyncCleanup(client.aclose)
        await client.quote("US", "AAPL")
        await client.quote("US", "AAPL")
        await client.quote("US", "TSLA")
        await client.quote("US", "AAPL")
        await asyncio.sleep(0.17)
        await client.quote("US", "AAPL")
        self.assertEqual(seen, ["AAPL", "TSLA", "AAPL", "AAPL"])

    async def test_missing_or_rejected_token_never_issues_or_leaks_a_new_one(self) -> None:
        tokens: list[str] = []
        secret = "do_not_display"

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            self.assertEqual(path, ORDERBOOK)
            tokens.append(token)
            return HttpResponse(401, {}, {"error": secret}) if token == secret else ok(book())

        client = TossMarketData(
            token=TokenFromEnvironment("TOSSLAB_TEST_ACCESS_TOKEN"), transport=transport
        )
        self.addAsyncCleanup(client.aclose)
        with patch.dict("os.environ", {"TOSSLAB_TEST_ACCESS_TOKEN": ""}):
            with self.assertRaisesRegex(MarketDataError, "existing Toss OAuth bearer"):
                await client.quote("US", "AAPL")
        self.assertEqual(tokens, [])
        with patch.dict("os.environ", {"TOSSLAB_TEST_ACCESS_TOKEN": secret}):
            with self.assertRaisesRegex(MarketDataError, "^Toss market data returned HTTP 401$"):
                await client.quote("US", "AAPL")
            with self.assertRaisesRegex(MarketDataError, "existing OAuth bearer") as error:
                await client.quote("KR", "005930", held=True)
            self.assertEqual(error.exception.status, 401)
        self.assertEqual(tokens, [secret])
        with patch.dict("os.environ", {"TOSSLAB_TEST_ACCESS_TOKEN": "rotated"}):
            self.assertEqual((await client.quote("US", "AAPL")).symbol, "AAPL")
        self.assertEqual(tokens, [secret, "rotated"])

    async def test_403_does_not_latch_bearer(self) -> None:
        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            if dict(params)["symbol"] == "AAPL":
                return HttpResponse(403, {})
            return ok(book())

        client = TossMarketData(token=lambda: "existing", transport=transport)
        self.addAsyncCleanup(client.aclose)
        with self.assertRaises(MarketDataError) as error:
            await client.quote("US", "AAPL")
        self.assertEqual(error.exception.status, 403)
        self.assertEqual((await client.quote("US", "MSFT")).symbol, "MSFT")

    async def test_nonallowlisted_paths_and_invalid_inputs_never_reach_transport(self) -> None:
        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            self.fail("Unexpected transport attempt")

        client = TossMarketData(token=lambda: "token", transport=transport)
        self.addAsyncCleanup(client.aclose)
        for path in ("/oauth2/token", "/api/v1/orders", "/api/v1/holdings", ORDERBOOK + "/../orders"):
            with self.assertRaisesRegex(MarketDataError, "outside the market data allowlist"):
                await client._get("KR", path, {})
        with self.assertRaises(ValueError):
            await client.quote("US", "AAPL&request=orders")
        with self.assertRaises(ValueError):
            await client.calendar("US", "20261104")
        with self.assertRaises(ValueError):
            await client.candles("KR", "005930", before="2026-11-04T12:00:00")


class _Socket:
    def __init__(self, *, rejected: set[str] | None = None, bad_ack: bool = False) -> None:
        self.rejected = rejected or set()
        self.bad_ack = bad_ack
        self.incoming: asyncio.Queue[str] = asyncio.Queue()
        self.declared: list[str] = []
        self.closed = False

    async def send(self, message: str) -> None:
        if message == "PING":
            self.push({"type": "pong"})
            return
        request_id, *entries = json.loads(message)
        for entry in entries:
            for symbol in entry["codes"]:
                self.declared.append(f"{entry['type']}:{symbol}")
        assert all(re.match(r"^orderbook:(kr|us):", topic) for topic in self.declared)
        acknowledgement = {
            "type": "subscriptions",
            **request_id,
            "subscribed": [topic for topic in self.declared if topic not in self.rejected],
            "rejected": [
                {"target": topic, "code": "stock-not-found", "message": "Invalid"}
                for topic in self.declared
                if topic in self.rejected
            ],
        }
        if self.bad_ack:
            del acknowledgement["rejected"]
        self.push(acknowledgement)

    async def recv(self) -> str:
        return await self.incoming.get()

    def push(self, payload: dict) -> None:
        self.incoming.put_nowait(json.dumps(payload))


class StreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_shared_ack_and_snapshot_then_latest_stream_depth(self) -> None:
        socket = _Socket(rejected={"orderbook:us:NOPE"})
        snapshots: set[str] = set()

        @asynccontextmanager
        async def connect(token: str) -> AsyncIterator[_Socket]:
            self.assertEqual(token, "existing")
            try:
                yield socket
            finally:
                socket.closed = True

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            symbol = dict(params)["symbol"]
            snapshots.add(symbol)
            return ok(book("USD" if symbol == "AAPL" else "KRW"))

        client = TossMarketData(token=lambda: "existing", transport=transport)
        self.addAsyncCleanup(client.aclose)
        stream = TossOrderbookStream(client, connect=connect)
        selections = {"US": ["AAPL", "NOPE"], "KR": ["005930"]}
        async with aclosing(stream.quotes(selections)) as observations:
            first = await asyncio.wait_for(anext(observations), 1)
            second = await asyncio.wait_for(anext(observations), 1)
            self.assertEqual({first.symbol, second.symbol}, {"AAPL", "005930"})
            self.assertEqual(stream.rejections, {"orderbook:us:NOPE": "stock-not-found"})
            self.assertEqual(snapshots, {"AAPL", "005930"})
            self.assertEqual(
                set(socket.declared), {"orderbook:us:AAPL", "orderbook:us:NOPE", "orderbook:kr:005930"}
            )
            for topic, stamp in [
                ("orderbook:us:AAPL", "2026-11-04T12:30:01+09:00"),
                ("orderbook:us:AAPL", "2026-11-04T12:30:02+09:00"),
                ("orderbook:us:AAPL", STAMP),
                ("personal:order:123", "2026-11-04T12:30:03+09:00"),
            ]:
                socket.push({"type": "message", "topic": topic, "data": book(timestamp=stamp)})
            await asyncio.sleep(0)
            updated = await asyncio.wait_for(anext(observations), 1)
            self.assertEqual(updated.source_at.second, 2)
            self.assertEqual(updated.symbol, "AAPL")
        self.assertTrue(socket.closed)

    async def test_invalid_acknowledgement_and_invalid_topics_are_rejected(self) -> None:
        socket = _Socket(bad_ack=True)
        connections = 0

        @asynccontextmanager
        async def connect(token: str) -> AsyncIterator[_Socket]:
            nonlocal connections
            connections += 1
            yield socket

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            self.fail("The stream must not request data without a valid ACK")

        client = TossMarketData(token=lambda: "existing", transport=transport)
        self.addAsyncCleanup(client.aclose)
        stream = TossOrderbookStream(client, connect=connect)
        for selections in ({"US": [f"A{i}" for i in range(101)]}, {"KR": ["AAPL"]}, {"US": ["aapl"]}):
            with self.assertRaises(ValueError):
                await anext(stream.quotes(selections))
        self.assertEqual(connections, 0)
        with self.assertRaisesRegex(MarketDataError, "acknowledgement is incomplete"):
            await anext(stream.quotes({"US": ["AAPL"]}))

    async def test_auth_revoke_closes_stream_and_never_renews_token(self) -> None:
        socket = _Socket()

        @asynccontextmanager
        async def connect(token: str) -> AsyncIterator[_Socket]:
            try:
                yield socket
            finally:
                socket.closed = True

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            return ok(book())

        client = TossMarketData(token=lambda: "existing", transport=transport)
        self.addAsyncCleanup(client.aclose)
        stream = TossOrderbookStream(client, connect=connect)
        async with aclosing(stream.quotes({"US": ["AAPL"]})) as observations:
            await asyncio.wait_for(anext(observations), 1)
            second_stream = TossOrderbookStream(client, connect=connect)
            with self.assertRaisesRegex(MarketDataError, "already active"):
                await anext(second_stream.quotes({"US": ["MSFT"]}))
            socket.push({"type": "error", "error": {"code": "auth-revoked", "message": "revoked"}})
            with self.assertRaisesRegex(MarketDataError, "revoked"):
                await asyncio.wait_for(anext(observations), 1)
        self.assertTrue(socket.closed)

    async def test_server_shutdown_closes_before_reconnect_and_refreshes_snapshot(self) -> None:
        first, second = _Socket(), _Socket()
        sockets = iter([first, second])
        snapshots = 0

        @asynccontextmanager
        async def connect(token: str) -> AsyncIterator[_Socket]:
            socket = next(sockets)
            if socket is second:
                self.assertTrue(first.closed)
            try:
                yield socket
            finally:
                socket.closed = True

        async def transport(path: str, params: Params, token: str) -> HttpResponse:
            nonlocal snapshots
            snapshots += 1
            stamp = (datetime.fromisoformat(STAMP) + timedelta(seconds=snapshots)).isoformat()
            return ok(book(timestamp=stamp))

        client = TossMarketData(token=lambda: "existing", transport=transport)
        self.addAsyncCleanup(client.aclose)
        stream = TossOrderbookStream(client, connect=connect)
        async with aclosing(stream.quotes({"US": ["AAPL"]})) as observations:
            first_book = await asyncio.wait_for(anext(observations), 1)
            first.push({"type": "error", "error": {"code": "server-shutdown", "message": "restart"}})
            second_book = await asyncio.wait_for(anext(observations), 2)
            self.assertGreater(second_book.source_at, first_book.source_at)
            self.assertEqual(second.declared, ["orderbook:us:AAPL"])
        self.assertTrue(second.closed)
