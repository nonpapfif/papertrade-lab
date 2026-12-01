"""Optional live Toss WebSocket for shared KR and US orderbook observations."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import ssl
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any, Protocol
from uuid import uuid4

from .contracts import Quote
from .market_data import (
    MarketDataError,
    TossMarketData,
    _check_market,
    _check_symbol,
    _parse_orderbook,
)

WS_URL = "wss://openapi-ws.tossinvest.com/ws/v1"
_MAX_TOPICS = 100
_KR_SYMBOL = re.compile(r"[A-Z0-9]{6}")


class StreamSocket(Protocol):
    async def send(self, message: str) -> None: ...
    async def recv(self) -> str | bytes: ...


type Connector = Callable[[str], AbstractAsyncContextManager[StreamSocket]]
type TopicMap = dict[str, tuple[str, str]]


class _Disconnected(MarketDataError):
    pass


class _Revoked(MarketDataError):
    pass


@asynccontextmanager
async def _connect(token: str) -> AsyncIterator[StreamSocket]:
    try:
        from websockets import exceptions as errors
        from websockets.asyncio.client import connect
    except ImportError:
        raise MarketDataError("Install the stream extra to use the Toss WebSocket") from None

    class NoRedirect(connect):
        def process_redirect(self, exc: Exception) -> Exception:
            return exc

    logger = logging.Logger("tosslab.websocket")
    logger.disabled = True
    try:
        async with NoRedirect(
            WS_URL,
            additional_headers={"Authorization": f"Bearer {token}"},
            proxy=None,
            ping_interval=None,
            open_timeout=8,
            close_timeout=3,
            logger=logger,
        ) as socket:
            yield socket
    except errors.InvalidStatus as exc:
        status = exc.response.status_code
        if status in {500, 502, 503, 504}:
            raise _Disconnected("Toss WebSocket is temporarily unavailable") from None
        raise MarketDataError(f"Toss WebSocket rejected the handshake (HTTP {status})") from None
    except ssl.SSLCertVerificationError:
        raise MarketDataError("Toss WebSocket TLS verification failed") from None
    except (errors.ConnectionClosed, OSError, TimeoutError):
        raise _Disconnected("Toss WebSocket disconnected") from None
    except errors.WebSocketException:
        raise MarketDataError("Toss WebSocket handshake failed") from None


class TossOrderbookStream:
    """Share a selected-symbol stream through one TossMarketData instance."""

    def __init__(self, market_data: TossMarketData, *, connect: Connector | None = None) -> None:
        self._data = market_data
        self._connect = connect if connect is not None else _connect
        self._rejections: dict[str, str] = {}

    @property
    def rejections(self) -> Mapping[str, str]:
        """Topics rejected by Toss and removed from future declarations in this iterator."""
        return MappingProxyType(self._rejections)

    async def quotes(self, selections: Mapping[str, Iterable[str]]) -> AsyncIterator[Quote]:
        """Yield observations, retaining at most the latest pending book per symbol."""
        topics = _topics(selections)
        if self._data._stream_task is not None:
            raise MarketDataError("A shared Toss WebSocket is already active")
        self._data._bearer()
        self._rejections.clear()
        pending: dict[str, Quote] = {}
        changed = asyncio.Event()
        producer = asyncio.create_task(self._run(topics, pending, changed))
        self._data._stream_task = producer
        producer.add_done_callback(lambda _: changed.set())
        try:
            while True:
                if producer.done():
                    await producer
                    return
                if pending:
                    yield pending.pop(next(iter(pending)))
                else:
                    changed.clear()
                    await changed.wait()
        finally:
            producer.cancel()
            await asyncio.gather(producer, return_exceptions=True)
            self._data._stream_task = None

    async def _run(
        self, topics: TopicMap, pending: dict[str, Quote], changed: asyncio.Event
    ) -> None:
        delay = 1.0
        while True:
            token = self._data._bearer()
            started = asyncio.get_running_loop().time()
            try:
                async with self._connect(token) as socket:
                    acknowledged = await self._subscribe(socket, topics)
                    await self._generation(socket, acknowledged, pending, changed)
            except _Revoked:
                if token == self._data._bearer():
                    raise MarketDataError(
                        "Toss revoked the OAuth bearer. Supply a valid existing token."
                    ) from None
            except (OSError, TimeoutError, _Disconnected):
                if asyncio.get_running_loop().time() - started >= 60:
                    delay = 1.0
            finally:
                pending.clear()
                changed.set()
            await asyncio.sleep(delay + random.uniform(0, delay * 0.25))
            delay = min(delay * 2, 30)

    async def _subscribe(self, socket: StreamSocket, topics: TopicMap) -> TopicMap:
        requested = {topic: key for topic, key in topics.items() if topic not in self._rejections}
        if not requested:
            raise MarketDataError("Toss rejected all requested orderbook topics")
        request_id = uuid4().hex
        declaration: list[dict[str, Any]] = [{"id": request_id}]
        for market in ("KR", "US"):
            symbols = [symbol for country, symbol in requested.values() if country == market]
            if symbols:
                declaration.append({"type": f"orderbook:{market.lower()}", "codes": symbols})
        async with asyncio.timeout(8):
            await socket.send(json.dumps(declaration))
            frame = _frame(await socket.recv())
        _raise_control_error(frame)
        accepted, rejected = _acknowledgement(frame, request_id, requested)
        self._rejections.update(rejected)
        if not accepted:
            raise MarketDataError("Toss rejected all requested orderbook topics")
        return {topic: requested[topic] for topic in requested if topic in accepted}

    async def _generation(
        self,
        socket: StreamSocket,
        topics: TopicMap,
        pending: dict[str, Quote],
        changed: asyncio.Event,
    ) -> None:
        latest: dict[str, Quote] = {}
        pong = asyncio.Event()

        def offer(topic: str, book: Quote) -> None:
            previous = latest.get(topic)
            if previous is not None:
                if (book.source_at, book.received_at) <= (previous.source_at, previous.received_at):
                    return
                if (
                    book.source_at == previous.source_at
                    and book.bids == previous.bids
                    and book.asks == previous.asks
                ):
                    return
            latest[topic] = pending[topic] = book
            changed.set()

        async def snapshot(topic: str, market: str, symbol: str) -> None:
            try:
                book = await self._data.quote(market, symbol, held=True)
            except MarketDataError:
                # A symbol may have no book yet. Its next stream update can initialize it.
                return
            offer(topic, book)

        async def receive() -> None:
            while True:
                frame = _frame(await socket.recv())
                received = datetime.now(UTC)
                _raise_control_error(frame)
                if frame.get("type") == "pong":
                    pong.set()
                    continue
                topic = frame.get("topic")
                if frame.get("type") != "message" or not isinstance(topic, str):
                    continue
                key = topics.get(topic)
                if key is not None:
                    try:
                        book = _parse_orderbook(*key, frame.get("data"), received)
                    except MarketDataError:
                        continue
                    offer(topic, book)

        pulse = asyncio.create_task(_heartbeat(socket, pong))
        reader = asyncio.create_task(receive())
        snapshots = [
            asyncio.create_task(snapshot(topic, *key)) for topic, key in topics.items()
        ]
        try:
            done, _ = await asyncio.wait((reader, pulse), return_when=asyncio.FIRST_COMPLETED)
            for completed in done:
                completed.result()
        finally:
            pending.clear()
            for task in (pulse, reader, *snapshots):
                task.cancel()
            await asyncio.gather(pulse, reader, *snapshots, return_exceptions=True)
            pending.clear()


async def _heartbeat(socket: StreamSocket, pong: asyncio.Event) -> None:
    while True:
        await asyncio.sleep(60)
        pong.clear()
        async with asyncio.timeout(15):
            await socket.send("PING")
            await pong.wait()


def _topics(selections: Mapping[str, Iterable[str]]) -> TopicMap:
    topics: TopicMap = {}
    for market, symbols in selections.items():
        _check_market(market)
        if isinstance(symbols, str):
            raise ValueError("Pass stream symbols as a sequence of individual symbols")
        for symbol in symbols:
            _check_symbol(symbol)
            if market == "KR" and not _KR_SYMBOL.fullmatch(symbol):
                raise ValueError("Toss KR stream symbols must have six uppercase letters or digits")
            if market == "US" and symbol != symbol.upper():
                raise ValueError("Toss US stream symbols must use uppercase tickers")
            topics[f"orderbook:{market.lower()}:{symbol}"] = (market, symbol)
            if len(topics) > _MAX_TOPICS:
                raise ValueError("Toss allows 100 channel-symbol subscriptions per connection")
    if not topics:
        raise ValueError("At least one orderbook subscription is required")
    return topics


def _frame(raw: str | bytes) -> dict[str, Any]:
    if not isinstance(raw, str):
        return {}
    try:
        frame = json.loads(raw)
        if isinstance(frame, dict):
            return frame
    except ValueError:
        pass
    return {}


def _raise_control_error(frame: Mapping[str, Any]) -> None:
    if frame.get("type") == "error":
        info = frame.get("error")
        code = info.get("code") if isinstance(info, dict) else None
        if code == "auth-revoked":
            raise _Revoked("Toss WebSocket authorization was revoked")
        if code in ("server-shutdown", "rate-limit-exceeded", "internal-error"):
            raise _Disconnected("Toss WebSocket needs to reconnect")
        raise MarketDataError("Toss WebSocket reported a subscription or protocol error")


def _acknowledgement(
    frame: Mapping[str, Any], request_id: str, requested: TopicMap
) -> tuple[set[str], dict[str, str]]:
    if frame.get("type") != "subscriptions" or frame.get("id") != request_id:
        raise MarketDataError("Toss WebSocket subscription acknowledgement is missing or invalid")
    subscribed = frame.get("subscribed")
    rejected = frame.get("rejected")
    if not isinstance(subscribed, list) or not isinstance(rejected, list):
        raise MarketDataError("Toss WebSocket subscription acknowledgement is incomplete")
    accepted: set[str] = set()
    refusals: dict[str, str] = {}
    for topic in subscribed:
        if not isinstance(topic, str) or topic in accepted:
            raise MarketDataError("Toss WebSocket acknowledged an invalid subscription topic")
        accepted.add(topic)
    for row in rejected:
        if not isinstance(row, dict):
            raise MarketDataError("Toss WebSocket returned an invalid subscription rejection")
        topic, code, message = row.get("target"), row.get("code"), row.get("message")
        if not isinstance(topic, str) or not isinstance(code, str) or not isinstance(message, str):
            raise MarketDataError("Toss WebSocket returned an invalid subscription rejection")
        if topic in accepted or topic in refusals:
            raise MarketDataError("Toss WebSocket returned conflicting subscription results")
        refusals[topic] = code if code in {"stock-not-found", "symbol-market-mismatch"} else "unknown"
    if (accepted | refusals.keys()) != requested.keys():
        raise MarketDataError("Toss WebSocket did not account for every requested subscription")
    return accepted, refusals
