"""Shared, read-only Toss Securities REST market data for KR and US."""

from __future__ import annotations

import asyncio
import json
import math
import os
import re
import time
from collections import Counter, OrderedDict
from collections.abc import Awaitable, Callable, Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime
from hashlib import sha256
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .contracts import Quote

BASE_URL = "https://openapi.tossinvest.com"
GROUP_RATES = {"STOCK_ALL": 1, "MARKET_INFO": 3, "MARKET_DATA": 15, "MARKET_DATA_CHART": 20}
_ENDPOINTS = {
    "/api/v1/stocks/all": ("STOCK_ALL", 3600.0),
    "/api/v1/market-calendar/KR": ("MARKET_INFO", 300.0),
    "/api/v1/market-calendar/US": ("MARKET_INFO", 300.0),
    "/api/v1/prices": ("MARKET_DATA", 0.5),
    "/api/v1/orderbook": ("MARKET_DATA", 0.15),
    "/api/v1/candles": ("MARKET_DATA_CHART", 1.0),
}
_EXCHANGES = {"KR": ("KOSPI", "KOSDAQ", "KR_ETC"), "US": ("NYSE", "NASDAQ", "AMEX", "US_ETC")}
_CURRENCY = {"KR": "KRW", "US": "USD"}
_SYMBOL = re.compile(r"[A-Za-z0-9.-]+")
_DECIMAL = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_BEARER = re.compile(r"[A-Za-z0-9._~+/-]+=*")

type Params = tuple[tuple[str, str], ...]
type RequestKey = tuple[str, str, Params]
type Row = dict[str, Any]


class MarketDataError(Exception):
    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: Mapping[str, str]
    payload: object = None


type Transport = Callable[[str, Params, str], Awaitable[HttpResponse]]


@dataclass(frozen=True)
class TokenFromEnvironment:
    """Read an existing OAuth bearer without starting a token rotation."""

    name: str = "TOSS_ACCESS_TOKEN"

    def __call__(self) -> str:
        return os.environ.get(self.name, "")


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(
        self, req: Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


def _bounded_body(response: Any, too_large: Exception) -> bytes:
    limit = 8 * 1024 * 1024
    body = response.read(limit + 1)
    if len(body) > limit:
        raise too_large
    return body


def _https_get(path: str, params: Params, token: str, timeout: float) -> HttpResponse:
    if path not in _ENDPOINTS:
        raise MarketDataError("Toss endpoint is outside the market data allowlist")
    url = f"{BASE_URL}{path}?{urlencode(params)}"
    request = Request(
        url, headers={"Authorization": f"Bearer {token}", "Accept": "application/json"}, method="GET"
    )
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    try:
        with opener.open(request, timeout=timeout) as response:
            headers = dict(response.headers.items())
            body = _bounded_body(response, MarketDataError("Toss market data response is too large"))
            return HttpResponse(response.status, headers, json.loads(body))
    except HTTPError as exc:
        with exc:
            return HttpResponse(exc.code, dict(exc.headers.items()))
    except OSError:
        raise MarketDataError("Toss market data transport failed") from None
    except (UnicodeError, ValueError):
        raise MarketDataError("Toss market data returned invalid JSON") from None


@dataclass
class _Request:
    key: RequestKey
    result: asyncio.Future[Any]
    held: bool
    retries: int = 0
    waiters: int = 0


@dataclass
class _Group:
    rate: float
    reserve: bool = False
    held_pending: dict[RequestKey, _Request] = field(default_factory=dict)
    standard_pending: dict[RequestKey, _Request] = field(default_factory=dict)
    active: int = 0
    calls: Counter[str] = field(default_factory=Counter)
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    dispatcher: asyncio.Task[None] | None = None
    last_start: float = -math.inf
    last_standard: float = -math.inf
    blocked_until: float = 0.0

    def delay(self, held: bool) -> float:
        next_start = max(self.blocked_until, self.last_start + 1 / self.rate)
        if self.reserve and not held:
            next_start = max(next_start, self.last_standard + 1 / (self.rate * 0.8))
        return max(0.0, next_start - time.monotonic())

    def at_capacity(self, held: bool) -> bool:
        limit = min(4, max(1, int(self.rate)))
        if self.reserve and not held and limit > 1:
            limit -= 1
        return self.active >= limit

    def start(self, held: bool) -> None:
        self.active += 1
        self.last_start = time.monotonic()
        if not held:
            self.last_standard = self.last_start

    def update(self, response: HttpResponse, retries: int) -> None:
        headers = {key.lower(): value for key, value in response.headers.items()}
        limit = _seconds(headers.get("x-ratelimit-limit"))
        if limit is not None and limit >= 1:
            self.rate = min(self.rate, limit)
        reset = _seconds(headers.get("x-ratelimit-reset"))
        remaining = _seconds(headers.get("x-ratelimit-remaining"))
        wait = reset if remaining == 0 else None
        if response.status == 429:
            retry_after = _retry_after(headers.get("retry-after"))
            if retry_after is None:
                retry_after = 2.0 ** retries
            wait = max(wait or 0, retry_after)
        if wait is not None:
            self.blocked_until = max(self.blocked_until, time.monotonic() + wait)
        self.changed.set()


class TossMarketData:
    """Use one instance per Toss client and event loop across all markets."""

    def __init__(
        self,
        *,
        token: Callable[[], str] | None = None,
        transport: Transport | None = None,
        timeout: float = 8.0,
        cache_size: int = 512,
    ) -> None:
        if (
            not math.isfinite(timeout)
            or timeout <= 0
            or type(cache_size) is not int
            or cache_size < 0
        ):
            raise ValueError("timeout must be positive and cache_size must be nonnegative")
        self._token = token if token is not None else TokenFromEnvironment()
        self._transport = transport if transport is not None else self._transport_https
        self._timeout = timeout
        self._cache_size = cache_size
        self._cache: OrderedDict[RequestKey, tuple[float, Any]] = OrderedDict()
        self._inflight: dict[RequestKey, _Request] = {}
        self._groups = {
            name: _Group(rate, reserve=name == "MARKET_DATA")
            for name, rate in GROUP_RATES.items()
        }
        self._downloads: set[asyncio.Task[None]] = set()
        self._stream_task: asyncio.Task[None] | None = None
        self._bearer_fingerprint: bytes | None = None
        self._bearer_rejected = False
        self._closed = False

    async def listings(self, market: str) -> list[Row]:
        """Get every active, provider-listed exchange for a country."""
        _check_market(market)
        rows: list[Row] = []
        for exchange in _EXCHANGES[market]:
            result = await self._get(market, "/api/v1/stocks/all", {"market": exchange})
            rows.extend(result)
        return rows

    async def prices(self, market: str, symbols: Iterable[str]) -> list[Row]:
        """Batch the complete symbol set in groups of at most 200."""
        _check_market(market)
        if isinstance(symbols, str):
            raise ValueError("Pass symbols as a sequence of individual symbols")
        ordered = sorted({_check_symbol(symbol) for symbol in symbols})
        rows: list[Row] = []
        for start in range(0, len(ordered), 200):
            params = {"symbols": ",".join(ordered[start : start + 200])}
            rows.extend(await self._get(market, "/api/v1/prices", params))
        return rows

    async def quote(self, market: str, symbol: str, *, held: bool = False) -> Quote:
        """Return the provider timestamp and available whole-share depth."""
        _check_market(market)
        return await self._get(
            market, "/api/v1/orderbook", {"symbol": _check_symbol(symbol)}, held=held
        )

    async def candles(
        self,
        market: str,
        symbol: str,
        *,
        interval: str = "1m",
        count: int = 100,
        before: str | None = None,
        adjusted: bool = True,
    ) -> Row:
        """Return a provider page, including its inclusive nextBefore cursor."""
        _check_market(market)
        if interval not in {"1m", "1d"} or type(count) is not int or not 1 <= count <= 200:
            raise ValueError("Expected a 1m or 1d interval and 1 to 200 candles")
        if not isinstance(adjusted, bool):
            raise ValueError("adjusted must be a boolean")
        params = {
            "symbol": _check_symbol(symbol),
            "interval": interval,
            "count": str(count),
            "adjusted": str(adjusted).lower(),
        }
        if before is not None:
            try:
                _parse_timestamp(before)
            except MarketDataError as exc:
                raise ValueError("before must be a timestamp with a timezone") from exc
            params["before"] = before
        return await self._get(market, "/api/v1/candles", params)

    async def calendar(self, market: str, day: date | str) -> Row:
        """Get a calendar for the exchange-local date supplied by the caller."""
        _check_market(market)
        if type(day) is date:
            day = day.isoformat()
        if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
            raise ValueError("Calendar date must use YYYY-MM-DD")
        return await self._get(market, f"/api/v1/market-calendar/{market}", {"date": day})

    def usage(self) -> dict[str, dict[str, int]]:
        """Count transport attempts by provider group and endpoint, including retries."""
        return {name: dict(group.calls) for name, group in self._groups.items()}

    async def aclose(self) -> None:
        self._closed = True
        tasks = [group.dispatcher for group in self._groups.values() if group.dispatcher]
        tasks.extend(self._downloads)
        if self._stream_task is not None:
            tasks.append(self._stream_task)
        for task in tasks:
            task.cancel()
        for req in self._inflight.values():
            req.result.cancel()
        self._inflight.clear()
        self._cache.clear()
        for group in self._groups.values():
            group.held_pending.clear()
            group.standard_pending.clear()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _bearer(self) -> str:
        if self._closed:
            raise MarketDataError("Toss market data client is closed")
        token = self._token()
        if not isinstance(token, str) or not _BEARER.fullmatch(token):
            raise MarketDataError("A valid existing Toss OAuth bearer is required")
        fingerprint = sha256(token.encode("ascii")).digest()
        if fingerprint != self._bearer_fingerprint:
            self._bearer_fingerprint = fingerprint
            self._bearer_rejected = False
        if self._bearer_rejected:
            raise MarketDataError("Toss rejected the existing OAuth bearer (HTTP 401)", status=401)
        return token

    async def _transport_https(self, path: str, params: Params, token: str) -> HttpResponse:
        return await asyncio.to_thread(_https_get, path, params, token, self._timeout)

    async def _get(self, market: str, path: str, params: dict[str, str], *, held: bool = False) -> Any:
        if self._closed:
            raise MarketDataError("Toss market data client is closed")
        if path not in _ENDPOINTS:
            raise MarketDataError("Toss endpoint is outside the market data allowlist")
        if self._bearer_rejected:
            self._bearer()
        key = (market, path, tuple(sorted(params.items())))
        cached = self._cache.get(key)
        if cached is not None:
            expiry, value = cached
            if expiry > time.monotonic():
                self._cache.move_to_end(key)
                return deepcopy(value)
            del self._cache[key]
        req = self._inflight.get(key)
        group = self._groups[_ENDPOINTS[path][0]]
        if req is None:
            req = _Request(key, asyncio.get_running_loop().create_future(), held)
            req.result.add_done_callback(_observe_completion)
            self._inflight[key] = req
            self._queue(group, req)
        elif held and not req.held:
            req.held = True
            if group.standard_pending.pop(key, None) is not None:
                self._queue(group, req)
        req.waiters += 1
        try:
            return deepcopy(await asyncio.shield(req.result))
        finally:
            req.waiters -= 1
            if req.waiters == 0 and not req.result.done():
                queue = group.held_pending if req.held else group.standard_pending
                if queue.pop(key, None) is not None:
                    req.result.cancel()
                    self._inflight.pop(key, None)
                    group.changed.set()

    def _queue(self, group: _Group, req: _Request) -> None:
        queue = group.held_pending if req.held else group.standard_pending
        queue[req.key] = req
        group.changed.set()
        if group.dispatcher is None:
            group.dispatcher = asyncio.create_task(self._dispatch(group))

    async def _dispatch(self, group: _Group) -> None:
        try:
            while group.held_pending or group.standard_pending:
                queue = group.held_pending or group.standard_pending
                req = next(iter(queue.values()))
                delay = group.delay(req.held)
                if group.at_capacity(req.held):
                    group.changed.clear()
                    await group.changed.wait()
                    continue
                if delay > 0:
                    group.changed.clear()
                    try:
                        await asyncio.wait_for(group.changed.wait(), timeout=delay)
                    except TimeoutError:
                        pass
                    continue
                del queue[req.key]
                group.start(req.held)
                task = asyncio.create_task(self._fetch(group, req))
                self._downloads.add(task)
                task.add_done_callback(self._downloads.discard)
        finally:
            group.dispatcher = None

    async def _fetch(self, group: _Group, req: _Request) -> None:
        market, path, params = req.key
        try:
            if req.waiters == 0:
                req.result.cancel()
                return
            token = self._bearer()
            fingerprint = self._bearer_fingerprint
            try:
                async with asyncio.timeout(self._timeout):
                    group.calls[path] += 1
                    response = await self._transport(path, params, token)
            except TimeoutError:
                raise MarketDataError("Toss market data request timed out") from None
            if req.result.done():
                return
            if response.status == 401 and fingerprint == self._bearer_fingerprint:
                self._bearer_rejected = True
            received_at = datetime.now(UTC)
            group.update(response, req.retries)
            if response.status == 429 and req.retries < 1 and req.waiters > 0:
                req.retries += 1
                self._queue(group, req)
                return
            if response.status != 200:
                raise MarketDataError(
                    f"Toss market data returned HTTP {response.status}", status=response.status
                )
            value = _parse_result(market, path, dict(params), response.payload, received_at)
            ttl = _ttl(path, dict(params))
            if self._cache_size > 0:
                self._cache[req.key] = (time.monotonic() + ttl, value)
                if len(self._cache) > self._cache_size:
                    self._cache.popitem(last=False)
            req.result.set_result(value)
        except asyncio.CancelledError:
            req.result.cancel()
            raise
        except Exception as exc:
            if not req.result.done():
                req.result.set_exception(exc)
        finally:
            group.active -= 1
            group.changed.set()
            if req.result.done():
                self._inflight.pop(req.key, None)


def _observe_completion(future: asyncio.Future[Any]) -> None:
    if not future.cancelled():
        future.exception()


def _seconds(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


def _retry_after(value: str | None) -> float | None:
    delay = _seconds(value)
    if delay is not None or value is None:
        return delay
    try:
        when = parsedate_to_datetime(value)
        if when.utcoffset() is None:
            return None
        return max(0.0, (when - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def _ttl(path: str, params: Mapping[str, str]) -> float:
    if path == "/api/v1/candles":
        if "before" in params:
            return 60.0
        if params["interval"] == "1d":
            return 15.0
    return _ENDPOINTS[path][1]


def _check_market(market: str) -> None:
    if market not in _CURRENCY:
        raise ValueError("market must be KR or US")


def _check_symbol(symbol: str) -> str:
    if not isinstance(symbol, str) or not _SYMBOL.fullmatch(symbol):
        raise ValueError("Invalid Toss security symbol")
    return symbol


def _parse_timestamp(value: object) -> datetime:
    if isinstance(value, str):
        try:
            result = datetime.fromisoformat(value)
            if result.utcoffset() is not None:
                return result
        except ValueError:
            pass
    raise MarketDataError("Toss market data timestamp is unavailable or invalid")


def _parse_number(value: Any) -> Decimal:
    if not isinstance(value, str) or len(value) > 30 or not _DECIMAL.fullmatch(value):
        raise MarketDataError("Toss orderbook level has an invalid price or volume")
    return Decimal(value)


def _levels(rows: object, *, bid: bool) -> tuple[tuple[Decimal, int], ...]:
    if not isinstance(rows, list):
        raise MarketDataError("Toss orderbook is missing a depth array")
    levels: dict[Decimal, int] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise MarketDataError("Toss orderbook has an invalid depth level")
        price = _parse_number(row.get("price"))
        qty = int(_parse_number(row.get("volume")))
        if qty == 0:
            continue
        if price == 0 or price in levels:
            raise MarketDataError("Toss orderbook has an invalid or duplicated depth price")
        levels[price] = qty
    return tuple(sorted(levels.items(), reverse=bid))


def _parse_result(
    market: str, path: str, params: Mapping[str, str], payload: object, received: datetime
) -> Any:
    if not isinstance(payload, dict) or "result" not in payload:
        raise MarketDataError("Toss market data response is missing the result")
    result = payload["result"]
    if path in {"/api/v1/prices", "/api/v1/stocks/all"}:
        if not isinstance(result, list) or any(not isinstance(row, dict) for row in result):
            raise MarketDataError("Toss market data response has an invalid list")
        if path == "/api/v1/prices":
            symbols = set(params["symbols"].split(","))
            for row in result:
                symbol = row.get("symbol")
                if (
                    row.get("currency") != _CURRENCY[market]
                    or not isinstance(symbol, str)
                    or symbol not in symbols
                ):
                    raise MarketDataError(
                        "Toss price result does not match the requested market and symbols"
                    )
        return result
    if not isinstance(result, dict):
        raise MarketDataError("Toss market data response has an invalid result")
    if path == "/api/v1/orderbook":
        return _parse_orderbook(market, params["symbol"], result, received)
    if path == "/api/v1/candles":
        candles = result.get("candles")
        if not isinstance(candles, list):
            raise MarketDataError("Toss candle page is missing its candles")
        if any(
            not isinstance(row, dict) or row.get("currency") != _CURRENCY[market]
            for row in candles
        ):
            raise MarketDataError("Toss candle currency does not match market")
    return result


def _parse_orderbook(market: str, symbol: str, result: object, received: datetime) -> Quote:
    if not isinstance(result, dict) or result.get("currency") != _CURRENCY[market]:
        raise MarketDataError("Toss orderbook currency does not match market")
    source_at = _parse_timestamp(result.get("timestamp"))
    return Quote(
        market=market,
        symbol=symbol,
        source_at=source_at,
        received_at=received,
        bids=_levels(result.get("bids"), bid=True),
        asks=_levels(result.get("asks"), bid=False),
    )
