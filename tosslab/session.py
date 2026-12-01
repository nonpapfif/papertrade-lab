"""Finite, calendar-gated orchestration of independent local paper accounts."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import Protocol
from zoneinfo import ZoneInfo

from .audit import ErrorAudit
from .contracts import Quote
from .paper import AccountSummary, FeePolicy, Intent, PaperAccount

_MARKETS = {
    "KR": ("Asia/Seoul", "KRW"),
    "US": ("America/New_York", "USD"),
}
_ACTIVE = {"OPEN", "PARTIAL"}
_OWNER = "price-momentum/v1"
_SYMBOL = re.compile(r"[A-Za-z0-9][A-Za-z0-9.\-]{0,31}")
_DECIMAL = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_MAX_SHARES = 2**63 - 1
_PRICE_BATCH = 200
_LISTING_FIELDS = ("symbol", "securityType", "isCommonShare")


class MarketData(Protocol):
    async def listings(self, market: str) -> list[dict]: ...
    async def prices(self, market: str, symbols: Iterable[str]) -> list[dict]: ...
    async def quote(self, market: str, symbol: str, *, held: bool = False) -> Quote: ...
    async def calendar(self, market: str, day: date) -> dict: ...


@dataclass(frozen=True, slots=True)
class AccountBinding:
    market: str
    path: Path
    initial_cash: Decimal
    fees: FeePolicy = field(default_factory=FeePolicy)
    max_quote_age: timedelta = timedelta(seconds=5)


@dataclass(frozen=True, slots=True)
class SessionSettings:
    scan_interval: float = 15.0
    held_interval: float = 1.0
    request_timeout: float = 8.0
    max_runtime: float = 24 * 60 * 60
    max_evidence_age: timedelta = timedelta(seconds=60)
    max_research_age: timedelta = timedelta(minutes=10)

    def __post_init__(self) -> None:
        for value in (
            self.scan_interval, self.held_interval, self.request_timeout, self.max_runtime,
        ):
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Session intervals and timeouts must be finite and positive")
        if self.max_evidence_age <= timedelta():
            raise ValueError("Evidence age must be positive")
        if self.max_research_age <= timedelta():
            raise ValueError("Research age must be positive")


_DEFAULT_SETTINGS = SessionSettings()


@dataclass(frozen=True, slots=True)
class SessionWindow:
    opens_at: datetime
    closes_at: datetime

    def contains(self, timestamp: datetime) -> bool:
        return self.opens_at <= timestamp < self.closes_at


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str) or "T" not in value:
        raise ValueError("Expected an ISO 8601 timestamp")
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("Expected a timezone-aware timestamp")
    return parsed.astimezone(UTC)


def regular_session(market: str, day: date, payload: object) -> SessionWindow | None:
    """Read the captured Toss calendar schema, where session boundaries are ISO timestamps."""
    if market not in _MARKETS or not isinstance(payload, dict):
        raise ValueError("Unsupported market calendar")
    today = payload.get("today")
    if not isinstance(today, dict) or today.get("date") != day.isoformat():
        raise ValueError("Calendar does not match the requested trading date")
    if market == "KR":
        if "integrated" not in today:
            raise ValueError("Missing KR integrated calendar")
        today = today["integrated"]
        if today is None:
            return None
    if not isinstance(today, dict) or "regularMarket" not in today:
        raise ValueError("Missing regular session calendar")
    regular = today["regularMarket"]
    if regular is None:
        return None
    if not isinstance(regular, dict):
        raise ValueError("Invalid regular session calendar")  # noqa: TRY004 - Payload schema error.
    opens = _timestamp(regular.get("startTime"))
    closes = _timestamp(regular.get("endTime"))
    zone = ZoneInfo(_MARKETS[market][0])
    if opens >= closes or any(value.astimezone(zone).date() != day for value in (opens, closes)):
        raise ValueError("Invalid regular session boundaries")
    if market == "KR" and regular.get("singlePriceAuctionStartTime") is not None:
        auction = _timestamp(regular["singlePriceAuctionStartTime"])
        if not opens < auction <= closes:
            raise ValueError("Invalid KR closing auction boundary")
        closes = auction
    return SessionWindow(opens, closes)


@dataclass(frozen=True, slots=True)
class PriceSample:
    at: datetime
    price: Decimal


@dataclass(frozen=True, slots=True)
class Evidence:
    market: str
    symbol: str
    previous: PriceSample
    current: PriceSample

    @property
    def evidence_id(self) -> str:
        canonical = json.dumps((self.market, self.symbol, self.snapshot()), sort_keys=True)
        return hashlib.sha256(canonical.encode()).hexdigest()

    def snapshot(self) -> dict:
        return {
            "previous": {"at": self.previous.at.isoformat(), "price": str(self.previous.price)},
            "current": {"at": self.current.at.isoformat(), "price": str(self.current.price)},
        }


@dataclass(slots=True)
class MarketResult:
    market: str
    state: str = "pending"
    accounts: dict[str, AccountSummary] = field(default_factory=dict)
    exclusions: Counter[str] = field(default_factory=Counter)
    errors: int = 0
    research_accepted: int = 0
    research_discarded: int = 0
    latest_research: object | None = None
    research_reports: list[Path] = field(default_factory=list)
    blocked_accounts: dict[str, str] = field(default_factory=dict)


class _PaperBridge:
    """Create, use, and close a SQLite account on one dedicated thread."""

    def __init__(self, binding: AccountBinding) -> None:
        self.binding = binding
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tosslab-paper")
        self.account: PaperAccount | None = None
        self.lock = asyncio.Lock()

    async def call[T](self, operation: Callable[..., T], *args: object) -> T:
        return await asyncio.get_running_loop().run_in_executor(self.executor, operation, *args)

    def open(self) -> AccountSummary:
        self.account = PaperAccount(
            self.binding.path, self.binding.market, self.binding.initial_cash, self.binding.fees,
            max_quote_age=self.binding.max_quote_age,
        )
        return self.account.summary()

    def close(self) -> None:
        if self.account is not None:
            self.account.close()
            self.account = None


def _working(summary: AccountSummary) -> set[str]:
    return {order.symbol for order in summary.orders if order.status in _ACTIVE}


def _in_use(summary: AccountSummary) -> set[str]:
    return _working(summary) | {position.symbol for position in summary.positions}


def _fresh_quote(
    quote: Quote, market: str, symbol: str, now: datetime, max_age: timedelta,
    window: SessionWindow,
) -> bool:
    return (
        window.contains(now)
        and quote.market == market
        and quote.symbol == symbol
        and window.contains(quote.source_at)
        and quote.source_at <= quote.received_at <= now
        and now - quote.source_at <= max_age
        and bool(quote.bids and quote.asks and quote.bids[0][0] < quote.asks[0][0])
    )


def _enter(
    account: PaperAccount, summary: AccountSummary, evidence: Evidence, quote: Quote,
    window: SessionWindow, clock: Callable[[], datetime], valid_until: datetime,
) -> AccountSummary | None:
    now = clock()
    if (
        now > valid_until
        or quote.source_at < evidence.current.at
        or not _fresh_quote(quote, account.market, evidence.symbol, now, account.max_quote_age, window)
        or quote.asks[0][0] <= evidence.previous.price
    ):
        return None
    intent_id = f"buy/{evidence.evidence_id}"
    if evidence.symbol in _in_use(summary) or any(
        order.intent_id == intent_id for order in summary.orders
    ):
        return summary
    price = quote.asks[0][0]
    if account.market == "KR":
        price = price.to_integral_value(rounding=ROUND_CEILING)
    with localcontext() as context:
        context.prec = 50
        share_cost = price + account.fees.charge("BUY", price)
        if summary.available_cash >= share_cost * _MAX_SHARES:
            quantity = _MAX_SHARES
        else:
            quantity = int(summary.available_cash // share_cost)
    if quantity > 0:
        account.submit(
            Intent(intent_id, account.market, evidence.symbol, "BUY", quantity, price, now, _OWNER),
            clock=clock,
            deadline=min(window.closes_at, valid_until, quote.source_at + account.max_quote_age),
        )
        return account.summary()
    return summary


def _manage(
    account: PaperAccount, summary: AccountSummary, quote: Quote,
    previous: Quote | None, window: SessionWindow, clock: Callable[[], datetime],
) -> AccountSummary | None:
    now = clock()
    if not _fresh_quote(quote, account.market, quote.symbol, now, account.max_quote_age, window):
        return None
    falling = (
        previous is not None and previous.source_at < quote.source_at
        and now - previous.source_at <= account.max_quote_age
        and quote.bids[0][0] < previous.bids[0][0]
    )
    working = [
        order for order in summary.orders if order.symbol == quote.symbol and order.status in _ACTIVE
    ]
    if working and falling:
        for order in working:
            if order.intent.owner != _OWNER:
                continue
            if order.intent.side == "BUY" or quote.bids[0][0] < order.intent.limit_price:
                account.cancel(order.intent_id)
        summary = account.summary()
    if quote.symbol in _working(summary):
        fills = account.apply_quote(quote, clock=clock, deadline=window.closes_at)
        return account.summary() if fills else summary
    if falling:
        for position in summary.positions:
            if position.symbol != quote.symbol or position.owner != _OWNER:
                continue
            price = quote.bids[0][0]
            if account.market == "KR":
                price = price.to_integral_value(rounding=ROUND_FLOOR)
            if position.available_quantity and price > 0:
                intent_id = f"sell/{quote.symbol}/{quote.source_at.astimezone(UTC).isoformat()}"
                if all(order.intent_id != intent_id for order in summary.orders):
                    account.submit(
                        Intent(
                            intent_id, account.market, quote.symbol, "SELL",
                            position.available_quantity, price, now, position.owner,
                        ),
                        clock=clock,
                        deadline=min(window.closes_at, quote.source_at + account.max_quote_age),
                    )
                    return account.summary()
            break
    return summary


def _expire(account: PaperAccount, before: datetime) -> AccountSummary:
    summary = account.summary()
    for order in summary.orders:
        if order.status in _ACTIVE and order.intent.decided_at < before:
            account.cancel(order.intent_id)
    return account.summary()


class _MarketRun:
    def __init__(
        self,
        provider: MarketData,
        audit: ErrorAudit,
        bindings: list[AccountBinding],
        settings: SessionSettings,
        day: date | None,
        clock: Callable[[], datetime],
        research: Callable[[Evidence], Awaitable[object]] | None,
    ) -> None:
        self.provider = provider
        self.audit = audit
        self.settings = settings
        self.market = bindings[0].market
        self.day = day if day is not None else clock().astimezone(
            ZoneInfo(_MARKETS[self.market][0]),
        ).date()
        self.clock = clock
        self.research = research
        self.result = MarketResult(self.market)
        self.bridges = [_PaperBridge(binding) for binding in bindings]
        self.window: SessionWindow | None = None
        self.samples: dict[str, PriceSample] = {}
        self.signals: dict[str, Evidence] = {}
        self.requested: set[str] = set()
        self.research_queue: asyncio.Queue[Evidence] = asyncio.Queue(maxsize=1)
        self.quotes: dict[tuple[str, str], Quote] = {}

    def error(self, operation: str, error: BaseException | str) -> None:
        self.result.errors += 1
        self.audit.record(self.market, operation, error)

    async def data[T](
        self, operation: str, request: Awaitable[T], *, timeout: float | None = None,
    ) -> T | None:
        try:
            async with asyncio.timeout(self.settings.request_timeout if timeout is None else timeout):
                return await request
        except Exception as error:  # noqa: BLE001 - Provider failures are audited by operation.
            self.error(operation, error)
            return None

    async def paper[T](
        self, bridge: _PaperBridge, operation: Callable[..., T], *args: object,
    ) -> T | None:
        try:
            return await bridge.call(operation, *args)
        except Exception as error:  # noqa: BLE001 - Account failures are isolated and audited.
            self.error(operation.__name__, error)
            self.result.blocked_accounts[str(bridge.binding.path)] = type(error).__name__
            return None

    async def run(self) -> MarketResult:
        try:
            await self._run()
        except Exception as error:  # noqa: BLE001 - A failed market must leave other markets running.
            self.error("session", error)
            self.result.state = "failed"
        finally:
            await asyncio.gather(*(self._finish(bridge) for bridge in self.bridges))
        return self.result

    async def _run(self) -> None:
        restored = await asyncio.gather(*(
            self.paper(bridge, bridge.open) for bridge in self.bridges
        ))
        for bridge, summary in zip(self.bridges, restored, strict=True):
            if summary is not None:
                self.result.accounts[str(bridge.binding.path)] = summary
        if not self.result.accounts:
            self.result.state = "failed"
            return
        payload = await self.data("calendar", self.provider.calendar(self.market, self.day))
        if payload is None:
            self.result.state = "failed"
            return
        try:
            self.window = regular_session(self.market, self.day, payload)
        except ValueError as error:
            self.error("calendar_schema", error)
            self.result.state = "failed"
            return
        if self.window is None:
            zone = ZoneInfo(_MARKETS[self.market][0])
            midnight = datetime.combine(self.day, time.min, zone)
            if self.clock() >= midnight:
                await asyncio.gather(*(
                    self._expire_account(bridge, midnight) for bridge in self.bridges
                ))
            self.result.state = "closed"
            return

        now = self.clock()
        wait = max(0.0, (self.window.opens_at - now).total_seconds())
        remaining = (self.window.closes_at - now).total_seconds()
        if remaining <= 0:
            self.result.state = "closed"
            return
        runtime = min(remaining, self.settings.max_runtime)
        if wait >= runtime:
            self.result.state = "outside_runtime"
            return
        try:
            async with asyncio.timeout(runtime):
                if wait:
                    await asyncio.sleep(wait)
                now = self.clock()
                if not self.window.contains(now):
                    self.result.state = "closed" if now >= self.window.closes_at else "outside_runtime"
                    return
                await asyncio.gather(*(
                    self._expire_account(bridge, self.window.opens_at) for bridge in self.bridges
                ))
                if all(
                    str(bridge.binding.path) in self.result.blocked_accounts for bridge in self.bridges
                ):
                    self.result.state = "failed"
                    return
                self.result.state = "running"
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(self._health(self.window))
                    if self.research is not None:
                        tasks.create_task(self._scan(self.window))
                        tasks.create_task(self._research(self.window, self.research))
                self.result.state = "closed"
        except TimeoutError:
            self.result.state = "closed" if remaining <= runtime else "runtime_expired"

    async def _finish(self, bridge: _PaperBridge) -> None:
        try:
            if bridge.account is not None:
                if self.window is not None and (
                    self.result.state == "closed" or self.clock() >= self.window.closes_at
                ):
                    await self._expire_account(bridge, self.window.closes_at)
                summary = await self.paper(bridge, bridge.account.summary)
                if summary is not None:
                    self.result.accounts[str(bridge.binding.path)] = summary
            await self.paper(bridge, bridge.close)
        finally:
            bridge.executor.shutdown(wait=False)

    async def _expire_account(self, bridge: _PaperBridge, cutoff: datetime) -> None:
        path = str(bridge.binding.path)
        if bridge.account is None or path in self.result.blocked_accounts:
            return
        summary = await self.paper(bridge, _expire, bridge.account, cutoff)
        if summary is not None:
            self.result.accounts[path] = summary

    def _funded(self) -> list[AccountSummary]:
        return [
            summary for path, summary in self.result.accounts.items()
            if path not in self.result.blocked_accounts and summary.available_cash > 0
        ]

    async def _scan(self, window: SessionWindow) -> None:
        symbols: tuple[str, ...] | None = None
        while True:
            if not window.contains(self.clock()):
                return
            funded = self._funded()
            if symbols is None and funded:
                # The shared STOCK_ALL group serves up to seven exchange requests at 1/s.
                rows = await self.data(
                    "listings", self.provider.listings(self.market),
                    timeout=self.settings.request_timeout + 7,
                )
                if rows is not None:
                    symbols = self._eligible(rows)
            if symbols and funded and window.contains(self.clock()):
                unavailable = set.intersection(*(_in_use(summary) for summary in funded))
                searchable = tuple(symbol for symbol in symbols if symbol not in unavailable)
                observed: list[dict] = []
                for start in range(0, len(searchable), _PRICE_BATCH):
                    if not window.contains(self.clock()):
                        return
                    batch = searchable[start : start + _PRICE_BATCH]
                    coverage = await self.data("prices", self.provider.prices(self.market, batch))
                    if coverage is not None:
                        observed.extend(coverage)
                if searchable:
                    self._select(observed, searchable, window)
            await asyncio.sleep(self.settings.scan_interval)

    def _eligible(self, listings: list[dict]) -> tuple[str, ...]:
        symbols = set()
        for row in listings:
            if not isinstance(row, dict) or not all(
                row.get(key) is not None for key in _LISTING_FIELDS
            ):
                self.result.exclusions["missing_listing_evidence"] += 1
                continue
            symbol = row["symbol"]
            detail = row.get("koreanMarketDetail")
            restricted = self.market == "KR" and isinstance(detail, dict) and (
                detail.get("liquidationTrading") is True
                or (detail.get("krxTradingSuspended") is True and (
                    detail.get("nxtSupported") is False or detail.get("nxtTradingSuspended") is True
                ))
            )
            if (
                isinstance(symbol, str) and _SYMBOL.fullmatch(symbol)
                and row["securityType"] == "STOCK" and row["isCommonShare"] is True
                and not restricted
            ):
                symbols.add(symbol)
            else:
                self.result.exclusions["ineligible_listing"] += 1
        return tuple(sorted(symbols))

    def _select(self, rows: list[dict], symbols: tuple[str, ...], window: SessionWindow) -> None:
        now = self.clock()
        if not window.contains(now):
            return
        eligible = set(symbols)
        _, currency = _MARKETS[self.market]
        funded = self._funded()
        if not funded:
            return
        budget = [(summary, _in_use(summary)) for summary in funded]
        observed: dict[str, PriceSample] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = row.get("symbol")
            if (
                not isinstance(symbol, str) or symbol not in eligible
                or row.get("currency") != currency
            ):
                continue
            raw_price = row.get("lastPrice")
            if (
                not isinstance(raw_price, str) or len(raw_price) > 30
                or not _DECIMAL.fullmatch(raw_price)
            ):
                continue
            try:
                at = _timestamp(row.get("timestamp"))
                if "." in raw_price:
                    raw_price = raw_price.rstrip("0").rstrip(".")
                price = Decimal(raw_price)
            except (ValueError, InvalidOperation):
                continue
            if (
                not price.is_finite() or price <= 0 or not window.contains(at)
                or not timedelta() <= now - at <= self.settings.max_evidence_age
            ):
                continue
            current = observed.get(symbol)
            if current is None or at > current.at:
                observed[symbol] = PriceSample(at, price)
        missing = len(eligible - observed.keys())
        if missing:
            self.result.exclusions["missing_fresh_price"] += missing
        for symbol, current in observed.items():
            previous = self.samples.get(symbol)
            if previous is not None and current.at <= previous.at:
                continue
            self.samples[symbol] = current
            if previous is None:
                continue
            gap = current.at - previous.at > self.settings.max_evidence_age
            existing = self.signals.get(symbol)
            if existing is not None and (gap or current.price <= existing.previous.price):
                del self.signals[symbol]
                self.requested.discard(symbol)
                existing = None
            if not gap and existing is None and current.price > previous.price:
                self.signals[symbol] = Evidence(self.market, symbol, previous, current)
        if self.research_queue.full():
            return
        best: tuple[Decimal, str, Evidence] | None = None
        for symbol, evidence in self.signals.items():
            if symbol in self.requested or not self._fresh_evidence(evidence, window):
                continue
            current = self.samples[symbol]
            price = current.price
            if self.market == "KR":
                price = price.to_integral_value(rounding=ROUND_CEILING)
            if not any(
                symbol not in occupied and summary.available_cash >= (
                    price + summary.fee_policy.charge("BUY", price)
                )
                for summary, occupied in budget
            ):
                continue
            score = (current.price - evidence.previous.price) / evidence.previous.price
            if best is None or score > best[0] or (score == best[0] and symbol < best[1]):
                best = score, symbol, evidence
        if best is not None:
            self.research_queue.put_nowait(best[2])
            self.requested.add(best[1])

    def _fresh_evidence(
        self, evidence: Evidence, window: SessionWindow, *, reviewed: bool = False,
    ) -> bool:
        now = self.clock()
        sample = self.samples.get(evidence.symbol)
        age = self.settings.max_research_age if reviewed else self.settings.max_evidence_age
        return (
            window.contains(now)
            and sample is not None and self.signals.get(evidence.symbol) == evidence
            and sample.price > evidence.previous.price
            and timedelta() <= now - sample.at <= self.settings.max_evidence_age
            and timedelta() <= now - evidence.current.at <= age
        )

    async def _research(
        self, window: SessionWindow, research: Callable[[Evidence], Awaitable[object]],
    ) -> None:
        while True:
            evidence = await self.research_queue.get()
            if not self._fresh_evidence(evidence, window):
                self.result.research_discarded += 1
                continue
            try:
                result = await research(evidence)
            except Exception as error:  # noqa: BLE001 - Research and report failures are isolated.
                self.error("research", error)
                continue
            directory = getattr(result, "directory", None)
            if isinstance(directory, Path):
                self.result.research_reports.append(directory)
            if not self._fresh_evidence(evidence, window, reviewed=True):
                self.result.research_discarded += 1
                continue
            self.result.latest_research = result
            self.result.research_accepted += 1
            rating = getattr(result, "rating", None)
            if not isinstance(rating, str) or rating.strip().upper() not in {"BUY", "OVERWEIGHT"}:
                self.result.exclusions["research_rating_no_entry"] += 1
                continue
            quote = await self.data("candidate_quote", self.provider.quote(
                self.market, evidence.symbol, held=False,
            ))
            if quote is not None and self._fresh_evidence(evidence, window, reviewed=True):
                await self._enter_accounts(evidence, quote, window)

    async def _health(self, window: SessionWindow) -> None:
        inflight: dict[str, asyncio.Task[None]] = {}
        async with asyncio.TaskGroup() as tasks:
            while window.contains(self.clock()):
                active = set().union(*(
                    _in_use(summary) for path, summary in self.result.accounts.items()
                    if path not in self.result.blocked_accounts
                ))
                self.quotes = {
                    key: quote for key, quote in self.quotes.items() if key[1] in active
                }
                inflight = {symbol: task for symbol, task in inflight.items() if not task.done()}
                for symbol in sorted(active - inflight.keys()):
                    inflight[symbol] = tasks.create_task(self._poll_held(symbol, window))
                await asyncio.sleep(self.settings.held_interval)

    async def _poll_held(self, symbol: str, window: SessionWindow) -> None:
        if not window.contains(self.clock()):
            return
        quote = await self.data("held_quote", self.provider.quote(self.market, symbol, held=True))
        if quote is not None:
            await asyncio.gather(*(
                self._deliver(bridge, symbol, quote, window) for bridge in self.bridges
            ))

    async def _deliver(
        self, bridge: _PaperBridge, symbol: str, quote: Quote, window: SessionWindow,
    ) -> None:
        async with bridge.lock:
            account = bridge.account
            path = str(bridge.binding.path)
            summary = self.result.accounts.get(path)
            if (
                account is None or summary is None or path in self.result.blocked_accounts
                or symbol not in _in_use(summary)
            ):
                return
            if quote.symbol != symbol or quote.market != self.market:
                self.result.exclusions["invalid_held_quote"] += 1
                return
            previous = self.quotes.get((path, symbol))
            if previous is not None and quote.source_at <= previous.source_at:
                return
            new_summary = await self.paper(
                bridge, _manage, account, summary, quote, previous, window, self.clock,
            )
            if new_summary is not None:
                self.result.accounts[path] = new_summary
                self.quotes[path, symbol] = quote
            elif path not in self.result.blocked_accounts:
                self.result.exclusions["invalid_held_quote"] += 1

    async def _enter_accounts(
        self, evidence: Evidence, quote: Quote, window: SessionWindow,
    ) -> None:
        async def enter(bridge: _PaperBridge) -> None:
            async with bridge.lock:
                account = bridge.account
                path = str(bridge.binding.path)
                current = self.result.accounts.get(path)
                if (
                    account is None or current is None or path in self.result.blocked_accounts
                    or not self._fresh_evidence(evidence, window, reviewed=True)
                ):
                    return
                latest = self.samples[evidence.symbol]
                valid_until = min(
                    latest.at + self.settings.max_evidence_age,
                    evidence.current.at + self.settings.max_research_age,
                )
                summary = await self.paper(
                    bridge, _enter, account, current, evidence, quote,
                    window, self.clock, valid_until,
                )
                if summary is not None:
                    self.result.accounts[path] = summary
                elif path not in self.result.blocked_accounts:
                    self.result.exclusions["invalid_candidate_quote"] += 1

        await asyncio.gather(*(enter(bridge) for bridge in self.bridges))


async def run_session(
    provider: MarketData,
    bindings: Iterable[AccountBinding],
    audit: ErrorAudit,
    *,
    settings: SessionSettings = _DEFAULT_SETTINGS,
    day: date | None = None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    research: Callable[[Evidence], Awaitable[object]] | None = None,
) -> tuple[MarketResult, ...]:
    """Run one regular trading day per market using a caller-owned provider and audit."""
    grouped: dict[str, list[AccountBinding]] = {}
    paths: set[Path] = set()
    files: set[tuple[int, int]] = set()
    for binding in bindings:
        if binding.market not in _MARKETS:
            raise ValueError("Unsupported paper market")
        path = binding.path.resolve()
        if path in paths:
            raise ValueError("Each paper account requires a distinct ledger")
        try:
            info = path.stat()
        except FileNotFoundError:
            pass
        else:
            identity = (info.st_dev, info.st_ino)
            if identity in files:
                raise ValueError("Each paper account requires a distinct ledger")
            files.add(identity)
        paths.add(path)
        grouped.setdefault(binding.market, []).append(binding)
    if not grouped:
        raise ValueError("At least one paper account is required")
    outcomes = await asyncio.gather(*(
        _MarketRun(provider, audit, group, settings, day, clock, research).run()
        for group in grouped.values()
    ))
    return tuple(outcomes)
