"""Per-symbol asynchronous paper decisions with cash reserved before future quotes."""

from __future__ import annotations

import asyncio
import copy
import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from tools.layered_paper import (
    REBOUND_NET_TARGET,
    REBOUND_SPREAD_GUARDED,
    Feature,
    LayeredPaper,
    assign,
    holding_exit_reason,
)
from tools.live_execution import classify_book, same_book_content
from tools.paper_market import KR, US
from tools.toss_order_contract import whole_share_limit

NET_TARGET_BLOCKED = "nonpositive_rebound_net_target"
ENTRY_SPREAD_BLOCKED = "entry_spread_too_wide"
EXIT_SPREAD_DEFERRED = "exit_spread_too_wide"
DEFAULT_MAX_ENTRY_SPREAD_BPS = 50.0
DEFAULT_MAX_EXIT_SPREAD_BPS = 200.0


def _whole_share_best_prices(book: dict[str, Any]) -> tuple[float, float] | None:
    asks = [float(row["price"]) for row in book.get("asks", ()) if float(row["volume"]) >= 1]
    bids = [float(row["price"]) for row in book.get("bids", ()) if float(row["volume"]) >= 1]
    if not asks or not bids:
        return None
    return min(asks), max(bids)


def book_spread_bps(book: dict[str, Any]) -> float | None:
    """Return top-of-book bid-ask spread in basis points over midpoint."""
    best = _whole_share_best_prices(book)
    if best is None:
        return None
    best_ask, best_bid = best
    midpoint = (best_ask + best_bid) / 2
    if midpoint <= 0 or best_bid > best_ask:
        return None
    return (best_ask - best_bid) / midpoint * 10_000.0


def seconds(at: str) -> float:
    stamp = datetime.fromisoformat(at)
    if stamp.tzinfo is None:
        raise ValueError("Timestamp requires timezone")
    return stamp.timestamp()


class ProcessingClock:
    """Keep account time ordered while preserving the observed wall time for audit."""

    def __init__(self) -> None:
        self.last_at: str | None = None

    def stamp(
        self, entry: dict[str, Any], wall_at: str, record: Callable[..., None]
    ) -> str:
        at = entry.get("at") or wall_at
        if self.last_at is not None and seconds(at) < seconds(self.last_at):
            entry["wall_at"] = at
            record(
                "processing_clock_regressed",
                sequence=entry["sequence"],
                event_kind=entry["kind"],
                wall_at=at,
                processing_at=self.last_at,
            )
            at = self.last_at
        entry["at"] = self.last_at = at
        return at


@dataclass(frozen=True)
class Intent:
    id: str
    symbol: int
    side: str
    quantity: int
    limit: float
    reserved: float
    decision_at: str
    strategy: str
    feature: Feature
    initial: dict[str, Any]
    policy_version: int = 0
    order_request: dict[str, str] | None = None
    exit_reason: str | None = None


class AsyncLayeredPaper(LayeredPaper):
    """One queue per symbol; only immediate account mutations hold the shared lock.

    Each intent gets one eligible confirmation attempt, then releases unused cash.
    Missing confirmations expire after 30 seconds. Remaining holdings stay managed.
    Equal allocation uses a caller-supplied, decision-time candidate count.
    """

    entry_policies = (*LayeredPaper.entry_policies, REBOUND_NET_TARGET, REBOUND_SPREAD_GUARDED)

    def __init__(
        self,
        capital: float,
        *,
        delay: float = 1,
        max_entry_spread_bps: float | None = None,
        max_exit_spread_bps: float | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(capital, **kwargs)
        if not math.isfinite(delay) or delay <= 0:
            raise ValueError("Positive confirmation delay required")
        for name, value in (
            ("max_entry_spread_bps", max_entry_spread_bps),
            ("max_exit_spread_bps", max_exit_spread_bps),
        ):
            if value is not None and (not math.isfinite(value) or value <= 0):
                raise ValueError(f"{name} must be positive and finite")
        self.max_entry_spread_bps = max_entry_spread_bps
        self.max_exit_spread_bps = max_exit_spread_bps
        self.entry_policy_version = 0
        self.owner_policy_versions: dict[int, int] = {}
        self.delay = delay
        self.context.schedule["confirmation_delay_seconds"] = delay
        self.pending: dict[int, Intent] = {}
        self.intents: list[Intent] = []
        self.outcomes: list[dict[str, Any]] = []
        self._lock = asyncio.Lock()
        self._turn = asyncio.Condition(self._lock)
        self._submitted = 0
        self._completed = 0
        self._last_enqueued = -math.inf
        self._queues: dict[int, asyncio.Queue] = {}
        self._workers: dict[int, asyncio.Task] = {}
        self._source_times: dict[int, float] = {}
        self._receipts: dict[int, float] = {}
        self.unchanged_book_marks: dict[int, tuple[float, str, str]] = {}
        self._processed: set[str] = set()
        self._books: dict[int, dict[str, Any]] = {}
        self._fx: tuple[float, str, str | None, str | None, bool] = (
            0.0,
            "",
            None,
            None,
            False,
        )

    @property
    def reserved_cash(self) -> float:
        return sum(i.reserved for i in self.pending.values())

    def fork(self) -> AsyncLayeredPaper:
        """Copy account state at a completed observation with independent workers."""
        return copy.deepcopy(self)

    def __getstate__(self) -> dict[str, Any]:
        if self._submitted != self._completed or self._lock.locked():
            raise RuntimeError("Account serialization requires a completed observation")
        return {
            key: value for key, value in vars(self).items()
            if key not in ("_lock", "_turn", "_queues", "_workers")
        }

    def __setstate__(self, state: dict[str, Any]) -> None:
        vars(self).update(state)
        self._lock = asyncio.Lock()
        self._turn = asyncio.Condition(self._lock)
        self._queues = {}
        self._workers = {}
        self.context.market = KR if self.context.market.code == "KR" else US

    @property
    def available_cash(self) -> float:
        return max(0.0, self.book.cash - self.reserved_cash)

    def enqueue(self, event: dict[str, Any]) -> asyncio.Future:
        """Copy inputs on submission so producers cannot change queued observations."""
        symbol = event["symbol"]
        feature = event.get("feature")
        if feature is not None:
            if not isinstance(feature, Feature):
                raise TypeError("Expected a Feature or None")
            if feature.symbol != symbol:
                raise ValueError("Feature does not belong to event symbol")
            values = (
                feature.price,
                feature.r5,
                feature.r15,
                feature.prior_high,
                feature.mean,
                feature.efficiency,
            )
            if not all(math.isfinite(value) for value in values):
                raise ValueError("Feature values must be finite")
        if event["id"] in self._processed:
            done = asyncio.get_running_loop().create_future()
            done.set_result(None)
            return done
        receipt = seconds(event["received_at"])
        if receipt < self._last_enqueued:
            raise ValueError("Dispatch events in receipt order")
        self._last_enqueued = receipt
        sequence = self._submitted
        self._submitted += 1
        if symbol not in self._queues:
            self._queues[symbol] = asyncio.Queue()
            self._workers[symbol] = asyncio.create_task(self._worker(symbol))
        done = asyncio.get_running_loop().create_future()
        self._queues[symbol].put_nowait((sequence, copy.deepcopy(event), done))
        return done

    async def submit(self, event: dict[str, Any]) -> None:
        await self.enqueue(event)

    async def _worker(self, symbol: int) -> None:
        queue = self._queues[symbol]
        while True:
            sequence, event, done = await queue.get()
            try:
                async with self._turn:
                    while sequence != self._completed:
                        await self._turn.wait()
                    try:
                        self._process(event)
                    finally:
                        self._completed += 1
                        self._turn.notify_all()
            except Exception as error:  # noqa: BLE001 - Forward every worker failure to its caller.
                if not done.done():
                    # Keep the failure traceback without exposing the suspended worker frame.
                    traceback = error.__traceback__
                    done.set_exception(
                        error.with_traceback(traceback.tb_next if traceback else None)
                    )
            else:
                if not done.done():
                    done.set_result(None)
            finally:
                queue.task_done()

    async def close(self) -> None:
        await asyncio.gather(*(q.join() for q in self._queues.values()))
        for worker in self._workers.values():
            worker.cancel()
        await asyncio.gather(*self._workers.values(), return_exceptions=True)
        self._workers.clear()
        self._queues.clear()

    async def advance(self, at: str) -> None:
        """Expire pending intents even when their symbols receive no further quotes."""
        if self._submitted != self._completed:
            await asyncio.gather(*(q.join() for q in self._queues.values()))
        async with self._lock:
            if seconds(at) < self._last_enqueued:
                raise ValueError("Cannot rewind account clock")
            self._last_enqueued = seconds(at)
            self._expire(at)
            if self.last_at is not None:
                self.last_at = at

    def _expire(self, at: str) -> None:
        for symbol, intent in list(self.pending.items()):
            if seconds(at) - seconds(intent.decision_at) > 30:
                self.outcomes.append({"intent_id": intent.id, "at": at, "status": "expired"})
                self._release_intent(symbol)

    async def cancel_pending(self, at: str) -> None:
        """Release a stopped slot's reservations while preserving its last observed marks."""
        await asyncio.gather(*(q.join() for q in self._queues.values()))
        async with self._lock:
            tick = seconds(at)
            if tick < self._last_enqueued:
                raise ValueError("Cannot rewind account clock")
            self._last_enqueued = tick
            for intent in self.pending.values():
                self.outcomes.append({"intent_id": intent.id, "at": at, "status": "slot_stopped"})
            for symbol in list(self.pending):
                self._release_intent(symbol)
            if self.last_at is not None:
                self.last_at = at

    def _process(self, event: dict[str, Any]) -> None:
        event_id, symbol, at = event["id"], event["symbol"], event["received_at"]
        if event_id in self._processed:
            return
        tick = seconds(at)
        # Producers stamp receipt time on one clock before dispatching events.
        if tick < self._receipts.get(symbol, -math.inf):
            raise ValueError("Cannot rewind a symbol")
        if self.last_at is not None and tick < seconds(self.last_at):
            raise ValueError("Events must be dispatched in receipt order")
        self._expire(at)
        quote = event["book"]
        source = seconds(quote["timestamp"])
        # Direct submissions use received_at as their receipt. Queued producers
        # supply the observation receipt separately from processing time.
        receipt = event.get("source_received_at", at)
        received = seconds(receipt)
        self._processed.add(event_id)
        self._receipts[symbol] = tick
        self.last_at = at
        if (
            not source <= received <= tick
            or not 0 <= tick - source <= 60
        ):
            return
        previous_source = self._source_times.get(symbol, -math.inf)
        if source < previous_source:
            return
        previous = self._books.get(symbol)
        kind, asks, bids = classify_book(self.context.market, quote)
        intent = self.pending.get(symbol)
        held = symbol in self.book.positions
        one_sided = kind in ("quote_asks_only", "quote_bids_only")
        if kind != "two_sided" and not (one_sided and self.context.market == KR):
            if one_sided and (held or intent or symbol in self.book.liquidity):
                self.book.observe(symbol, quote, at)
            self._source_times[symbol] = source
            self._books.pop(symbol, None)
            self.book._failure(kind)
            return
        duplicate_quote = source == previous_source and same_book_content(
            self.context.market, previous, quote
        )
        if not duplicate_quote:
            self._source_times[symbol] = source
            self._books[symbol] = copy.deepcopy(quote)
        if one_sided and (kind == "quote_asks_only" or not held):
            if held or intent or symbol in self.book.liquidity:
                self.book.observe(symbol, quote, at)
            if intent is None:
                self._forget_available_depth(symbol)
            self.last_at = at
            return
        self._fx = (
            event.get("fx", 0.0),
            event.get("fx_at", at),
            event.get("fx_valid_from"),
            event.get("fx_valid_until"),
            event.get("fx_provider_validity_required", False),
        )
        if not duplicate_quote:
            self.prices[symbol] = (min(asks) + max(bids)) / 2 if asks else max(bids)
            self.times[symbol] = quote["timestamp"]
            self._mark_bases[symbol] = "midpoint" if asks else "best_bid"
        intent = self.pending.get(symbol)
        if intent or symbol in self.book.positions or symbol in self.book.liquidity:
            self.book.observe(symbol, quote, at)
        if (
            not duplicate_quote
            and intent
            and (not one_sided or intent.side == "SELL")
            and datetime.fromisoformat(receipt) - datetime.fromisoformat(intent.decision_at)
            >= timedelta(seconds=self.delay)
            and source > seconds(intent.decision_at)
        ):
            self._confirm(intent, quote, event)
            self.last_at = at
            self.book.mark(self.prices)
            return
        f = event.get("feature")
        fresh = (
            f is not None
            and seconds(f.available_at) <= tick
            and (0 <= tick - seconds(f.bar_end) <= 90)
        )
        if fresh and f is not None and symbol not in self.pending:
            if symbol in self.book.positions:
                owner, original = self.owners[symbol]
                exit_reason = holding_exit_reason(owner, f, original)
                if exit_reason is not None:
                    self._intent(event, f, owner, "SELL", exit_reason=exit_reason)
            elif event.get("entries", True) and event.get("eligible", False):
                active = self.selection != "active" or abs(f.r5) >= 0.001 or abs(f.r15) >= 0.003
                strategy = assign(f, self.policy) if active else None
                if strategy:
                    self._intent(event, f, strategy, "BUY")
        if symbol in self.pending:
            self.book.observe(symbol, quote, at)
        else:
            self._forget_available_depth(symbol)
        self.last_at = at
        self.book.mark(self.prices)
        if self.reserved_cash > self.book.cash + 1e-9:
            raise RuntimeError("Reservations exceed account cash")

    def _spread_block(
        self, side: str, strategy: str, book: dict[str, Any],
    ) -> dict[str, Any]:
        spread = book_spread_bps(book)
        if side == "BUY":
            key, reason = "max_entry_spread_bps", ENTRY_SPREAD_BLOCKED
            limit, default = self.max_entry_spread_bps, DEFAULT_MAX_ENTRY_SPREAD_BPS
        else:
            key, reason = "max_exit_spread_bps", EXIT_SPREAD_DEFERRED
            limit, default = self.max_exit_spread_bps, DEFAULT_MAX_EXIT_SPREAD_BPS
        if limit is None and strategy == REBOUND_SPREAD_GUARDED:
            limit = default
        if (side == "SELL" and spread is None and self.context.market == KR
                and classify_book(KR, book)[0] == "quote_bids_only"):
            return {}
        if limit is not None and (spread is None or spread > limit):
            return {"blocked_reason": reason, "spread_bps": spread, key: limit}
        return {}

    def _effective_target(self, strategy: str, target: float, book: dict[str, Any]) -> float:
        if strategy != REBOUND_SPREAD_GUARDED:
            return target
        best = _whole_share_best_prices(book)
        if best is None:
            return target
        ask, bid = best
        half_spread = max(0.0, (ask - bid) / 2)
        return target - half_spread

    def _intent(
        self,
        event: dict,
        f: Feature,
        strategy: str,
        side: str,
        *,
        exit_reason: str | None = None,
    ) -> None:
        symbol = event["symbol"]
        prices = [
            float(row["price"])
            for row in event["book"]["asks" if side == "BUY" else "bids"]
            if float(row["volume"]) >= 1
        ]
        if not prices:
            return
        limit = min(prices) if side == "BUY" else max(prices)
        limit = self.context.market.limit_price(limit, side)
        if limit <= 0:
            return
        if side == "BUY":
            count = event.get("candidate_count", 1) if self.allocation == "equal" else 1
            if not isinstance(count, int) or count < 1:
                raise ValueError("Positive decision-time candidate count required")
            budget = self.available_cash / count
            quantity = self.book.affordable_shares(budget, limit)
            reserve = self.book.entry_cost(quantity, limit)
        else:
            quantity, reserve = int(self.book.positions[symbol].quantity), 0.0
        decision_row: dict[str, Any] = {
            "at": event["received_at"],
            "symbol": symbol,
            "strategy": strategy,
            "action": side.lower(),
            "quantity": quantity,
        }
        if exit_reason is not None:
            decision_row["exit_reason"] = exit_reason
        if side == "SELL" and strategy == REBOUND_SPREAD_GUARDED and book_spread_bps(event["book"]) is None:
            decision_row["exit_spread_unavailable"] = True
        self.decisions.append(decision_row)
        if not quantity:
            return
        blocked = self._spread_block(side, strategy, event["book"])
        if blocked:
            decision_row.update(blocked)
            if side == "BUY":
                decision_row["entry_price"] = limit
            return
        if side == "BUY" and strategy in (REBOUND_NET_TARGET, REBOUND_SPREAD_GUARDED):
            target = self._effective_target(strategy, f.mean, event["book"])
            blocked = self._net_target_block(quantity, target, reserve)
            if blocked:
                decision_row.update(blocked, entry_price=limit)
                return
        order_request = None
        if "provider_symbol" in event:
            try:
                order_request = whole_share_limit(
                    self.context.market,
                    event["provider_symbol"],
                    side,
                    quantity,
                    Decimal(str(limit)),
                    client_order_id=event["id"].replace(":", "-"),
                    held_quantity=quantity if side == "SELL" else 0,
                )
            except ValueError as error:
                decision_row["blocked_reason"] = str(error)
                return
        intent = Intent(
            event["id"],
            symbol,
            side,
            quantity,
            limit,
            reserve,
            event["received_at"],
            strategy,
            f,
            copy.deepcopy(event["book"]),
            self.entry_policy_version if side == "BUY" else self.owner_policy_versions[symbol],
            order_request,
            exit_reason,
        )
        self.pending[symbol] = intent
        self.intents.append(intent)

    def _net_target_block(
        self, quantity: int, target: float, entry_cost: float
    ) -> dict[str, Any]:
        notional = quantity * target
        proceeds = notional - self.book.fees(notional, quantity, "SELL")[self.book.total_fee_key]
        if proceeds > entry_cost:
            return {}
        return {
            "blocked_reason": NET_TARGET_BLOCKED,
            "target_price": target,
            "target_net_proceeds": proceeds,
            "entry_cost": entry_cost,
        }

    def _finish_confirmation(self, intent: Intent, **blocked: Any) -> None:
        if blocked:
            self.book._attempt(intent.symbol, intent.side, intent.quantity, 0)
        self.outcomes.append({"intent_id": intent.id, **self.book.order_attempts[-1], **blocked})
        self._release_intent(intent.symbol)

    def _release_intent(self, symbol: int) -> None:
        del self.pending[symbol]
        self._forget_available_depth(symbol)

    def _forget_available_depth(self, symbol: int) -> None:
        state = self.book.liquidity.get(symbol)
        if state and symbol not in self.book.positions and not any(
            side[1] for side in state.values()
        ):
            del self.book.liquidity[symbol]

    def _confirm(self, intent: Intent, quote: dict, event: dict) -> None:
        symbol, at = intent.symbol, event["received_at"]
        frame = {
            "at": at,
            "decision_at": intent.decision_at,
            "signal_at": intent.decision_at,
            "decision_orderbooks": {symbol: intent.initial},
            "order_limits": {symbol: intent.limit},
            "orderbooks": {symbol: quote},
            "confirmation_received_at": {symbol: event.get("source_received_at", at)},
            "fx": event.get("fx", 0),
            "fx_at": event.get("fx_at", at),
            "fx_valid_from": event.get("fx_valid_from"),
            "fx_valid_until": event.get("fx_valid_until"),
            "fx_provider_validity_required": event.get("fx_provider_validity_required", False),
        }
        self.context.frame = frame
        before = self.book.realized
        requested = intent.quantity
        if intent.side == "BUY":
            levels = self.book._quote(symbol, "BUY", self.prices[symbol])
            capacity = sum(v for _, v in levels[0]) if levels else 0
            count = min(requested, capacity)
            blocked = self._spread_block("BUY", intent.strategy, quote)
            if count and blocked:
                self._finish_confirmation(intent, **blocked, evaluated_quantity=count)
                return
            if count and intent.strategy in (REBOUND_NET_TARGET, REBOUND_SPREAD_GUARDED):
                execution = self.book._execution(symbol, "BUY", count, self.prices[symbol])
                if execution is not None:
                    price, fees, _ = execution
                    cost = count * price + fees[self.book.total_fee_key]
                    target = self._effective_target(intent.strategy, intent.feature.mean, quote)
                    blocked = self._net_target_block(count, target, cost)
                    if blocked:
                        self._finish_confirmation(
                            intent, **blocked, entry_price=price, evaluated_quantity=count,
                        )
                        return
                else:
                    count = 0
            if count:
                self.book.entry_requested[symbol] = requested
                self.book.fill(
                    symbol, count, self.prices[symbol], at, int(seconds(at) * 1000), "entry"
                )
                self.owners[symbol] = (intent.strategy, intent.feature)
                self.owner_policy_versions[symbol] = intent.policy_version
            else:
                self.book._attempt(symbol, "BUY", requested, 0)
        else:
            blocked = self._spread_block("SELL", intent.strategy, quote)
            if blocked:
                if intent.exit_reason:
                    blocked["exit_reason"] = intent.exit_reason
                self._finish_confirmation(intent, **blocked)
                return
            levels = self.book._quote(symbol, "SELL", self.prices[symbol])
            capacity = sum(v for _, v in levels[0]) if levels else 0
            count = min(requested, capacity)
            execution = (
                self.book._execution(symbol, "SELL", count, self.prices[symbol])
                if count
                else None
            )
            other_reserved = self.reserved_cash - intent.reserved
            reason = "sell_execution_unavailable"
            if execution is not None and (
                self.book.cash + count * execution[0] - execution[1][self.book.total_fee_key]
                < other_reserved - 1e-9
            ):
                reason = "insufficient_cash_after_sell_costs"
                execution = None
            if execution is None:
                self._finish_confirmation(intent, blocked_reason=reason)
                return
            self.book.fill(
                symbol,
                -count,
                self.prices[symbol],
                at,
                int(seconds(at) * 1000),
                intent.exit_reason or "invalidated",
            )
            attempt = self.book.order_attempts[-1]
            attempt["requested_quantity"] = requested
            attempt["unfilled_quantity"] = requested - count
            attempt["status"] = "filled" if requested == count else "partial"
            if symbol not in self.book.positions:
                del self.owners[symbol]
                del self.owner_policy_versions[symbol]
        self.realized_by_strategy.setdefault(intent.strategy, 0.0)
        self.realized_by_strategy[intent.strategy] += self.book.realized - before
        self._finish_confirmation(intent)
        if (intent.side == "SELL" and intent.strategy == REBOUND_SPREAD_GUARDED
                and book_spread_bps(quote) is None):
            self.outcomes[-1]["exit_spread_unavailable"] = True
        if self.book.cash < -1e-9 or self.reserved_cash > self.book.cash + 1e-9:
            raise RuntimeError("Unfunded paper execution")

    def record_rest_mark(self, symbol: int, book: dict[str, Any], received: str, at: str) -> bool:
        source = seconds(book["timestamp"])
        receipt = seconds(received)
        limit = self.context.schedule["max_quote_age_seconds"]
        kind, asks, bids = classify_book(self.context.market, book)
        prior = self.unchanged_book_marks.get(symbol)
        last_source = self._source_times.get(symbol, -math.inf)
        if (symbol not in self.book.positions or kind != "two_sided"
                or not 0 <= seconds(at) - receipt <= limit or receipt - source <= limit
                or source < last_source
                or (source == last_source and not same_book_content(
                    self.context.market, self._books.get(symbol), book
                ))
                or receipt <= self._receipts.get(symbol, -math.inf)
                or (prior and (source < seconds(prior[1]) or receipt <= seconds(prior[2])))):
            return False
        midpoint = (min(asks) + max(bids)) / 2
        if prior and source == seconds(prior[1]) and midpoint != prior[0]:
            return False
        self.unchanged_book_marks[symbol] = (midpoint, book["timestamp"], received)
        return True

    def _valuation_marks(self, cut: float) -> dict[int, tuple[float, str, str]]:
        return {
            symbol: mark for symbol, mark in self.unchanged_book_marks.items()
            if symbol in self.book.positions
            and seconds(mark[2]) > self._receipts.get(symbol, -math.inf)
            and 0 <= cut - seconds(mark[2]) <= self.context.schedule["max_quote_age_seconds"]
        }

    def quote_health(
        self, at: str | None = None, *, source_only: bool = False,
    ) -> dict[str, Any]:
        """Source-only checks continue to govern REST repair and branching."""
        at = self.last_at if at is None else at
        cutoff = seconds(at) if at is not None else None
        marks = {} if source_only or cutoff is None else self._valuation_marks(cutoff)
        exclusions: list[dict[str, Any]] = []
        valid_until = math.inf
        max_age = self.context.schedule["max_quote_age_seconds"]
        for symbol in sorted(self.book.positions):
            if symbol in marks:
                valid_until = min(valid_until, seconds(marks[symbol][2]) + max_age)
                continue
            quote = self._books.get(symbol)
            source_at = quote.get("timestamp") if quote is not None else self.times.get(symbol)
            age = None
            try:
                if cutoff is not None and isinstance(source_at, str):
                    age = cutoff - seconds(source_at)
                if quote is None:
                    reason = "quote_unusable" if symbol in self._source_times else "quote_missing"
                elif age is None or quote.get("currency") != self.context.market.currency:
                    reason = "quote_unusable"
                elif age < 0:
                    reason = "quote_future"
                elif age > max_age:
                    reason = "quote_stale"
                elif classify_book(self.context.market, quote)[0] not in (
                    ("two_sided", "quote_asks_only", "quote_bids_only")
                    if self.context.market == KR else ("two_sided",)
                ):
                    reason = "quote_unusable"
                else:
                    assert isinstance(source_at, str)
                    valid_until = min(valid_until, seconds(source_at) + max_age)
                    continue
            except (KeyError, TypeError, ValueError, OverflowError):
                reason = "quote_unusable"
            exclusions.append(
                {"symbol": symbol, "reason": reason, "source_at": source_at, "age_seconds": age}
            )
        return {
            "comparison_eligible": not exclusions,
            "comparison_exclusions": exclusions,
            "quote_health_as_of": at,
            "comparison_valid_until": datetime.fromtimestamp(valid_until, UTC).isoformat()
            if not exclusions and math.isfinite(valid_until)
            else None,
        }

    def summary(self, at: str | None = None) -> dict[str, Any]:
        report_at = at or self.last_at
        cut = seconds(report_at) if report_at else -math.inf
        marks = self._valuation_marks(cut)
        previous_frame = self.context.frame
        self.context.frame = {
            "at": self.last_at if at is None else at,
            "orderbooks": self._books,
            "fx": self._fx[0],
            "fx_at": self._fx[1],
            "fx_valid_from": self._fx[2],
            "fx_valid_until": self._fx[3],
            "fx_provider_validity_required": self._fx[4],
        }
        try:
            result = self._marked_summary(at, marks=marks)
        finally:
            self.context.frame = previous_frame
        for symbol, (_, source, receipt) in marks.items():
            result["positions"][str(symbol)].update(
                mark_basis="unchanged_book_mark", provider_time=source, receipt_time=receipt,
                provider_age_seconds=cut - seconds(source), receipt_age_seconds=cut - seconds(receipt),
            )
        health = self.quote_health(at)
        result.update(health)
        result["account"].update(health)
        result["account"]["stale_open_positions"] = len(health["comparison_exclusions"])
        result["account"]["mark_basis"] = (
            "per_position" if marks or any(p["mark_basis"] == "best_bid" for p in result["positions"].values())
            else "book_midpoint_not_liquidated"
        )
        result.update(
            reserved_cash=self.reserved_cash,
            available_cash=self.available_cash,
            pending_intents=len(self.pending),
            intent_count=len(self.intents),
            intents=[
                {
                    **{
                        key: getattr(intent, key)
                        for key in (
                            "id",
                            "symbol",
                            "side",
                            "quantity",
                            "limit",
                            "reserved",
                            "decision_at",
                            "strategy",
                        )
                    },
                    **({"exit_reason": intent.exit_reason} if intent.exit_reason is not None else {}),
                }
                for intent in self.intents
            ],
            outcomes=copy.deepcopy(self.outcomes),
        )
        blocked_entries = [
            row for row in self.decisions if row.get("blocked_reason") == NET_TARGET_BLOCKED
        ]
        if blocked_entries:
            result["net_target_blocked_entries"] = copy.deepcopy(blocked_entries)
        spread_counts: dict[str, int] = {}
        for row in (*self.decisions, *self.outcomes):
            reason = row.get("blocked_reason")
            if reason in (ENTRY_SPREAD_BLOCKED, EXIT_SPREAD_DEFERRED):
                spread_counts[reason] = spread_counts.get(reason, 0) + 1
        if spread_counts:
            result["spread_guard_counts"] = spread_counts
        exit_counts: dict[str, int] = {}
        for trade in self.book.trades:
            if trade.get("quantity_normalized", 0) < 0:
                reason = str(trade.get("reason") or "unknown")
                exit_counts[reason] = exit_counts.get(reason, 0) + 1
        if exit_counts:
            result["exit_reason_counts"] = exit_counts
        return result
