"""Whole-share execution against observed depth; never submit broker orders."""

from __future__ import annotations

import copy
import hashlib
import math
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from decimal import ROUND_CEILING, Decimal
from typing import Any

from tools.paper_market import KR, US, PaperMarket
from tools.paper_market import us_limit_price as us_limit_price  # noqa: PLC0414 - public import

DEFAULT_FEES: dict[str, float] = {
    "commission_rate": 0.001,
    "commission_exemption_usd": 10.0,
    "sec_sell_rate": 0.0000206,
    "sec_minimum_usd": 0.01,
    "taf_rate": 0.0,
    "annual_allowance_krw": 2_500_000.0,
    "capital_gains_tax_rate": 0.22,
    "annual_realized_before_run_krw": 0.0,
    "max_quote_age_seconds": 60.0,
    "max_fx_age_seconds": 60.0,
}


KR_FEES: dict[str, float] = {
    "commission_rate": 0.00015,
    "stock_sale_tax_rate": 0.002,
    "max_quote_age_seconds": 60.0,
}


def transaction_fees(
    notional: float,
    quantity: int,
    side: str,
    schedule: dict[str, float],
    *,
    market: PaperMarket = US,
) -> dict[str, float]:
    """SEC cent rounding and its minimum are pass-through estimates, not confirmed Toss rules."""
    if not math.isfinite(notional) or notional < 0 or quantity < 0 or side not in {"BUY", "SELL"}:
        raise ValueError("Invalid virtual fee calculation")
    if market == KR:
        commission = notional * schedule["commission_rate"]
        tax = notional * schedule["stock_sale_tax_rate"] if side == "SELL" else 0.0
        return {
            "commission_krw": commission,
            "stock_sale_tax_krw": tax,
            "total_krw": commission + tax,
        }
    if market != US:
        raise ValueError("No fee schedule for this market")
    commission = (
        notional * schedule["commission_rate"]
        if notional > schedule["commission_exemption_usd"]
        else 0.0
    )
    sec = 0.0
    if side == "SELL" and notional:
        amount = Decimal(str(notional)) * Decimal(str(schedule["sec_sell_rate"]))
        sec = max(
            schedule["sec_minimum_usd"], float(amount.quantize(Decimal("0.01"), ROUND_CEILING))
        )
    taf = quantity * schedule["taf_rate"] if side == "SELL" else 0.0
    return {
        "commission_usd": commission,
        "sec_usd": sec,
        "taf_usd": taf,
        "total_usd": commission + sec + taf,
    }


@dataclass
class ExecutionContext:
    mode: str
    schedule: dict[str, float]
    frame: dict[str, Any] = field(default_factory=dict)
    probing: bool = False
    requested: set[int] = field(default_factory=set)
    tax_realized_krw: dict[str, float] = field(default_factory=dict)
    tax_missing_fx: set[str] = field(default_factory=set)
    market: PaperMarket = US


EXECUTION_LIQUIDITY_VERSION = 3
Depth = dict[float, tuple[int, int]]
SideState = tuple[datetime, Depth, bytes]


def _instant(value: str) -> datetime:
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() is None:
        raise ValueError("Execution time requires a UTC offset")
    return instant


def classify_book(
    market: PaperMarket, snapshot: dict[str, Any],
) -> tuple[str, dict[float, int], dict[float, int]]:
    """Classify original displayed rows before using or discarding any price."""
    sides: list[dict[float, int]] = []
    if snapshot.get("currency") != market.currency:
        return "quote_currency", {}, {}
    try:
        for side in ("asks", "bids"):
            rows = snapshot[side]
            if not isinstance(rows, list):
                raise TypeError
            levels: dict[float, int] = {}
            for row in rows:
                raw = row["price"], row["volume"]
                if any(isinstance(v, bool) or not isinstance(v, (str, float, int)) for v in raw):
                    raise TypeError
                price, volume = map(float, raw)
                if market == KR and price == volume == 0:
                    continue
                if (not math.isfinite(price) or price <= 0 or not math.isfinite(volume)
                        or volume < 0 or not market.valid_quote_level(price, volume)):
                    raise ValueError
                if whole := math.floor(volume):
                    levels[price] = levels.get(price, 0) + whole
            sides.append(levels)
    except (ValueError, TypeError, KeyError, OverflowError):
        return "quote_invalid", {}, {}
    asks, bids = sides
    if not asks and not bids:
        kind = "quote_empty_depth"
    elif not asks:
        kind = "quote_bids_only"
    elif not bids:
        kind = "quote_asks_only"
    elif max(bids) > min(asks):
        kind = "quote_crossed"
    else:
        kind = "two_sided"
    return kind, asks, bids


def same_book_content(
    market: PaperMarket, previous: dict[str, Any] | None, current: dict[str, Any],
) -> bool:
    """Compare valid observations at one source instant, ignoring only KR zero/zero padding."""
    if previous is None or previous["currency"] != current.get("currency"):
        return False

    def rows(book: dict[str, Any], side: str) -> list[dict[str, Any]]:
        levels = book[side]
        if market == KR:
            return [r for r in levels if float(r["price"]) != 0 or float(r["volume"]) != 0]
        return levels

    return all(rows(previous, side) == rows(current, side) for side in ("asks", "bids"))


@dataclass
class ExecutionPlan:
    quantity: int
    price: float
    fees: dict[str, float]
    source: str
    remaining: dict[str, SideState]


@dataclass(slots=True)
class Position:
    quantity: float
    entry: float
    tick: int
    peak_return: float = 0.0


@dataclass(slots=True)
class _Ledger:
    config: dict[str, Any]
    market: str
    phase: str
    detailed: bool = False
    cash: float = 1000.0
    equity: float = 1000.0
    peak: float = 1000.0
    drawdown: float = 0.0
    realized: float = 0.0
    gross_peak: float = 0.0
    debt_peak: float = 0.0
    turnover: float = 0.0
    opened: int = 0
    closed: int = 0
    wins: int = 0
    bankrupt: bool = False
    positions: dict[int, Position] = field(default_factory=dict)
    cooldowns: dict[int, int] = field(default_factory=dict)
    trades: list[dict[str, Any]] = field(default_factory=list)
    curve: list[dict[str, Any]] = field(default_factory=list)
    initial_equity: float = 1000.0
    whole_shares: bool = True
    rejected_unaffordable: int = 0
    zero_quantity: int = 0

    def __post_init__(self) -> None:
        if not math.isfinite(self.initial_equity) or self.initial_equity <= 0:
            raise ValueError("Initial equity must be positive and finite")
        if self.initial_equity != 1000.0:
            self.cash = self.equity = self.peak = self.initial_equity
        if self.config["leverage"] != 1:
            raise ValueError("Whole-share accounts require cash-only leverage one")

    def mark(self, prices: dict[int, float]) -> None:
        values = [p.quantity * prices[s] for s, p in self.positions.items()]
        self.equity = self.cash + sum(values)
        self.peak = max(self.peak, self.equity)
        self.drawdown = max(self.drawdown, (self.peak - self.equity) / self.peak)
        self.gross_peak = max(self.gross_peak, sum(abs(v) for v in values))
        self.debt_peak = max(self.debt_peak, -self.cash, 0)
        self.bankrupt |= self.equity <= 0
        if not math.isfinite(self.equity):
            raise ValueError("Non-finite virtual equity")

    def fill(
        self,
        symbol: int,
        quantity: float,
        price: float,
        at: str,
        tick: int,
        reason: str,
        strength: float | None = None,
    ) -> None:
        if not math.isfinite(quantity) or quantity == 0 or not float(quantity).is_integer():
            raise ValueError("Whole-share fills require a nonzero integer quantity")
        if not math.isfinite(price) or price <= 0:
            raise ValueError("Whole-share prices must be positive and finite")
        if reason == "entry":
            if quantity < 0 or quantity * price > self.cash or symbol in self.positions:
                raise ValueError("Whole-share entries cannot short or borrow cash")
        elif symbol not in self.positions or quantity != -self.positions[symbol].quantity:
            raise ValueError("Whole-share sales must close an existing long position")
        self.cash -= quantity * price
        self.turnover += abs(quantity * price)
        pnl = None
        entry_price = price
        if reason == "entry":
            self.positions[symbol] = Position(quantity, price, tick)
            self.opened += 1
        else:
            position = self.positions.pop(symbol)
            entry_price = position.entry
            pnl = position.quantity * (price - position.entry)
            self.realized += pnl
            self.closed += 1
            self.wins += pnl > 0
            if self.config["cooldown"]:
                self.cooldowns[symbol] = tick + self.config["cooldown"]
        if self.detailed:
            self.trades.append(
                {
                    "symbol_id": symbol,
                    "quantity_normalized": quantity,
                    "price": price,
                    "source_at": at,
                    "fill_at": at,
                    "reason": reason,
                    "strength": strength,
                    "cash": self.cash,
                    "entry_price": entry_price,
                    "realized_pnl": pnl,
                }
            )

    def summary(self, prices: dict[int, float], times: dict[int, str], at: str) -> dict[str, Any]:
        self.mark(prices)
        unrealized = sum(p.quantity * (prices[s] - p.entry) for s, p in self.positions.items())
        if not math.isclose(
            self.equity,
            self.initial_equity + self.realized + unrealized,
            rel_tol=1e-9,
            abs_tol=1e-6,
        ):
            raise ValueError("Virtual ledger does not reconcile")
        result = {
            "configuration": self.config["id"],
            "market": self.market,
            "phase": self.phase,
            "initial_equity": self.initial_equity,
            "equity": self.equity,
            "return_pct": (self.equity / self.initial_equity - 1) * 100,
            "cash": self.cash,
            "debt": max(-self.cash, 0),
            "realized": self.realized,
            "unrealized": unrealized,
            "max_drawdown_pct": self.drawdown * 100,
            "gross_exposure_peak": self.gross_peak,
            "debt_peak": self.debt_peak,
            "turnover": self.turnover,
            "entries": self.opened,
            "closed": self.closed,
            "wins": self.wins,
            "open_positions": len(self.positions),
            "ever_nonpositive_equity": self.bankrupt,
            "stale_open_positions": sum(times[s] != at for s in self.positions),
            "oldest_open_quote_at": min((times[s] for s in self.positions), default=None),
        }
        result["whole_shares"] = True
        result["rejected_unaffordable"] = self.rejected_unaffordable
        result["zero_quantity"] = self.zero_quantity
        return result

class ExecutionBook(_Ledger):
    """One independent paper account with fees, exact depth and original whole-share holdings."""

    def __init__(
        self,
        config: dict[str, Any],
        market: str,
        phase: str,
        detailed: bool = False,
        *,
        context: ExecutionContext,
        initial_equity: float = 100.0,
    ) -> None:
        super().__init__(
            config, market, phase, detailed, initial_equity=initial_equity, whole_shares=True
        )
        self.context = context
        self.training_proxy = False  # Preserve the worker patch field.
        if context.mode != "quotes":
            raise ValueError("Execution requires orderbook quotes")
        if context.market not in (KR, US) or market != context.market.code:
            raise ValueError("Execution market does not match the account")
        self.currency_suffix = context.market.currency.lower()
        self.total_fee_key = f"total_{self.currency_suffix}"
        self.fee_totals = self.fees(0, 0, "BUY")
        self.entry_fees: dict[int, float] = {}
        self.entry_cost_krw: dict[int, float | None] = {}
        self.quote_failure_counts: Counter[str] = Counter()
        self.liquidity: dict[int, dict[str, SideState]] = {}
        self.closed_net = 0.0
        self.order_attempts: list[dict[str, Any]] = []
        self.position_net: dict[int, float] = {}
        self.position_net_usd = self.position_net
        self.entry_requested: dict[int, int] = {}

    def __setstate__(self, saved: tuple[dict[str, Any], dict[str, Any]]) -> None:
        state, slots = saved
        if "liquidity" not in state or "depth_used" in state or "depth_at" in state:
            raise ValueError("Legacy liquidity checkpoint requires the executed historical commit")
        if any(
            len(side) != 3 for sides in state["liquidity"].values() for side in sides.values()
        ):
            raise ValueError("Legacy liquidity checkpoint requires the executed historical commit")
        vars(self).update(state)
        for name, value in slots.items():
            setattr(self, name, value)

    def fees(self, notional: float, quantity: int, side: str) -> dict[str, float]:
        return transaction_fees(
            notional, quantity, side, self.context.schedule, market=self.context.market
        )

    def entry_cost(self, quantity: int, price: float) -> float:
        notional = quantity * price
        return notional + self.fees(notional, quantity, "BUY")[self.total_fee_key]

    def affordable_shares(self, budget: float, price: float) -> int:
        low, high = 0, math.floor(budget / price)
        while low < high:
            quantity = (low + high + 1) // 2
            if self.entry_cost(quantity, price) <= budget:
                low = quantity
            else:
                high = quantity - 1
        return low

    def _entry_intent_quantity(self, symbol: int, budget: float) -> int:
        if self.context.probing:
            return 0
        initial = self.context.frame.get("decision_orderbooks", {}).get(symbol)
        if initial is None:
            return 0
        try:
            kind, asks, _ = classify_book(self.context.market, initial)
            if kind != "two_sided":
                return 0
            price = self.context.market.limit_price(min(asks), "BUY")
            if not math.isfinite(price) or price <= 0:
                return 0
        except (KeyError, TypeError, ValueError):
            return 0
        return self.affordable_shares(max(0.0, min(budget, self.cash)), price)

    def _attempt(self, symbol: int, side: str, requested: int, filled: int) -> None:
        if self.context.probing or not self.detailed:
            return
        self.order_attempts.append(
            {
                "symbol_id": symbol,
                "side": side,
                "requested_quantity": requested,
                "filled_quantity": filled,
                "unfilled_quantity": requested - filled,
                "status": "filled" if requested == filled else "partial" if filled else "unfilled",
                "at": self.context.frame["at"],
                "decision_at": self.context.frame.get("decision_at"),
                "fill_evidence": "conditional_quote_model_not_broker_confirmation",
            }
        )

    def _confirmation_levels(
        self, symbol: int, side: str, levels: list[tuple[float, int]], source: str
    ) -> list[tuple[float, int]]:
        frame = self.context.frame
        delay = self.context.schedule.get("confirmation_delay_seconds", 0)
        if not delay or self.context.probing:
            return levels
        try:
            decision = datetime.fromisoformat(frame["decision_at"])
            received = datetime.fromisoformat(frame["confirmation_received_at"][symbol])
            if (received - decision).total_seconds() < delay:
                raise ValueError("Confirmation arrived before the latency floor")
            if not decision < datetime.fromisoformat(source) <= received:
                raise ValueError("No post-decision quote update")
            initial = frame["decision_orderbooks"][symbol]
            age = (decision - datetime.fromisoformat(initial["timestamp"])).total_seconds()
            if initial.get("currency") != self.context.market.currency or not 0 <= age <= 60:
                raise ValueError("Invalid initial quote")
            kind, asks, bids = classify_book(self.context.market, initial)
            if kind != "two_sided" and not (
                self.context.market == KR and side == "SELL" and kind == "quote_bids_only"
            ):
                raise ValueError("Unusable initial quote")
            values = list(asks if side == "BUY" else bids)
            if not values or any(not math.isfinite(p) or p <= 0 for p in values):
                raise ValueError("Invalid initial depth")
            limit = frame.get("order_limits", {}).get(symbol)
            if limit is None:
                limit = min(values) if side == "BUY" else max(values)
                limit = self.context.market.limit_price(limit, side)
            if limit <= 0 or not self.context.market.valid_quote_level(limit, 1):
                raise ValueError("Unavailable normalized order limit")
        except (KeyError, TypeError, ValueError):
            self._failure("confirmation_unavailable")
            return []
        eligible = (
            [(p, v) for p, v in levels if p <= limit]
            if side == "BUY"
            else [(p, v) for p, v in levels if p >= limit]
        )
        if not eligible:
            self._failure("price_moved_beyond_limit")
        return eligible

    def _failure(self, reason: str) -> None:
        if not self.context.probing:
            self.quote_failure_counts[reason] += 1

    def _depth(
        self, symbol: int, side: str, snapshot: dict[str, Any], at: str, received: str | None
    ) -> tuple[SideState, dict[float, int]]:
        source = _instant(snapshot["timestamp"])
        age = (_instant(at) - source).total_seconds()
        if age < 0 or received is not None and not source <= _instant(received) <= _instant(at):
            raise ValueError("quote_future")
        if age > self.context.schedule["max_quote_age_seconds"]:
            raise ValueError("quote_stale")
        if snapshot.get("currency") != self.context.market.currency:
            raise ValueError("quote_currency")
        previous = self.liquidity.get(symbol, {}).get(side)
        if previous and source < previous[0]:
            raise ValueError("quote_stale")
        old = previous[1] if previous else {}
        kind, asks, bids = classify_book(self.context.market, snapshot)
        if kind in {"quote_crossed", "quote_invalid", "quote_currency", "quote_empty_depth"}:
            raise ValueError(kind)
        displayed = asks if side == "BUY" else bids
        fingerprint = hashlib.sha256(repr(sorted(displayed.items())).encode("ascii")).digest()
        if previous and source == previous[0]:
            if fingerprint != previous[2]:
                raise ValueError("quote_conflict")
            return previous, displayed
        depleted = {}
        for price, (prior, left) in old.items():
            quantity = displayed.get(price, 0)
            available = left + max(0, quantity - prior)
            if available < quantity:
                depleted[price] = quantity, available
        return (source, depleted, fingerprint), displayed

    def _observed_side(
        self, symbol: int, side: str, snapshot: dict[str, Any], at: str, received: str | None
    ) -> SideState | None:
        try:
            return self._depth(symbol, side, snapshot, at, received)[0]
        except (KeyError, TypeError, ValueError, OverflowError):
            return None

    def observe(
        self, symbol: int, snapshot: dict[str, Any], at: str, received: str | None = None
    ) -> None:
        if self.context.probing:
            return
        sides = self.liquidity.get(symbol, {}).copy()
        kind = classify_book(self.context.market, snapshot)[0]
        if kind in ("quote_crossed", "quote_invalid", "quote_empty_depth", "quote_currency"):
            try:
                source, cutoff = _instant(snapshot["timestamp"]), _instant(at)
                arrival = _instant(received) if received is not None else cutoff
                age = (cutoff - source).total_seconds()
                if not source <= arrival <= cutoff or age > self.context.schedule["max_quote_age_seconds"]:
                    return
            except (KeyError, TypeError, ValueError):
                return
            for side in ("BUY", "SELL"):
                prior = sides.get(side)
                if prior is None or source > prior[0]:
                    sides[side] = source, prior[1] if prior else {}, bytes(32)
            self.liquidity[symbol] = sides
            return
        for side in ("BUY", "SELL"):
            observed = self._observed_side(symbol, side, snapshot, at, received)
            if observed is not None:
                sides[side] = observed
        if sides:
            self.liquidity[symbol] = sides

    def observe_frame(self, frame: dict[str, Any]) -> None:
        for field_name, at in (
            ("decision_orderbooks", frame.get("decision_at", frame["at"])),
            ("orderbooks", frame["at"]),
        ):
            for key, snapshot in frame.get(field_name, {}).items():
                symbol = int(key)
                if snapshot and (symbol in self.positions or symbol in self.liquidity):
                    received = (
                        frame.get("confirmation_received_at", {}).get(symbol)
                        if field_name == "orderbooks" else None
                    )
                    self.observe(symbol, snapshot, at, received)

    def _quote(
        self,
        symbol: int,
        side: str,
        last: float,
        *,
        record_failure: bool = True,
    ) -> tuple[list[tuple[float, int]], str] | None:
        view = self._quote_view(symbol, side, last, record_failure=record_failure)
        return (view[0], view[1]) if view else None

    def _quote_view(
        self, symbol: int, side: str, last: float, *, record_failure: bool
    ) -> tuple[list[tuple[float, int]], str, SideState | None] | None:
        frame = self.context.frame
        at = frame["at"]
        capacity = (
            (abs(int(self.positions[symbol].quantity)) if symbol in self.positions else 0)
            + math.ceil(max(self.cash, 0) / last)
        )
        books = frame.get("orderbooks", {})
        failures = frame.get("orderbook_failures", {})
        snapshot = books.get(symbol, books.get(str(symbol)))
        attempted = symbol in failures or str(symbol) in failures
        reason = None
        if snapshot is None:
            reason = "quote_unavailable" if attempted else "quote_missing"
        else:
            try:
                source = snapshot["timestamp"]
                kind, _, _ = classify_book(self.context.market, snapshot)
                if kind != "two_sided" and not (
                    kind == "quote_bids_only" and self.context.market == KR
                    and side == "SELL" and symbol in self.positions
                ):
                    raise ValueError(kind)
                state, displayed = self._depth(
                    symbol, side, snapshot, at,
                    frame.get("confirmation_received_at", {}).get(symbol)
                )
                levels = sorted(
                    ((price, left) for price, quantity in displayed.items()
                     if (left := state[1].get(price, (quantity, quantity))[1])),
                    reverse=side == "SELL",
                )
                if levels:
                    confirmed = (
                        self._confirmation_levels(symbol, side, levels, source)
                        if record_failure else levels
                    )
                    return (confirmed, source, state) if confirmed else None
                reason = "quote_empty_depth"
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                reason = str(exc) if str(exc).startswith("quote_") else "quote_invalid"
        if self.context.probing and not attempted and reason in {"quote_missing", "quote_stale"}:
            self.context.requested.add(symbol)
            return [(last, max(1, capacity))], at, None
        if record_failure:
            self._failure(reason or "quote_invalid")
        return None

    def _execution(
        self,
        symbol: int,
        side: str,
        quantity: int,
        last: float,
        *,
        record_failure: bool = True,
    ) -> tuple[float, dict[str, float], str] | None:
        plan = self._plan(symbol, side, quantity, last, record_failure=record_failure)
        return (plan.price, plan.fees, plan.source) if plan else None

    def _plan(
        self, symbol: int, side: str, quantity: int, last: float, *,
        record_failure: bool = True, partial: bool = False, consume: bool = False,
    ) -> ExecutionPlan | None:
        view = self._quote_view(symbol, side, last, record_failure=record_failure)
        if view is None:
            return None
        levels, source, state = view
        if partial:
            quantity = min(quantity, sum(volume for _, volume in levels))
        updated = (state[0], state[1].copy(), state[2]) if consume and state is not None else None
        remaining, notional = quantity, 0.0
        for price, volume in levels:
            take = min(remaining, volume)
            if updated is not None:
                updated[1][price] = updated[1].get(price, (volume, volume))[0], volume - take
            notional += take * price
            remaining -= take
            if remaining == 0:
                break
        if remaining:
            if record_failure:
                self._failure("insufficient_depth")
            return None
        if not math.isfinite(notional):
            if record_failure:
                self._failure("quote_notional_invalid")
            return None
        fees = self.fees(notional, quantity, side)
        observations = {}
        if updated is not None:
            observations[side] = updated
            opposite = "SELL" if side == "BUY" else "BUY"
            frame = self.context.frame
            books = frame["orderbooks"]
            snapshot = books.get(symbol, books.get(str(symbol)))
            received = frame.get("confirmation_received_at", {}).get(symbol)
            other = self._observed_side(symbol, opposite, snapshot, frame["at"], received)
            if other is not None:
                observations[opposite] = other
        return ExecutionPlan(quantity, notional / quantity, fees, source, observations)

    def _buy_quantity(self, symbol: int, amount: float, last: float) -> int:
        quote = self._quote(symbol, "BUY", last)
        if quote is None:
            return 0
        levels, _ = quote
        available = sum(volume for _, volume in levels)
        budget = max(0.0, min(amount, self.cash))
        low, high = 0, min(available, math.floor(budget / levels[0][0]))
        if (
            self.context.frame.get("decision_orderbooks")
            and not self.context.probing
        ):
            high = min(high, self._entry_intent_quantity(symbol, budget))
        while low < high:
            quantity = (low + high + 1) // 2
            execution = self._execution(symbol, "BUY", quantity, last)
            if execution is None:
                high = quantity - 1
                continue
            price, fees, _ = execution
            if quantity * price + fees[self.total_fee_key] <= budget:
                low = quantity
            else:
                high = quantity - 1
        return low

    def whole_orders(
        self,
        candidates: Iterable[list[Any]],
        prices: dict[int, float],
        free: int,
        slot_budget: float,
        budget: float,
    ) -> list[tuple[list[Any], int]]:
        available = max(0.0, min(budget, self.cash))
        if free <= 0 or slot_budget <= 0 or available <= 0:
            return []
        iterator, exhausted = iter(candidates), False
        selected: list[list[Any]] = []
        while True:
            while len(selected) < free and not exhausted:
                try:
                    row = next(iterator)
                except StopIteration:
                    exhausted = True
                    break
                if self._quote(row[0], "BUY", prices[row[0]]) is not None:
                    selected.append(row)
                else:
                    requested = self._entry_intent_quantity(row[0], min(slot_budget, available))
                    if requested:
                        self._attempt(row[0], "BUY", requested, 0)
            if not selected:
                return []
            spend = min(available, slot_budget * len(selected))
            scale = max(row[2] for row in selected)
            weights = [
                row[2] / scale if self.config["sizing"] == "score" else 1.0 for row in selected
            ]
            total = sum(weights)
            if total <= 0:
                self.zero_quantity += len(selected)
                return []
            orders, remaining_cash = [], self.cash
            for row, weight in zip(selected, weights, strict=True):
                amount = min(spend * weight / total, remaining_cash)
                quantity = self._buy_quantity(row[0], amount, prices[row[0]])
                requested = self._entry_intent_quantity(row[0], amount)
                if requested:
                    self.entry_requested[row[0]] = requested
                    if not quantity:
                        self._attempt(row[0], "BUY", requested, 0)
                if quantity:
                    execution = self._execution(row[0], "BUY", quantity, prices[row[0]])
                    if execution is None:
                        raise RuntimeError("A planned virtual entry lost its immutable depth")
                    price, fees, _ = execution
                    remaining_cash -= quantity * price + fees[self.total_fee_key]
                orders.append((row, quantity))
            rejected = sum(quantity == 0 for _, quantity in orders)
            self.zero_quantity += rejected
            if not rejected:
                return orders
            selected = [row for row, quantity in orders if quantity]
            if exhausted and not selected:
                return []

    def _current_fx(self) -> float | None:
        if self.context.market.code == "KR":
            return None
        frame, schedule = self.context.frame, self.context.schedule
        try:
            fx = float(frame["fx"])
            at = datetime.fromisoformat(frame["at"])
            received_at = datetime.fromisoformat(frame["fx_at"])
            age = (at - received_at).total_seconds()
            valid_from_value = frame.get("fx_valid_from")
            valid_until_value = frame.get("fx_valid_until")
            if frame.get("fx_provider_validity_required") and (
                valid_from_value is None or valid_until_value is None
            ):
                raise ValueError("Missing provider FX validity")
            if valid_from_value is not None or valid_until_value is not None:
                if not isinstance(valid_from_value, str) or not isinstance(valid_until_value, str):
                    raise ValueError("Invalid provider FX validity")
                valid_from = datetime.fromisoformat(valid_from_value)
                valid_until = datetime.fromisoformat(valid_until_value)
                if not valid_from <= at <= valid_until:
                    raise ValueError("FX is outside provider validity")
            if not math.isfinite(fx) or fx <= 0 or not 0 <= age <= schedule["max_fx_age_seconds"]:
                raise ValueError("Unavailable trade-time FX")
        except (KeyError, TypeError, ValueError):
            return None
        return fx

    def _record_tax(self, realized_krw: float | None) -> None:
        if self.context.market.code == "KR":
            return
        if realized_krw is None:
            self.context.tax_missing_fx.add(self.phase)
            return
        schedule = self.context.schedule
        ledger = self.context.tax_realized_krw
        ledger[self.phase] = (
            ledger.get(self.phase, schedule["annual_realized_before_run_krw"]) + realized_krw
        )

    def fill(
        self,
        symbol: int,
        quantity: float,
        price: float,
        at: str,
        tick: int,
        reason: str,
        strength: float | None = None,
    ) -> None:
        if _instant(at) != _instant(self.context.frame["at"]):
            raise ValueError("Fill time differs from the execution frame")
        if quantity == 0 or not float(quantity).is_integer():
            raise ValueError("Virtual live execution requires nonzero whole shares")
        if not math.isfinite(price) or price <= 0:
            raise ValueError("Virtual live execution requires positive finite last prices")
        entry = reason == "entry"
        requested, side = abs(int(quantity)), "BUY" if entry else "SELL"
        if (
            entry
            and quantity < 0
            or not entry
            and (
                quantity > 0
                or symbol not in self.positions
                or requested > self.positions[symbol].quantity
            )
        ):
            raise ValueError("Live fills cannot short or sell more than the held quantity")
        plan = self._plan(
            symbol, side, requested, price,
            partial=not entry and bool(self.context.schedule.get("allow_partial_exits", 0)),
            consume=not self.context.probing,
        )
        if plan is None:
            if entry:
                raise RuntimeError("A virtual entry must be planned against executable depth")
            self._attempt(symbol, side, requested, 0)
            return
        count, actual_price, fees, source = plan.quantity, plan.price, plan.fees, plan.source
        total_fee = fees[self.total_fee_key]
        if entry and count * actual_price + total_fee > self.cash:
            raise ValueError("Fee-inclusive virtual entry exceeds available cash")
        original = None if entry else copy.copy(self.positions[symbol])
        full_count = count if original is None else int(original.quantity)
        gross_pnl = None if entry else count * (actual_price - self.positions[symbol].entry)
        entry_fee = 0.0 if entry else self.entry_fees.get(symbol, 0.0) * count / full_count
        basis = self.entry_cost_krw.get(symbol)
        entry_basis = basis * count / full_count if not entry and basis is not None else None
        fx = self._current_fx()
        if original is not None:
            self.positions[symbol].quantity = count
        super().fill(symbol, count if entry else -count, actual_price, at, tick, reason, strength)
        if original is not None and count < full_count:
            original.quantity -= count
            self.positions[symbol] = original
            self.cooldowns.pop(symbol, None)
            self.closed -= 1
        self.cash -= total_fee
        self.realized -= total_fee
        for key, value in fees.items():
            self.fee_totals[key] += value
        if entry:
            self.entry_fees[symbol] = total_fee
            self.entry_cost_krw[symbol] = (
                (count * actual_price + total_fee) * fx if fx is not None else None
            )
            self.position_net[symbol] = 0.0
        else:
            assert gross_pnl is not None
            net_pnl = gross_pnl - entry_fee - total_fee
            cumulative = self.position_net.get(symbol, 0.0) + net_pnl
            self.wins += int(count == full_count and cumulative > 0) - int(gross_pnl > 0)
            if count == full_count:
                self.entry_fees.pop(symbol, None)
                self.entry_cost_krw.pop(symbol, None)
                self.position_net.pop(symbol, None)
            else:
                self.entry_fees[symbol] -= entry_fee
                self.entry_cost_krw[symbol] = (
                    basis - entry_basis if basis is not None and entry_basis is not None else None
                )
                self.position_net[symbol] = cumulative
            self.closed_net += net_pnl
            self._record_tax(
                (count * actual_price - total_fee) * fx - entry_basis
                if fx is not None and entry_basis is not None
                else None
            )
        if plan.remaining:
            self.liquidity[symbol] = {**self.liquidity.get(symbol, {}), **plan.remaining}
        if entry:
            requested = max(count, self.entry_requested.pop(symbol, count))
        self._attempt(symbol, side, requested, count)
        if self.detailed:
            trade = self.trades[-1]
            trade.update(
                source_at=source,
                signal_at=self.context.frame.get("signal_at", at),
                price_observed_at=self.context.frame.get("price_observed_at", at),
                signal_source_at=self.context.frame.get("source_times", {}).get(symbol),
                execution_model=self.context.mode,
                accounting_currency=self.context.market.currency,
                fee_components=fees,
                cash=self.cash,
                gross_realized_pnl=gross_pnl,
                realized_pnl=None if entry else net_pnl,
                position_closed=not entry and count == full_count,
            )
            trade[f"fee_{self.currency_suffix}"] = total_fee
            if self.context.market.code == "US":
                trade.update(
                    observed_fx_krw_per_usd=fx,
                    entry_cost_basis_krw=self.entry_cost_krw[symbol] if entry else entry_basis,
                )

    def closing_range(self, point: float | None) -> dict[str, Any] | None:
        if (
            self.context.market != KR
            or self.context.probing
        ):
            return None
        frame = self.context.frame
        books = frame.get("orderbooks", {})
        low = self.cash
        high: float | None = self.cash
        details = {}
        invalid = None
        for symbol, position in self.positions.items():
            count = int(position.quantity)
            if count <= 0 or count != position.quantity:
                return {"low": None, "high": None, "reason": "unsupported_position"}
            snapshot = books.get(symbol, books.get(str(symbol)))
            matched = 0
            gross = 0.0
            fills = []
            best = upper = None
            reason = None
            try:
                if snapshot is None:
                    raise ValueError("quote_missing")
                if not isinstance(snapshot, dict):
                    raise TypeError("quote_invalid")
                received = frame.get("confirmation_received_at", {}).get(symbol)
                state, bids = self._depth(symbol, "SELL", snapshot, frame["at"], received)
                _, asks = self._depth(symbol, "BUY", snapshot, frame["at"], received)
                if not bids:
                    raise ValueError("quote_empty_bids")
                if asks and max(bids) > min(asks):
                    raise ValueError("quote_crossed")
                best = max(bids)
                for price in sorted(bids, reverse=True):
                    available = state[1].get(price, (bids[price], bids[price]))[1]
                    take = min(count - matched, available)
                    if take:
                        fills.append({"price": price, "quantity": take})
                    gross += price * take
                    matched += take
                    if matched == count:
                        break
                best_gross = best * count
                upper = best_gross - self.fees(best_gross, count, "SELL")[self.total_fee_key]
            except (ValueError, KeyError, TypeError, OverflowError) as exc:
                reason = str(exc)
            # Use the same average fill price and fee basis as the complete estimate.
            lower = (
                matched * (gross / matched) - self.fees(gross, matched, "SELL")[self.total_fee_key]
                if matched else 0.0
            )
            if upper is not None and lower > upper:
                invalid = "net_proceeds_inverted"
            low += lower
            high = high + upper if high is not None and upper is not None else None
            details[str(symbol)] = {
                "quantity": count, "matched": matched, "unfilled": count - matched,
                "low": lower, "high": upper, "best_bid": best, "reason": reason,
                "matched_bids": fills,
                "source": snapshot.get("timestamp") if isinstance(snapshot, dict) else None,
            }
        if point is not None and high is not None and not low <= point <= high:
            invalid = "point_outside_range"
        return {
            "low": low if invalid is None else None, "high": high if invalid is None else None,
            "positions": details, "point_eligible": point is not None and high is not None,
            "ineligible_quote": any(
                d["reason"] not in (None, "quote_empty_bids") for d in details.values()
            ),
            "reason": invalid,
        }

    def summary(self, prices: dict[int, float], times: dict[int, str], at: str) -> dict[str, Any]:
        instant = _instant(at)
        if not self.detailed and any((
            self.opened, self.closed, self.turnover, self.positions, self.liquidity,
            self.quote_failure_counts, self.zero_quantity, self.rejected_unaffordable,
            self.cash != self.initial_equity, any(self.fee_totals.values()),
        )):
            frame_at = self.context.frame.get("at")
            if not isinstance(frame_at, str) or instant < _instant(frame_at):
                raise ValueError("Cannot value an active non-detailed book before its frame")
        if self.order_attempts and instant < _instant(self.order_attempts[-1]["at"]):
            raise ValueError("Cannot value an account before its last order attempt")
        view = copy.copy(self)
        view.context = copy.copy(self.context)
        view.context.frame = {**self.context.frame, "at": at}
        return view._valuation(prices, times, at)

    def _valuation(self, prices: dict[int, float], times: dict[int, str], at: str) -> dict[str, Any]:
        result = super().summary(prices, times, at)
        schedule = self.context.schedule
        us_tax = self.context.market.code == "US"
        annual = (
            self.context.tax_realized_krw.get(
                self.phase, schedule["annual_realized_before_run_krw"]
            )
            if us_tax
            else 0.0
        )
        tax_known = us_tax and self.phase not in self.context.tax_missing_fx
        reserve = (
            max(0.0, annual - schedule["annual_allowance_krw"]) * schedule["capital_gains_tax_rate"]
            if tax_known
            else None
        )
        fx = self._current_fx()
        missing = []
        liquidation = self.cash
        projected_annual = annual if tax_known and fx is not None else None
        for symbol, position in self.positions.items():
            execution = self._execution(
                symbol, "SELL", int(position.quantity), prices[symbol], record_failure=False
            )
            if execution is None:
                missing.append(symbol)
                continue
            price, fees, _ = execution
            net_proceeds = position.quantity * price - fees[self.total_fee_key]
            liquidation += net_proceeds
            entry_basis = self.entry_cost_krw.get(symbol)
            if entry_basis is None:
                projected_annual = None
            elif projected_annual is not None and fx is not None:
                projected_annual += net_proceeds * fx - entry_basis
        bid_equity = liquidation if not missing else None
        if bid_equity is None:
            projected_annual = None
        projected_reserve = (
            max(0.0, projected_annual - schedule["annual_allowance_krw"])
            * schedule["capital_gains_tax_rate"]
            if projected_annual is not None
            else None
        )
        reserve_usd = reserve / fx if reserve is not None and fx is not None else None
        result.update(
            execution_model=self.context.mode,
            mark_basis="last_price_mark_not_liquidated",
            quote_failure_counts=dict(self.quote_failure_counts),
            bid_liquidation_missing_symbols=missing,
            bid_liquidation_coverage=(len(self.positions) - len(missing)) / len(self.positions)
            if self.positions
            else 1.0,
            bid_liquidation_as_of=self.context.frame.get("at"),
            order_attempts=len(self.order_attempts),
            unfilled_orders=sum(row["status"] == "unfilled" for row in self.order_attempts),
            partial_orders=sum(row["status"] == "partial" for row in self.order_attempts),
        )
        suffix = self.currency_suffix
        result.update(
            {
                f"fees_{suffix}": self.fee_totals[self.total_fee_key],
                f"closed_net_realized_{suffix}": self.closed_net,
                f"bid_liquidation_equity_estimate_{suffix}": bid_equity,
                **{
                    key: value
                    for key, value in self.fee_totals.items()
                    if key != self.total_fee_key
                },
            }
        )
        if self.context.market == KR:
            result["closing_liquidation_range"] = self.closing_range(bid_equity)
        if us_tax:
            result.update(
                estimated_annual_realized_krw=annual if tax_known else None,
                estimated_capital_tax_reserve_krw=reserve,
                estimated_annual_realized_if_liquidated_krw=projected_annual,
                estimated_capital_tax_reserve_if_liquidated_krw=projected_reserve,
                after_tax_mark_equity_estimate_usd=self.equity - reserve_usd
                if reserve_usd is not None
                else None,
                after_tax_bid_liquidation_estimate_usd=bid_equity - projected_reserve / fx
                if bid_equity is not None and projected_reserve is not None and fx is not None
                else None,
                capital_tax_cash_deducted_usd=0.0,
                tax_basis="Annual KRW sale proceeds net of exit fees at observed exit FX, minus "
                "purchase cost including entry fees at observed entry FX. Trade-time estimate "
                "only, not legal settlement FX or a per-trade cash withdrawal.",
            )
        else:
            result["accounting_currency"] = self.context.market.currency
        return result
