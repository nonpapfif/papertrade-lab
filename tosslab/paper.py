"""Whole-share paper matching and a durable local account. No broker adapter."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Context, Decimal, localcontext
from pathlib import Path
from typing import Literal, Self

from .contracts import Quote

Side = Literal["BUY", "SELL"]
OrderStatus = Literal["OPEN", "PARTIAL", "FILLED", "CANCELLED", "REJECTED"]
_ZERO = Decimal(0)
_BPS = Decimal(10_000)
_ACCOUNTING_CONTEXT = Context(prec=50)
_ACTIVE = "status IN ('OPEN', 'PARTIAL')"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS account (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    market TEXT NOT NULL,
    initial_cash TEXT NOT NULL,
    cash TEXT NOT NULL,
    realized_pnl TEXT NOT NULL,
    fees_paid TEXT NOT NULL,
    buy_bps TEXT NOT NULL,
    sell_bps TEXT NOT NULL,
    fee_label TEXT NOT NULL,
    max_quote_age_us INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
    seq INTEGER PRIMARY KEY,
    intent_id TEXT NOT NULL UNIQUE,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    limit_price TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    accepted_at TEXT,
    owner TEXT NOT NULL,
    status TEXT NOT NULL,
    filled_quantity INTEGER NOT NULL,
    reserved_cash TEXT NOT NULL,
    reserved_quantity INTEGER NOT NULL,
    reason TEXT
);
CREATE INDEX IF NOT EXISTS active_order_symbols ON orders(symbol, decided_at, seq)
    WHERE status IN ('OPEN', 'PARTIAL');
CREATE TABLE IF NOT EXISTS positions (
    symbol TEXT PRIMARY KEY,
    quantity INTEGER NOT NULL,
    cost_basis TEXT NOT NULL,
    owner TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quote_cursors (
    symbol TEXT PRIMARY KEY,
    source_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fills (
    fill_id INTEGER PRIMARY KEY,
    intent_id TEXT NOT NULL REFERENCES orders(intent_id),
    quantity INTEGER NOT NULL,
    price TEXT NOT NULL,
    fee TEXT NOT NULL,
    gross TEXT NOT NULL,
    net_cash_flow TEXT NOT NULL,
    cost_basis TEXT NOT NULL,
    realized_pnl TEXT NOT NULL,
    source_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    processed_at TEXT NOT NULL
);
"""


def _timestamp(value: datetime) -> str:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("A timezone-aware timestamp is required")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _check_decimal(value: Decimal, label: str) -> None:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError(f"{label} must be a finite Decimal")


@dataclass(frozen=True, slots=True)
class FeePolicy:
    """Assumed proportional fees per fill, with no brokerage rounding or minimums."""

    buy_bps: Decimal = _ZERO
    sell_bps: Decimal = _ZERO
    label: str = "zero-cost fixture"

    def __post_init__(self) -> None:
        for value in (self.buy_bps, self.sell_bps):
            _check_decimal(value, "Fee rate")
            if not _ZERO <= value <= _BPS:
                raise ValueError("Fee rates must be between 0 and 10,000 bps")
        if not isinstance(self.label, str) or not self.label.strip():
            raise ValueError("A fee assumption label is required")

    def charge(self, side: Side, gross: Decimal) -> Decimal:
        return gross * (self.buy_bps if side == "BUY" else self.sell_bps) / _BPS


_DEFAULT_FEES = FeePolicy()


@dataclass(frozen=True, slots=True)
class Intent:
    intent_id: str
    market: str
    symbol: str
    side: Side
    quantity: int
    limit_price: Decimal
    decided_at: datetime
    owner: str


@dataclass(frozen=True, slots=True)
class Order:
    intent: Intent
    status: OrderStatus
    filled_quantity: int
    reserved_cash: Decimal
    reserved_quantity: int
    reason: str | None

    @property
    def intent_id(self) -> str:
        return self.intent.intent_id

    @property
    def symbol(self) -> str:
        return self.intent.symbol

    @property
    def remaining_quantity(self) -> int:
        return self.intent.quantity - self.filled_quantity


@dataclass(frozen=True, slots=True)
class Fill:
    fill_id: int
    intent_id: str
    market: str
    symbol: str
    side: Side
    quantity: int
    price: Decimal
    fee: Decimal
    gross: Decimal
    net_cash_flow: Decimal
    cost_basis: Decimal
    realized_pnl: Decimal
    source_at: datetime
    received_at: datetime
    processed_at: datetime


@dataclass(frozen=True, slots=True)
class Position:
    symbol: str
    quantity: int
    reserved_quantity: int
    cost_basis: Decimal
    owner: str

    @property
    def available_quantity(self) -> int:
        return self.quantity - self.reserved_quantity


@dataclass(frozen=True, slots=True)
class AccountSummary:
    market: str
    initial_cash: Decimal
    cash: Decimal
    reserved_cash: Decimal
    available_cash: Decimal
    realized_pnl: Decimal
    fees: Decimal
    fee_policy: FeePolicy
    positions: tuple[Position, ...]
    orders: tuple[Order, ...]
    fill_count: int


def _plan_matches(
    quote: Quote, orders: tuple[Order, ...],
) -> tuple[tuple[Order, tuple[tuple[Decimal, int], ...]], ...]:
    """Allocate each displayed level once in submission order without changing state."""
    if not orders:
        return ()
    levels = {"BUY": quote.asks, "SELL": quote.bids}
    available = {side: [quantity for _, quantity in book] for side, book in levels.items()}
    plan: list[tuple[Order, tuple[tuple[Decimal, int], ...]]] = []
    for order in orders:
        side = order.intent.side
        remaining = order.remaining_quantity
        matched: list[tuple[Decimal, int]] = []
        for index, (price, _) in enumerate(levels[side]):
            limit = order.intent.limit_price
            if (side == "BUY" and price > limit) or (side == "SELL" and price < limit):
                break
            size = min(available[side][index], remaining)
            if size <= 0:
                continue
            matched.append((price, size))
            available[side][index] -= size
            remaining -= size
            if remaining == 0:
                break
        if matched:
            plan.append((order, tuple(matched)))
    return tuple(plan)


class PaperAccount:
    """One market and one native-currency ledger per SQLite file."""

    def __init__(
        self,
        path: str | Path,
        market: str,
        initial_cash: Decimal,
        fees: FeePolicy = _DEFAULT_FEES,
        *,
        max_quote_age: timedelta = timedelta(seconds=5),
    ) -> None:
        if market not in {"KR", "US"}:
            raise ValueError("Unsupported paper market")
        _check_decimal(initial_cash, "Initial cash")
        if initial_cash < _ZERO:
            raise ValueError("Initial cash cannot be negative")
        if not isinstance(max_quote_age, timedelta) or max_quote_age <= timedelta():
            raise ValueError("Maximum quote age must be positive")
        self._market = market
        self._fees = fees
        self._max_quote_age = max_quote_age
        self._last_observed: dict[str, str] = {}
        age_us = max_quote_age // timedelta(microseconds=1)
        self._db = sqlite3.connect(path)
        self._db.row_factory = sqlite3.Row
        try:
            self._db.execute("PRAGMA foreign_keys = ON")
            self._db.execute("PRAGMA synchronous = FULL")
            self._db.executescript(_SCHEMA)
            with self._transaction(write=True):
                order_columns = self._db.execute("PRAGMA table_info(orders)")
                if not any(row["name"] == "accepted_at" for row in order_columns):
                    self._db.execute("ALTER TABLE orders ADD COLUMN accepted_at TEXT")
                self._db.execute(
                    """
                    INSERT OR IGNORE INTO account VALUES (1, ?, ?, ?, '0', '0', ?, ?, ?, ?)
                    """,
                    (
                        market, str(initial_cash), str(initial_cash), str(fees.buy_bps),
                        str(fees.sell_bps), fees.label, age_us,
                    ),
                )
                existing = self._account_row()
                if (
                    existing["market"] != market
                    or Decimal(existing["initial_cash"]) != initial_cash
                    or Decimal(existing["buy_bps"]) != fees.buy_bps
                    or Decimal(existing["sell_bps"]) != fees.sell_bps
                    or existing["fee_label"] != fees.label
                    or existing["max_quote_age_us"] != age_us
                ):
                    raise ValueError("Existing paper account uses different assumptions")
        except BaseException:
            self._db.close()
            raise

    @property
    def market(self) -> str:
        return self._market

    @property
    def fees(self) -> FeePolicy:
        return self._fees

    @property
    def max_quote_age(self) -> timedelta:
        return self._max_quote_age

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @contextmanager
    def _transaction(self, *, write: bool) -> Iterator[None]:
        with self._db, localcontext(_ACCOUNTING_CONTEXT):
            self._db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield

    def _account_row(self) -> sqlite3.Row:
        row = self._db.execute("SELECT * FROM account WHERE id = 1").fetchone()
        if row is None:
            raise RuntimeError("Paper account record is missing")
        return row

    def _order(self, row: sqlite3.Row) -> Order:
        return Order(
            Intent(
                row["intent_id"], self.market, row["symbol"], row["side"], row["quantity"],
                Decimal(row["limit_price"]), datetime.fromisoformat(row["decided_at"]),
                row["owner"],
            ),
            row["status"],
            row["filled_quantity"],
            Decimal(row["reserved_cash"]),
            row["reserved_quantity"],
            row["reason"],
        )

    def _order_by_id(self, intent_id: str) -> Order | None:
        row = self._db.execute("SELECT * FROM orders WHERE intent_id = ?", (intent_id,)).fetchone()
        return self._order(row) if row is not None else None

    def _active_orders(self) -> tuple[Order, ...]:
        rows = self._db.execute(f"SELECT * FROM orders WHERE {_ACTIVE} ORDER BY seq")
        return tuple(self._order(row) for row in rows)

    def _position_row(self, symbol: str) -> sqlite3.Row | None:
        return self._db.execute("SELECT * FROM positions WHERE symbol = ?", (symbol,)).fetchone()

    def _buy_cost(self, price: Decimal, quantity: int) -> Decimal:
        gross = price * quantity
        return gross + self.fees.charge("BUY", gross)

    def submit(
        self,
        intent: Intent,
        *,
        clock: Callable[[], datetime] | None = None,
        deadline: datetime | None = None,
    ) -> Order:
        """Store a limit intent, or reject it without persisting if its deadline elapsed."""
        if intent.market != self.market:
            raise ValueError("Intent market does not match paper account")
        for value in (intent.intent_id, intent.symbol, intent.owner):
            if not isinstance(value, str) or not value.strip() or "\x00" in value:
                raise ValueError("Nonempty intent ID, symbol and owner are required")
        if intent.side not in ("BUY", "SELL"):
            raise ValueError("Unsupported order side")
        if type(intent.quantity) is not int or not 0 < intent.quantity < 2**63:
            raise ValueError("A positive whole-share quantity is required")
        _check_decimal(intent.limit_price, "Limit price")
        if intent.limit_price <= _ZERO:
            raise ValueError("Limit price must be positive")
        if self.market == "KR" and intent.limit_price != intent.limit_price.to_integral_value():
            raise ValueError("KR limit prices must be in whole won")
        decided_at = _timestamp(intent.decided_at)
        expires = _timestamp(deadline) if deadline is not None else None
        with self._transaction(write=True):
            existing = self._order_by_id(intent.intent_id)
            if existing is not None:
                saved = existing.intent
                if (
                    _timestamp(saved.decided_at) != decided_at
                    or saved.market != intent.market
                    or saved.symbol != intent.symbol
                    or saved.side != intent.side
                    or saved.quantity != intent.quantity
                    or saved.limit_price != intent.limit_price
                    or saved.owner != intent.owner
                ):
                    raise ValueError("Intent ID was already used with different content")
                return existing

            active = self._active_orders()
            position = self._position_row(intent.symbol)
            reason, reserve_cash, reserve_shares = self._reservation(intent, active, position)
            status: OrderStatus = "REJECTED" if reason is not None else "OPEN"
            accepted_at = None
            if clock is not None:
                accepted_at = _timestamp(clock())
            elif expires is not None:
                accepted_at = _timestamp(_utc_now())
            if expires is not None and (
                decided_at >= expires or (accepted_at is not None and accepted_at >= expires)
            ):
                return Order(intent, "REJECTED", 0, _ZERO, 0, "submission deadline elapsed")
            self._db.execute(
                """
                INSERT INTO orders
                (intent_id, symbol, side, quantity, limit_price, decided_at, accepted_at, owner, status,
                 filled_quantity, reserved_cash, reserved_quantity, reason)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
                """,
                (
                    intent.intent_id, intent.symbol, intent.side, intent.quantity,
                    str(intent.limit_price), decided_at, accepted_at, intent.owner, status,
                    str(reserve_cash), reserve_shares, reason,
                ),
            )
            return Order(intent, status, 0, reserve_cash, reserve_shares, reason)

    def _reservation(
        self, intent: Intent, active: tuple[Order, ...], position: sqlite3.Row | None,
    ) -> tuple[str | None, Decimal, int]:
        same_symbol = tuple(order for order in active if order.symbol == intent.symbol)
        if (position is not None and position["owner"] != intent.owner) or any(
            order.intent.owner != intent.owner for order in same_symbol
        ):
            return "position owner mismatch", _ZERO, 0
        if self.market == "KR" and any(order.intent.side != intent.side for order in same_symbol):
            return "opposite side already pending", _ZERO, 0
        if intent.side == "BUY":
            available = Decimal(self._account_row()["cash"]) - sum(
                (order.reserved_cash for order in active), _ZERO,
            )
            cost = self._buy_cost(intent.limit_price, intent.quantity)
            if cost > available:
                return "insufficient available cash", _ZERO, 0
            return None, cost, 0
        held = position["quantity"] if position is not None else 0
        if intent.quantity > held - sum(order.reserved_quantity for order in same_symbol):
            return "insufficient available shares", _ZERO, 0
        return None, _ZERO, intent.quantity

    def cancel(self, intent_id: str) -> Order:
        """Release unfilled funds or shares without erasing fills."""
        with self._transaction(write=True):
            order = self._order_by_id(intent_id)
            if order is None:
                raise KeyError(intent_id)
            if order.status not in ("OPEN", "PARTIAL"):
                return order
            self._db.execute(
                """
                UPDATE orders SET status = 'CANCELLED', reserved_cash = '0', reserved_quantity = 0
                WHERE intent_id = ?
                """,
                (intent_id,),
            )
            return Order(order.intent, "CANCELLED", order.filled_quantity, _ZERO, 0, None)

    def apply_quote(
        self,
        quote: Quote,
        *,
        now: datetime | None = None,
        clock: Callable[[], datetime] | None = None,
        deadline: datetime | None = None,
    ) -> tuple[Fill, ...]:
        """Match a fresh source update; persist a quote cursor only when allocating depth."""
        if now is not None and clock is not None:
            raise ValueError("Choose a fixed replay timestamp or a live clock")
        if deadline is not None and now is None and clock is None:
            clock = _utc_now
        expires = _timestamp(deadline) if deadline is not None else None
        if quote.market != self.market or not quote.bids or not quote.asks:
            return ()
        source = _timestamp(quote.source_at)
        received = _timestamp(quote.received_at)
        processed = _timestamp(clock() if clock is not None else now or quote.received_at)
        if not self._quote_time_allowed(source, received, processed, expires):
            return ()
        if quote.bids[0][0] >= quote.asks[0][0]:
            return ()

        if source <= self._last_observed.get(quote.symbol, ""):
            return ()
        # No write lock or journal record for a quote with no eligible fills.
        if not _plan_matches(quote, self._eligible_orders(quote.symbol, source)):
            self._last_observed[quote.symbol] = source
            return ()

        matches: tuple[Fill, ...] = ()
        newest = source
        with self._transaction(write=True):
            previous = self._db.execute(
                "SELECT source_at FROM quote_cursors WHERE symbol = ?", (quote.symbol,),
            ).fetchone()
            if previous is not None and source <= previous["source_at"]:
                newest = previous["source_at"]
            else:
                if clock is not None:
                    processed = _timestamp(clock())
                    if not self._quote_time_allowed(source, received, processed, expires):
                        return ()
                matches = self._match(quote, source, received, processed)
                if matches:
                    self._db.execute(
                        """
                        INSERT INTO quote_cursors (symbol, source_at) VALUES (?, ?)
                        ON CONFLICT (symbol) DO UPDATE SET source_at = excluded.source_at
                        """,
                        (quote.symbol, source),
                    )
        self._last_observed[quote.symbol] = newest
        return matches

    def _quote_time_allowed(
        self, source: str, received: str, processed: str, expires: str | None,
    ) -> bool:
        return (
            source <= received <= processed
            and (expires is None or processed < expires)
            and datetime.fromisoformat(processed) - datetime.fromisoformat(source)
            <= self.max_quote_age
        )

    def _eligible_orders(self, symbol: str, source: str) -> tuple[Order, ...]:
        rows = self._db.execute(
            f"""
            SELECT * FROM orders WHERE {_ACTIVE} AND symbol = ? AND decided_at < ?
                AND (accepted_at IS NULL OR accepted_at < ?) ORDER BY seq
            """,
            (symbol, source, source),
        ).fetchall()
        return tuple(self._order(row) for row in rows)

    def _match(
        self, quote: Quote, source: str, received: str, processed: str,
    ) -> tuple[Fill, ...]:
        matches: list[Fill] = []
        for order, matched in _plan_matches(quote, self._eligible_orders(quote.symbol, source)):
            side = order.intent.side
            remaining = order.remaining_quantity
            for price, size in matched:
                matches.append(self._record_fill(order, size, price, source, received, processed))
                remaining -= size
            reserved = (
                self._buy_cost(order.intent.limit_price, remaining) if side == "BUY" else _ZERO
            )
            self._db.execute(
                """
                UPDATE orders SET status = ?, filled_quantity = ?, reserved_cash = ?,
                    reserved_quantity = ? WHERE intent_id = ?
                """,
                (
                    "PARTIAL" if remaining else "FILLED",
                    order.intent.quantity - remaining,
                    str(reserved),
                    remaining if side == "SELL" else 0,
                    order.intent_id,
                ),
            )
        return tuple(matches)

    def _record_fill(
        self, order: Order, quantity: int, price: Decimal, source: str, received: str,
        processed: str,
    ) -> Fill:
        account = self._account_row()
        position = self._position_row(order.symbol)
        held = position["quantity"] if position is not None else 0
        prior_basis = Decimal(position["cost_basis"]) if position is not None else _ZERO
        gross = quantity * price
        side = order.intent.side
        fee = self.fees.charge(side, gross)
        if side == "BUY":
            basis = gross + fee
            net = -basis
            realized = _ZERO
            held += quantity
            prior_basis += basis
        else:
            if quantity > held or position is None:
                raise RuntimeError("Sell fill exceeds reserved position")
            basis = prior_basis if quantity == held else prior_basis * quantity / held
            net = gross - fee
            realized = net - basis
            held -= quantity
            prior_basis -= basis

        if held:
            self._db.execute(
                """
                INSERT INTO positions VALUES (?, ?, ?, ?)
                ON CONFLICT (symbol) DO UPDATE SET
                    quantity = excluded.quantity, cost_basis = excluded.cost_basis
                """,
                (order.symbol, held, str(prior_basis), order.intent.owner),
            )
        else:
            self._db.execute("DELETE FROM positions WHERE symbol = ?", (order.symbol,))
        cash = Decimal(account["cash"]) + net
        if cash < _ZERO:
            raise RuntimeError("Fill exceeds paper cash")
        self._db.execute(
            "UPDATE account SET cash = ?, fees_paid = ?, realized_pnl = ? WHERE id = 1",
            (
                str(cash),
                str(Decimal(account["fees_paid"]) + fee),
                str(Decimal(account["realized_pnl"]) + realized),
            ),
        )
        cursor = self._db.execute(
            """
            INSERT INTO fills (intent_id, quantity, price, fee, gross, net_cash_flow, cost_basis,
                realized_pnl, source_at, received_at, processed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order.intent_id, quantity, str(price), str(fee), str(gross), str(net),
                str(basis), str(realized), source, received, processed,
            ),
        )
        if cursor.lastrowid is None:
            raise RuntimeError("Fill was not saved")
        return Fill(
            cursor.lastrowid, order.intent_id, self.market, order.symbol, side, quantity, price,
            fee, gross, net, basis, realized, datetime.fromisoformat(source),
            datetime.fromisoformat(received), datetime.fromisoformat(processed),
        )

    def summary(self) -> AccountSummary:
        """Read a consistent snapshot with no implied market marks."""
        with self._transaction(write=False):
            account = self._account_row()
            orders = tuple(
                self._order(row) for row in self._db.execute("SELECT * FROM orders ORDER BY seq")
            )
            reserved_cash = sum((order.reserved_cash for order in orders), _ZERO)
            reserved_shares: dict[str, int] = {}
            for order in orders:
                reserved_shares[order.symbol] = (
                    reserved_shares.get(order.symbol, 0) + order.reserved_quantity
                )
            positions = tuple(
                Position(
                    row["symbol"], row["quantity"], reserved_shares.get(row["symbol"], 0),
                    Decimal(row["cost_basis"]), row["owner"],
                )
                for row in self._db.execute("SELECT * FROM positions ORDER BY symbol")
            )
            cash = Decimal(account["cash"])
            fill_count = self._db.execute("SELECT COUNT(*) FROM fills").fetchone()[0]
            return AccountSummary(
                self.market, Decimal(account["initial_cash"]), cash, reserved_cash,
                cash - reserved_cash, Decimal(account["realized_pnl"]),
                Decimal(account["fees_paid"]), self.fees, positions, orders, fill_count,
            )

    def fills(self) -> tuple[Fill, ...]:
        """Read the attributed fill history in execution order."""
        rows = self._db.execute(
            """
            SELECT f.*, o.symbol, o.side FROM fills AS f
            JOIN orders AS o ON o.intent_id = f.intent_id ORDER BY f.fill_id
            """,
        )
        return tuple(
            Fill(
                row["fill_id"], row["intent_id"], self.market, row["symbol"], row["side"],
                row["quantity"], Decimal(row["price"]), Decimal(row["fee"]),
                Decimal(row["gross"]), Decimal(row["net_cash_flow"]), Decimal(row["cost_basis"]),
                Decimal(row["realized_pnl"]), datetime.fromisoformat(row["source_at"]),
                datetime.fromisoformat(row["received_at"]),
                datetime.fromisoformat(row["processed_at"]),
            )
            for row in rows
        )
