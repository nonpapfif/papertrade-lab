"""Shared market data contracts."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


@dataclass(frozen=True, slots=True)
class Quote:
    market: str
    symbol: str
    source_at: datetime
    received_at: datetime
    bids: tuple[tuple[Decimal, int], ...]
    asks: tuple[tuple[Decimal, int], ...]

    def __post_init__(self) -> None:
        for name, value in (("market", self.market), ("symbol", self.symbol)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a nonempty string")
        for timestamp in (self.source_at, self.received_at):
            if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
                raise ValueError("quote timestamps must be timezone-aware datetimes")
        for levels, is_bid in ((self.bids, True), (self.asks, False)):
            if not isinstance(levels, tuple):
                raise ValueError("quote sides must be tuples")  # noqa: TRY004 - Contract validation.
            previous = None
            for level in levels:
                if not isinstance(level, tuple) or len(level) != 2:
                    raise ValueError("quote levels must be (price, quantity) tuples")
                price, quantity = level
                if not isinstance(price, Decimal) or not price.is_finite() or price <= 0:
                    raise ValueError("quote prices must be positive finite decimals")
                if type(quantity) is not int or quantity <= 0:
                    raise ValueError("quote quantities must be positive integers")
                if previous is not None and (price >= previous if is_bid else price <= previous):
                    raise ValueError("bids must descend strictly and asks must ascend strictly")
                previous = price
