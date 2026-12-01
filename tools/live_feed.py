"""Read listed symbols and observed exchange rates for paper validation."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from papertrade.api import SYMBOL, ApiError, MarketClient
from papertrade.core import Settings
from tools.paper_market import US, PaperMarket

Record = Callable[[str, dict[str, Any]], None]
MAX_AGE_SECONDS = 90
LISTING_EXCHANGES = {
    "US": ("NYSE", "NASDAQ", "AMEX", "US_ETC"),
    "KR": ("KOSPI", "KOSDAQ", "KR_ETC"),
}


class LiveFeed:
    """Use only current market data; rate limits remain owned by MarketClient."""

    def __init__(
        self,
        settings: Settings,
        record: Record,
        *,
        client: MarketClient | None = None,
        market: PaperMarket = US,
    ) -> None:
        self.record = record
        self.client = client or MarketClient(settings)
        self.client.audit = lambda event: self.record("http", event)
        self.symbols: list[str] | None = None
        self.market = market
        self.listing_exchanges: dict[str, set[str]] = {}

    def universe(self) -> list[str]:
        listings: dict[str, set[str]] = {}
        for market in LISTING_EXCHANGES[self.market.code]:
            rows = self.client.listed(market, status="ACTIVE")
            self.record("listings", {"market": market, "status": "ACTIVE", "rows": rows})
            for row in rows:
                symbol = row.get("symbol")
                if not isinstance(symbol, str) or not SYMBOL.fullmatch(symbol):
                    raise ApiError("Invalid listed stock symbol", code="invalid_response")
                listings.setdefault(symbol, set()).add(market)
        self.listing_exchanges = listings
        self.symbols = sorted(listings)
        return list(self.symbols)

    def fx(self) -> dict[str, Any]:
        result = self.client.get("/api/v1/exchange-rate", baseCurrency="USD", quoteCurrency="KRW")
        self.record("fx", {"base_currency": "USD", "quote_currency": "KRW", "result": result})
        return result  # type: ignore[no-any-return]
