"""Universe discovery, FX observations and market-data audit records."""

from __future__ import annotations

import unittest
from pathlib import Path
from typing import Any
from unittest.mock import Mock, call

from papertrade.api import MarketClient
from papertrade.core import Settings
from tools.live_feed import LiveFeed


class LiveFeedTests(unittest.TestCase):

    def setUp(self) -> None:
        self.client = Mock(spec=MarketClient)
        self.events: list[tuple[str, dict[str, Any]]] = []
        self.feed = LiveFeed(
            Settings(Path("/tmp"), {"limits": {"minimum_request_interval": 0.2}}),
            lambda kind, payload: self.events.append((kind, payload)),
            client=self.client,
        )

    def test_full_universe_deduplicates_201_symbols_without_a_cap(self) -> None:
        symbols = [f"S{i:03d}" for i in range(201)]
        self.client.listed.side_effect = [
            [{"symbol": symbol} for symbol in symbols[:100]],
            [{"symbol": symbol} for symbol in symbols[100:]],
            [{"symbol": symbols[0]}],
            [],
        ]
        self.assertEqual(self.feed.universe(), symbols)
        self.assertEqual(
            self.client.listed.call_args_list,
            [call(market, status="ACTIVE") for market in ("NYSE", "NASDAQ", "AMEX", "US_ETC")],
        )
        self.client.candles.assert_not_called()
        self.client.daily.assert_not_called()

    def test_transport_audit_forwards_original_event(self) -> None:
        self.client.audit({"path": "/api/v1/prices", "status": 200})
        self.assertEqual(self.events[-1], ("http", {"path": "/api/v1/prices", "status": 200}))

    def test_only_public_market_methods_and_original_results_are_recorded(self) -> None:
        self.client.get.return_value = {"rate": "1334.05"}
        self.assertEqual(self.feed.fx(), {"rate": "1334.05"})
        self.client.get.assert_called_once_with(
            "/api/v1/exchange-rate", baseCurrency="USD", quoteCurrency="KRW"
        )
        self.assertEqual([kind for kind, _ in self.events], ["fx"])
