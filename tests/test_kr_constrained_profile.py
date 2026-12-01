"""Verify KR session boundaries and stock eligibility."""

import unittest
from datetime import UTC, datetime, timedelta

from tools.kr_broker_profile import continuous_window, eligible


class ConstrainedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.start = datetime(2026, 11, 4, 0, tzinfo=UTC)
        self.end = self.start + timedelta(hours=6, minutes=20)

    def test_calendar_requires_verified_auction_boundary_and_current_day(self) -> None:
        regular: dict[str, str | None] = {
            "startTime": self.start.isoformat(),
            "endTime": (self.end + timedelta(minutes=10)).isoformat(),
            "singlePriceAuctionStartTime": self.end.isoformat(),
        }
        calendar = {"today": {"date": "2026-11-04", "integrated": {"regularMarket": regular}}}
        self.assertEqual(continuous_window(calendar, self.start), (self.start, self.end))
        regular["singlePriceAuctionStartTime"] = None
        with self.assertRaises(ValueError):
            continuous_window(calendar, self.start)
        self.assertFalse(eligible({"status": "ACTIVE", "currency": "KRW", "securityType": "STOCK"}))

    def test_actual_stock_detail_rejects_unknown_halted_and_liquidation(self) -> None:
        detail = {
            "liquidationTrading": False,
            "krxTradingSuspended": False,
            "nxtSupported": False,
            "nxtTradingSuspended": None,
        }
        stock = {
            "status": "ACTIVE",
            "currency": "KRW",
            "securityType": "STOCK",
            "isCommonShare": True,
            "koreanMarketDetail": detail,
        }
        self.assertTrue(eligible(stock))
        for field in ("liquidationTrading", "krxTradingSuspended"):
            self.assertFalse(eligible({**stock, "koreanMarketDetail": {**detail, field: True}}))
        self.assertFalse(eligible({**stock, "koreanMarketDetail": None}))
        self.assertFalse(
            eligible({**stock, "koreanMarketDetail": {**detail, "nxtSupported": True}})
        )
