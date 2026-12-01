"""Closing range regression tests for paired paper accounts."""

import copy
import pickle
import random
import unittest
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import Mock

from tests import test_upstream_paper_session as us_fixture
from tools.live_execution import KR_FEES, ExecutionBook, ExecutionContext
from tools.live_execution import Position as KRPosition
from tools.paper_market import KR
from tools.strategy_review_cycle import US_ACCOUNTS, decide, evaluate
from tools.upstream_paper_accounts import PROFILES, Account, Comparison, Intent, Position, Quote
from tools.upstream_strategy import iso

KR_CONFIG = {"id": 0, "leverage": 1, "cooldown": 0, "sizing": "equal"}


class ClosingRangeTests(unittest.TestCase):
    def test_partial_exit_cannot_use_the_same_bid_for_the_remaining_position(self) -> None:
        account = Account(Mock(), {"budget": 100}, "2026-11-23")
        account.cash = Decimal(0)
        plan = {"stop": 8, "target": 12, "flat_by": "15:55"}
        account.positions["ABC"] = Position(10, Decimal(100), plan, 1)
        account.sells["ABC"] = Intent(2, 10, plan, "close", 1, 100)
        quote = Quote(3, 3, 3, 11, 6, 11.01, 100)
        quotes = {"ABC": quote}
        account.observe_book("ABC", quote, quotes)
        self.assertEqual(account.observe_book("ABC", quote, quotes), [])
        summary = account.summary(quotes, 3)
        self.assertEqual(summary["cash_usd"], "65.924")
        self.assertEqual(summary["liquidation_equity_usd"], "109.87")
        bounds = summary["closing_liquidation_range"]
        self.assertEqual((bounds["low"], bounds["high"]), ("65.924", "109.87"))
        self.assertFalse(bounds["point_eligible"])

    def test_us_multi_fill_positions_are_counted_once_across_quotes(self) -> None:
        plan = {"stop": 8, "target": 12, "flat_by": "15:55"}
        for sizes, expected in (([10], 0), ([5, 5], 1), ([2, 2, 2, 4], 1)):
            with self.subTest(sizes=sizes):
                account = Account(Mock(), {"budget": 100}, "2026-11-23")
                account.cash = Decimal(0)
                account.positions["ABC"] = Position(10, Decimal(100), plan, 1)
                account.sells["ABC"] = Intent(2, 10, plan, "close", 1, 100)
                for t, qty in enumerate(sizes, 3):
                    quote = Quote(t, t, t, 11, qty, 11.01, 100)
                    quotes = {"ABC": quote}
                    action = account.observe_book("ABC", quote, quotes)
                    self.assertEqual(action[0]["quantity"], qty)
                    self.assertEqual(account.multi_fill_positions, int(t >= 4))
                    if "ABC" in account.positions:
                        later = Quote(t + 0.5, t + 0.5, t + 0.5, 11, qty + 5, 12, 100)
                        interval = account.summary({"ABC": later}, t + 0.5)[
                            "closing_liquidation_range"
                        ]
                        self.assertFalse(interval["point_eligible"])
                        self.assertEqual(interval["positions"]["ABC"]["matched"], 0)
                    self.assertEqual(account.observe_book("ABC", quote, quotes), [])
                result = account.summary({}, 10)
                self.assertEqual(result["multi_fill_positions"], expected)
                self.assertEqual(result["retest_fill_eligible"], expected == 0)
                self.assertEqual(result["closing_liquidation_range"]["low"], result["cash_usd"])
                self.assertEqual(result["closing_liquidation_range"]["high"], result["cash_usd"])

    def test_us_range_includes_other_positions_and_fee_minimum(self) -> None:
        rng = random.Random(2207)
        for _ in range(100):
            account = Account(Mock(), {"budget": 100}, "2026-11-23")
            quotes = {}
            for symbol in ("A", "B"):
                quantity, size = rng.randint(1, 10), rng.randint(1, 15)
                price = rng.choice((0.001, 0.01, 11.12345))
                account.positions[symbol] = Position(
                    quantity, Decimal(10), {"stop": 1, "target": 2, "flat_by": "close"}, 1
                )
                quotes[symbol] = Quote(3, 3, 3, price, size, price + 1, 20)
            before = copy.deepcopy(account.positions)
            result = account.summary(quotes, 3)
            self.assertEqual(account.positions, before)
            interval = result["closing_liquidation_range"]
            if interval["reason"]:
                self.assertEqual(interval["reason"], "net_proceeds_inverted")
                self.assertIsNone(interval["low"])
                continue
            low, high = (Decimal(interval[key]) for key in ("low", "high"))
            self.assertLessEqual(low, high)
            if result["liquidation_equity_usd"] is not None:
                point = Decimal(result["liquidation_equity_usd"])
                self.assertLessEqual(low, point)
                self.assertLessEqual(point, high)

    def test_kr_depth_depletion_and_bounds_do_not_modify_the_book(self) -> None:
        rng = random.Random(117)
        at = "2026-11-23T06:20:00+00:00"
        for _ in range(100):
            context = ExecutionContext("quotes", dict(KR_FEES), market=KR)
            account = ExecutionBook(
                KR_CONFIG.copy(), "KR", "actual", context=context, initial_equity=100_000
            )
            account.positions[1] = KRPosition(rng.randint(1, 15), 1000, 0)
            snapshot = {
                "timestamp": at,
                "currency": "KRW",
                "asks": [{"price": 1001, "volume": 3}],
                "bids": [{"price": 1000, "volume": 6}, {"price": 999, "volume": rng.randint(1, 9)}],
            }
            context.frame = {"at": at, "orderbooks": {1: snapshot}}
            state, _ = account._depth(1, "SELL", snapshot, at, None)
            account.liquidity[1] = {"SELL": (state[0], {1000: (6, rng.randint(0, 6))}, state[2])}
            state_before = pickle.dumps(account)
            match = account._execution(
                1, "SELL", int(account.positions[1].quantity), 1000, record_failure=False
            )
            point = (
                None
                if match is None
                else (
                    account.cash
                    + (account.positions[1].quantity * match[0] - match[1]["total_krw"])
                )
            )
            interval = account.closing_range(point)
            assert interval is not None
            self.assertEqual(state_before, pickle.dumps(account))
            self.assertIsNone(interval["reason"])
            self.assertLessEqual(interval["low"], interval["high"])
            if point is not None:
                self.assertAlmostEqual(interval["low"], point)
                self.assertLessEqual(point, interval["high"])
            self.assertEqual(interval["positions"]["1"]["best_bid"], 1000)

    def test_kr_multiple_positions_only_use_available_depth(self) -> None:
        at = "2026-11-23T06:20:00+00:00"
        context = ExecutionContext("quotes", dict(KR_FEES), market=KR)
        account = ExecutionBook(KR_CONFIG.copy(), "KR", "actual", context=context)
        account.positions = {1: KRPosition(5, 1000, 0), 2: KRPosition(1, 999, 0)}
        quote = {
            "timestamp": at,
            "currency": "KRW",
            "asks": [{"price": 1001, "volume": 5}],
            "bids": [{"price": 1000, "volume": 2}],
        }
        context.frame = {"at": at, "orderbooks": {1: quote, 2: quote}}
        interval = account.closing_range(None)
        assert interval is not None
        self.assertAlmostEqual(interval["low"], account.cash + 3000 * (1 - 0.00215))
        self.assertAlmostEqual(interval["high"], account.cash + 6000 * (1 - 0.00215))
        self.assertEqual(interval["positions"]["1"]["unfilled"], 3)
        self.assertEqual(interval["positions"]["2"]["unfilled"], 0)

    def test_zero_and_one_sided_decision_boundaries(self) -> None:
        for interval, expected in (
            ((-5, -1), "revise"),
            ((-1, 0), "revise"),
            ((0, 1), "hold_for_new_hypothesis"),
            ((-1, 1), "hold_for_new_hypothesis"),
            ((0, None), "hold_for_new_hypothesis"),
            ((1, None), "retest"),
            ((1, 2), "retest"),
        ):
            with self.subTest(interval=interval):
                result = decide(
                    None,
                    None,
                    complete=True,
                    traded=True,
                    candidate_range=interval,
                    incumbent_range=(-2, 1),
                )
                self.assertEqual(result["decision"], expected)
                self.assertIsNone(result["candidate_minus_incumbent_pct"])
        for candidate, action in ((1, "hold_for_new_hypothesis"), (-1, "revise")):
            self.assertEqual(
                decide(None, candidate, complete=True, traded=True)["decision"], action
            )

    def test_us_range_prevents_a_profitable_legacy_point_from_scheduling(self) -> None:
        a, b = US_ACCOUNTS
        incumbent = {
            "seed_usd": "100",
            "net_pnl_usd": "0",
            "liquidation_equity_usd": "100",
            "multi_fill_positions": 0,
            "retest_fill_eligible": True,
            "positions": {},
        }
        candidate = {
            **incumbent,
            "liquidation_equity_usd": "109.87",
            "net_pnl_usd": "9.87",
            "counts": {"entry_confirmation:filled": 2, "exit_confirmation:filled": 2},
            "positions": {"ABC": {"quantity": 4}},
            "closing_liquidation_range": {
                "low": "65.924",
                "high": "109.87",
                "point_eligible": False,
            },
        }
        report = {
            "state": "closed",
            "comparison_quality": "observed",
            "accounts": {a: incumbent, b: candidate},
        }
        result = evaluate("US", report, True)
        self.assertEqual(result["candidate_return_range_pct"], (-34.076, 9.87))
        self.assertEqual(result["decision"], "hold_for_new_hypothesis")
        for row in (candidate, incumbent):
            row["multi_fill_positions"] = 1
            row["retest_fill_eligible"] = False
            candidate["closing_liquidation_range"] = {
                "low": "101",
                "high": "109.87",
                "point_eligible": False,
            }
            self.assertEqual(evaluate("US", report, True)["decision"], "hold_for_new_hypothesis")
            row["multi_fill_positions"] = 0
            row["retest_fill_eligible"] = True
        self.assertEqual(evaluate("US", report, True)["decision"], "retest")
        candidate.pop("multi_fill_positions")
        self.assertEqual(evaluate("US", report, True)["decision"], "hold_for_new_hypothesis")

    def test_kr_unavailable_bid_does_not_supply_an_upper_price(self) -> None:
        account = ExecutionBook(
            KR_CONFIG.copy(),
            "KR",
            "actual",
            context=ExecutionContext("quotes", dict(KR_FEES), market=KR),
        )
        account.positions[1] = KRPosition(2, 1000, 0)
        at = "2026-11-23T06:20:00+00:00"
        snapshot = {"timestamp": at, "currency": "KRW", "asks": [{"price": 1000, "volume": 2}]}
        extra: dict[str, Any]
        for extra in (
            {},
            {"bids": []},
            {"bids": [{"price": 1001, "volume": 2}]},
            {"bids": [{"volume": 2}]},
            {"timestamp": "2026-11-23T06:00:00+00:00", "bids": [{"price": 1000, "volume": 2}]},
        ):
            account.context.frame = {"at": at, "orderbooks": {1: {**snapshot, **extra}}}
            result = account.closing_range(None)
            assert result is not None
            self.assertEqual(result["low"], account.cash)
            self.assertIsNone(result["high"])
            self.assertEqual(result["positions"]["1"]["unfilled"], 2)
        account.positions.clear()
        result = account.closing_range(account.cash)
        assert result is not None
        self.assertEqual((result["low"], result["high"]), (account.cash, account.cash))

    def test_rejected_books_supersede_only_the_decision_mark(self) -> None:
        for reason in ("empty", "crossed", "malformed", "stale"):
            with self.subTest(reason=reason):
                opened = us_fixture.OPEN
                comp = Comparison(
                    Mock(),
                    {
                        "config": {"budget": 1000},
                        "day": "2026-10-19",
                        "start": iso(opened),
                        "end": iso(opened + 1000),
                        "entry_cutoff": iso(opened + 800),
                        "created_at": iso(opened),
                    },
                    Path("unused"),
                    None,
                )
                at = opened + 100
                comp.process(
                    {
                        "kind": "book",
                        "at": iso(at),
                        "payload": us_fixture.UpstreamPaperTests.book(at, at),
                    }
                )
                account = comp.accounts[PROFILES[0]]
                account.positions["TSLA"] = Position(
                    1, Decimal(364), {"stop": 10, "target": 1000, "flat_by": "15:55"}, opened
                )
                original = comp.summary()["accounts"][PROFILES[0]]
                next_at = at + 1
                payload = us_fixture.UpstreamPaperTests.book(next_at, next_at)
                if reason == "empty":
                    payload[1]["bids"] = []
                elif reason == "crossed":
                    payload[1]["bids"][0]["price"] = "500"
                elif reason == "malformed":
                    payload[1]["bids"][0].pop("volume")
                else:
                    payload[1]["timestamp"] = iso(at - 90)
                result = comp.process({"kind": "book", "at": iso(next_at), "payload": payload})
                self.assertEqual(result["public"]["status"], "rejected")
                self.assertFalse(any(result["accounts"].values()))
                summary = comp.summary()["accounts"][PROFILES[0]]
                self.assertEqual(
                    summary["liquidation_equity_usd"], original["liquidation_equity_usd"]
                )
                interval = summary["closing_liquidation_range"]
                self.assertIsNone(interval["high"])
                self.assertFalse(interval["point_eligible"])
                self.assertEqual(interval["low"], summary["cash_usd"])
                self.assertEqual(interval["ineligible_quote"], reason != "empty")
