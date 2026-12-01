"""Closing range regression tests for paired paper accounts."""

import pickle
import random
import unittest
from typing import Any

from tools.live_execution import KR_FEES, ExecutionBook, ExecutionContext
from tools.live_execution import Position as KRPosition
from tools.paper_market import KR
from tools.strategy_review_cycle import decide

KR_CONFIG = {"id": 0, "leverage": 1, "cooldown": 0, "sizing": "equal"}


class ClosingRangeTests(unittest.TestCase):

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
