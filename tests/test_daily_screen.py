"""Synthetic next-open and accounting checks for the fixed daily ETF screen."""

import itertools
import unittest
from datetime import date, timedelta

from tools.daily_screen import (
    COMMISSION,
    SECTORS,
    SYMBOLS,
    Bars,
    month,
    rebalance,
    sector_target,
    simulate,
)


def fixture() -> tuple[Bars, list[date]]:
    first = date(2019, 1, 1)
    dates = [first + timedelta(days=i) for i in range(600)]
    dates = [day for day in dates if day.weekday() < 5]
    return {s: {d: (100.0, 100.0) for d in dates} for s in SYMBOLS}, dates


class DailyScreenTests(unittest.TestCase):
    def test_fractional_fee_and_switch_without_borrowing(self) -> None:
        bars, dates = fixture()
        pos, cash, n, fee = rebalance({}, 10, {"SPY": 1}, bars, dates[0])
        self.assertAlmostEqual(pos["SPY"], 10 / (100 * (1 + COMMISSION)))
        self.assertGreaterEqual(cash, 0)
        self.assertAlmostEqual(fee, 10 - pos["SPY"] * 100)
        self.assertEqual(n, 1)
        new, cash, n, fee = rebalance(pos, cash, {"BIL": 1}, bars, dates[1])
        self.assertEqual(n, 2)
        self.assertGreaterEqual(cash, 0)
        self.assertAlmostEqual(fee, (pos["SPY"] + new["BIL"]) * 100 * COMMISSION)
        self.assertAlmostEqual(new["BIL"] * 100 + fee + cash, pos["SPY"] * 100)

    def test_trend_uses_completed_close_then_next_open(self) -> None:
        bars, _ = fixture()
        baseline = simulate(bars, 1000, 0.005)
        trend = baseline["trend"]
        self.assertEqual(trend[0].fx, 5)
        self.assertEqual(sum(row.fx for row in trend[1:]), 0)
        signal, fill = trend[5].day, trend[6].day
        bars["SPY"][signal] = 100, 110
        bars["SPY"][fill] = 200, 240
        changed = simulate(bars, 1000, 0.005)
        self.assertEqual(changed["trend"][:6], trend[:6])
        filled = changed["trend"][6]
        self.assertEqual(filled.trades, 2)
        self.assertAlmostEqual(
            filled.after, filled.before * (1 - COMMISSION) / (1 + COMMISSION) * 240 / 200
        )

    def test_month_end_uses_skipped_month_and_13_month_gate(self) -> None:
        bars, dates = fixture()
        ends = {month(d): d for d in dates}
        day = ends[month(date(2020, 6, 1))]
        prior = ends[month(day) - 1]
        for s in SECTORS:
            bars[s][prior] = 90, 90
        bars["XLB"][prior] = 120, 120
        bars["XLE"][day] = 999, 999
        bars["XLC"] = {d: (100, 100) for d in dates if d >= date(2019, 6, 1)}
        bars["XLC"][prior] = 200, 200
        self.assertEqual(sector_target(bars, ends, day), {"XLB": 0.5, "BIL": 0.5})
        july = ends[month(day) + 1]
        bars["XLC"][day] = 2000, 2000
        self.assertEqual(sector_target(bars, ends, july), {"XLC": 0.5, "XLE": 0.5})
        bars["XLB"][prior] = 90, 90
        self.assertEqual(sector_target(bars, ends, day), {"BIL": 1.0})

    def test_monthly_rebalancing_has_no_intra_month_trades(self) -> None:
        bars, dates = fixture()
        for i, d in enumerate(dates):
            bars["XLB"][d] = (100 + i, 100 + i)
        rows = simulate(bars, 100, 0)["sector"]
        self.assertTrue(any(row.trades for row in rows[1:]))
        for prev, today in itertools.pairwise(rows):
            if month(prev.day) == month(today.day):
                self.assertEqual(today.trades, 0)
