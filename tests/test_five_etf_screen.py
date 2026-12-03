import math
import unittest
from datetime import date, timedelta
from statistics import stdev

from tools.five_etf_screen import allocation, simulate


class FiveETFTests(unittest.TestCase):
    def setUp(self) -> None:
        self.days = [date(2001, 1, 1) + timedelta(days=i) for i in range(205)]
        self.bars = {s: {d: (100.0, 100.0) for d in self.days} for s in ("SPY", "BIL")}
        self.lows = dict.fromkeys(self.days, 99.0)

    def test_month_end_next_open(self) -> None:
        days = self.days
        self.bars["SPY"][days[199]] = (100.0, 101.0)
        self.bars["SPY"][days[200]] = (200.0, 200.0)
        self.assertIsNone(
            allocation("H1", self.bars, days, self.lows, 198, days[180:190], False, 10)
        )
        row = simulate(
            "H1", self.bars, days, self.lows, days[190:200], days[199], days[200], False, 0.0, 0, 10
        )
        self.assertAlmostEqual(row["total"], -0.005)
        self.assertAlmostEqual(row["equity"], 0.5)
        mix = simulate(
            "mix",
            self.bars,
            days,
            self.lows,
            [],
            days[199],
            days[200],
            False,
            0.0,
            0,
            10,
            row["equity"],
        )
        self.assertGreater(mix["total"], 0.0)

    def test_cash_before_bill_inception(self) -> None:
        self.bars["BIL"] = {self.days[-1]: (100.0, 100.0)}
        for weight in (0.0, 0.5, 1.0):
            result = simulate(
                "mix",
                self.bars,
                self.days,
                self.lows,
                [],
                self.days[0],
                self.days[-2],
                False,
                0.0,
                0,
                10,
                weight,
            )
            self.assertAlmostEqual(result["total"], -0.005)
            self.assertAlmostEqual(result["equity"], weight)

    def test_volatility(self) -> None:
        for i in range(21):
            self.bars["SPY"][self.days[i]] = (100.0, 100.0 + 10 * (i % 2))
        result = allocation("H4", self.bars, self.days, self.lows, 20, [self.days[20]], False, 10)
        self.assertIsNotNone(result)
        assert result is not None
        self.assertAlmostEqual(
            result["SPY"], 0.12 / (stdev([0.1, -10 / 110] * 10) * math.sqrt(252))
        )

    def test_pullback_and_exit(self) -> None:
        for d in self.days[194:199]:
            self.bars["SPY"][d] = (120.0, 120.0)
            self.lows[d] = 119.0
        self.bars["SPY"][self.days[199]] = (110.0, 110.0)
        self.bars["SPY"][self.days[200]] = (130.0, 130.0)
        self.assertEqual(
            allocation("H5", self.bars, self.days, self.lows, 199, [], False, 10), {"SPY": 1}
        )
        self.assertEqual(
            allocation("H5", self.bars, self.days, self.lows, 200, [], True, 10), {"BIL": 1}
        )
