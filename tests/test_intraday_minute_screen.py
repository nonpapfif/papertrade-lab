import unittest
from datetime import datetime, timedelta

from tools.intraday_minute_screen import NY, required_times, summarize, trade, trade_return


class MinuteTests(unittest.TestCase):
    def test_end_stamps_and_execution_open(self) -> None:
        opening = datetime(2026, 7, 1, 9, 30, tzinfo=NY)
        session = opening, opening.replace(hour=16, minute=0)
        times = required_times(session)
        self.assertEqual(
            [t.strftime("%H:%M") for t in times], ["09:31", "10:00", "10:01", "14:56", "16:00"]
        )
        bars = dict(
            zip(
                times,
                [(99.0, 120.0), (80.0, 100.0), (105.0, 1.0), (110.0, 1.0), (1.0, 1.0)],
                strict=True,
            )
        )
        self.assertAlmostEqual(
            trade(bars, session, 0.0002) or 0.0, 110 * 0.9999 * 0.999 / (105 * 1.0001 * 1.001) - 1
        )
        bars[times[2]] = (105.0, 9999.0)
        self.assertEqual(trade(bars, session, 0.0002), trade_return(105, 110, 0.0002))
        bars[times[1]] = (80.0, 99.0)
        self.assertIsNone(trade(bars, session, 0.0002))

    def test_early_close_and_flat_days(self) -> None:
        opening = datetime(2026, 11, 27, 9, 30, tzinfo=NY)
        session = opening, opening.replace(hour=13, minute=0)
        self.assertEqual(required_times(session)[3].strftime("%H:%M"), "11:56")
        rows = [(opening.date(), None), ((opening + timedelta(days=3)).date(), -0.01)]
        result = summarize(rows, True)
        self.assertEqual(result["sessions"], 2)
        self.assertEqual(result["trades"], 1)
        self.assertEqual(result["average"], -0.01)
        self.assertEqual(result["hit_rate"], 0.0)
        self.assertAlmostEqual(result["return"] or 0.0, 0.995 * 0.99 - 1)
