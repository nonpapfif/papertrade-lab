import contextlib
import hashlib
import io
import json
import random
import tempfile
import unittest
from collections.abc import Sequence
from datetime import date, datetime, timedelta
from pathlib import Path

from tools import adaptive_intraday_screen as a
from tools.intraday_minute_screen import NY

NO_COST = a.Costs(spread=0.0, adverse=0.0)


def session(day: date, close_hour: int = 16) -> tuple[datetime, datetime]:
    opening = datetime(day.year, day.month, day.day, 9, 30, tzinfo=NY)
    return opening, opening.replace(hour=close_hour, minute=0)


def make_bars(
    sess: tuple[datetime, datetime],
    open_: float,
    p935: float,
    p945: float,
    p1000: float,
    p1200: float,
    exit_: float,
    close: float,
) -> a.Bars:
    """Bars where each named stamp opens and closes at the given level."""
    at = a.stamps(*sess)
    bars: a.Bars = {at["open"]: (open_, open_), at["close"]: (close, close)}
    for key, price in (("p935", p935), ("p945", p945), ("p1000", p1000), ("p1200", p1200)):
        for step in (0, 1, 2):
            bars[at[key] + step * a.MINUTE] = (price, price)
    bars[at["exit"]] = bars[at["exit"] + a.MINUTE] = (exit_, exit_)
    return bars


DAY = date(2024, 3, 5)
PREVIOUS = session(date(2024, 3, 4))


class RuleTests(unittest.TestCase):
    def check(
        self, rule: str, bars: a.Bars, prior: tuple[float, float] | None = None
    ) -> float | None:
        return a.day_trade(rule, bars, session(DAY), prior, NO_COST)

    def test_r1_and_r2_use_the_ten_oclock_price(self) -> None:
        up = make_bars(session(DAY), 100, 100, 100, 100.5, 100, 102, 103)
        down = make_bars(session(DAY), 100, 100, 100, 99.7, 100, 102, 103)
        flat = make_bars(session(DAY), 100, 100, 100, 100.0, 100, 102, 103)
        self.assertAlmostEqual(self.check("R1", up) or 0, 102 / 100.5 - 1)
        self.assertIsNone(self.check("R1", flat))
        self.assertIsNone(self.check("R2", up))
        self.assertAlmostEqual(self.check("R2", down) or 0, 102 / 99.7 - 1)
        near = make_bars(session(DAY), 100, 100, 100, 99.71, 100, 102, 103)
        self.assertIsNone(self.check("R2", near))

    def test_r3_gap_down_and_r6_after_a_down_day_need_the_prior_session(self) -> None:
        bars = make_bars(session(DAY), 99.4, 99.5, 100, 100, 100, 101, 103)
        self.assertAlmostEqual(self.check("R3", bars, (100.0, 100.0)) or 0, 101 / 99.5 - 1)
        self.assertIsNone(self.check("R3", bars, (100.0, 99.8)))
        self.assertIsNone(self.check("R3", bars, None))
        self.assertIsNotNone(self.check("R6", bars, (100.0, 98.9)))
        self.assertIsNone(self.check("R6", bars, (100.0, 99.1)))
        self.assertIsNone(self.check("R6", bars, None))

    def test_r4_gap_up_needs_price_above_the_open_at_0945(self) -> None:
        up = make_bars(session(DAY), 100.6, 100.6, 100.8, 100.7, 100, 102, 103)
        weak = make_bars(session(DAY), 100.6, 100.6, 100.5, 100.7, 100, 102, 103)
        self.assertAlmostEqual(self.check("R4", up, (100.0, 100.0)) or 0, 102 / 100.8 - 1)
        self.assertIsNone(self.check("R4", weak, (100.0, 100.0)))
        self.assertIsNone(self.check("R4", up, (100.0, 100.2)))

    def test_r5_needs_noon_above_both_the_open_and_ten_oclock(self) -> None:
        up = make_bars(session(DAY), 100, 100, 100, 100.5, 101, 102, 103)
        self.assertAlmostEqual(self.check("R5", up) or 0, 102 / 101 - 1)
        below_ten = make_bars(session(DAY), 100, 100, 100, 101.5, 101, 102, 103)
        self.assertIsNone(self.check("R5", below_ten))
        below_open = make_bars(session(DAY), 102, 100, 100, 100.5, 101, 102, 103)
        self.assertIsNone(self.check("R5", below_open))

    def test_entry_and_exit_fill_at_the_mean_of_two_opens_and_costs(self) -> None:
        sess = session(DAY)
        bars = make_bars(sess, 100, 100, 100, 100.5, 100, 102, 103)
        at = a.stamps(*sess)
        bars[at["p1000"] + a.MINUTE] = (100.0, 100.0)
        bars[at["p1000"] + 2 * a.MINUTE] = (101.0, 101.0)
        bars[at["exit"]] = (110.0, 110.0)
        bars[at["exit"] + a.MINUTE] = (112.0, 112.0)
        got = a.day_trade("R1", bars, sess, None, a.BASE)
        side = 0.0002 / 2
        self.assertAlmostEqual(got or 0, 111 * (1 - side) / (100.5 * (1 + side)) - 1)
        stress = a.day_trade("R1", bars, sess, None, a.STRESS)
        side = 0.0005 / 2 + 0.0002
        self.assertAlmostEqual(stress or 0, 111 * (1 - side) / (100.5 * (1 + side)) - 1)

    def test_missing_bars_and_early_close_give_no_trade(self) -> None:
        sess = session(DAY)
        bars = make_bars(sess, 100, 100, 100, 100.5, 100, 102, 103)
        del bars[a.stamps(*sess)["p1000"] + a.MINUTE]
        self.assertIsNone(a.day_trade("R1", bars, sess, None, NO_COST))
        early = session(DAY, close_hour=13)
        noon = make_bars(early, 100, 100, 100, 100.5, 101, 102, 103)
        self.assertIsNone(a.day_trade("R5", noon, early, None, NO_COST))
        self.assertIsNotNone(a.day_trade("R1", noon, early, None, NO_COST))

    def test_signal_ignores_bars_after_the_entry(self) -> None:
        sess = session(DAY)
        bars = make_bars(sess, 100, 100, 100, 100.5, 100, 102, 103)
        at = a.stamps(*sess)
        before = a.signal_entry("R1", bars, at, None)
        bars[at["exit"]] = (1.0, 1.0)
        bars[at["close"]] = (1.0, 1.0)
        self.assertEqual(a.signal_entry("R1", bars, at, None), before)


def table_of(
    values: dict[tuple[str, str], list[float | None]],
) -> dict[tuple[str, str], list[float | None]]:
    size = len(next(iter(values.values())))
    return {pair: values.get(pair, [None] * size) for pair in a.PAIRS}


class SelectionTests(unittest.TestCase):
    def test_selection_uses_only_past_sessions(self) -> None:
        rng = random.Random(7)
        series = {p: [rng.choice([None, 0.002, -0.001]) for _ in range(120)] for p in a.PAIRS}
        original = {p: list(v) for p, v in series.items()}
        table = table_of(series)
        before = {i: a.trailing(table, i) for i in range(70, 100)}
        for pair in a.PAIRS:
            for index in range(100, 120):
                table[pair][index] = -0.5
        for index in range(70, 100):
            self.assertEqual(a.trailing(table, index), before[index])
        table[a.PAIRS[0]][99] = 123.0
        self.assertEqual(a.trailing(table, 99), before[99])
        self.assertNotEqual(a.trailing(table, 100), a.trailing(table_of(original), 100))

    def test_window_minimum_trades_and_positive_mean(self) -> None:
        pair = ("R1", "SPY")
        seven = [0.01] * 7 + [None] * 5
        self.assertEqual(a.trailing(table_of({pair: seven}), 12), {})
        eight = [0.01] * 8 + [None] * 4
        self.assertEqual(a.trailing(table_of({pair: eight}), 12), {pair: 0.01})
        zero = [0.01, -0.01] * 4 + [None] * 4
        self.assertEqual(a.trailing(table_of({pair: zero}), 12), {})
        old = [0.01] * 8 + [None] * 60
        self.assertEqual(a.trailing(table_of({pair: old}), 61), {})
        self.assertEqual(a.trailing(table_of({pair: old}), 60), {pair: 0.01})

    def test_pick_takes_the_best_signalling_enabled_pair(self) -> None:
        enabled = {("R1", "SPY"): 0.001, ("R2", "QQQ"): 0.003, ("R5", "SPY"): 0.002}
        today: dict[tuple[str, str], float | None] = {p: None for p in a.PAIRS}
        self.assertIsNone(a.pick(enabled, today))
        today[("R1", "SPY")] = 0.01
        today[("R5", "SPY")] = 0.0
        today[("R3", "SPY")] = 0.5
        self.assertEqual(a.pick(enabled, today), ("R5", "SPY"))
        today[("R2", "QQQ")] = -0.01
        self.assertEqual(a.pick(enabled, today), ("R2", "QQQ"))


def sessions_of(count: int) -> list[tuple[datetime, datetime]]:
    start = date(2024, 1, 1)
    out: list[tuple[datetime, datetime]] = []
    while len(out) < count:
        if start.weekday() < 5:
            out.append(session(start))
        start += timedelta(days=1)
    return out


class KillSwitchTests(unittest.TestCase):
    def warm(self, tail: Sequence[float | None]) -> dict[tuple[str, str], list[float | None]]:
        return table_of({("R1", "SPY"): [0.01, *([0.01] * 9), *tail]})

    def test_drawdown_of_five_percent_stops_trading_for_five_sessions(self) -> None:
        table = self.warm([0.03, -0.03, 0.01, -0.02, -0.02] + [0.02] * 12)
        result = a.run(sessions_of(27), table, 10, 26)
        days = [t[0] for t in result.trades]
        self.assertEqual(len(result.killed), 5)
        self.assertEqual(result.killed[0], sessions_of(27)[15][0].date())
        self.assertFalse(set(result.killed) & set(days))
        wealth = 1.03 * 0.97 * 1.01 * 0.98 * 0.98
        self.assertAlmostEqual(result.equity[4], wealth)
        self.assertAlmostEqual(result.equity[5], wealth)
        self.assertAlmostEqual(result.equity[9], wealth)
        self.assertAlmostEqual(result.equity[10], wealth * 1.02)

    def test_peak_resets_when_trading_resumes(self) -> None:
        table = self.warm([0.05, -0.051] + [0.0001] * 5 + [0.01] * 3 + [-0.04] + [0.001] * 5)
        result = a.run(sessions_of(26), table, 10, 25)
        self.assertEqual(len(result.killed), 5)

    def test_four_losing_trades_in_a_row_stop_trading_for_five_sessions(self) -> None:
        table = self.warm([-0.001] * 4 + [0.02] * 10)
        result = a.run(sessions_of(24), table, 10, 23)
        self.assertEqual([t[3] < 0 for t in result.trades[:4]], [True] * 4)
        self.assertEqual(len(result.killed), 5)
        self.assertEqual(result.trades[4][0], sessions_of(24)[19][0].date())

    def test_a_win_resets_the_losing_streak(self) -> None:
        table = self.warm([-0.001, -0.001, -0.001, 0.002, -0.001, -0.001, -0.001, 0.002])
        result = a.run(sessions_of(18), table, 10, 17)
        self.assertEqual(result.killed, [])

    def test_cash_days_and_summary(self) -> None:
        table = self.warm([None, 0.01, None, -0.005, 0.0])
        result = a.run(sessions_of(15), table, 10, 14)
        summary = a.summarize(result)
        self.assertEqual(summary["trades"], 3)
        self.assertEqual(summary["days_in_cash"], 2)
        self.assertAlmostEqual(summary["return_ex_fx"], 1.01 * 0.995 - 1)
        self.assertAlmostEqual(summary["return_after_fx"], 1.01 * 0.995 * 0.995 - 1)
        self.assertAlmostEqual(summary["hit_rate"], 1 / 3)
        report = a.enabled_report(result)
        self.assertEqual(report["days_with_no_enabled_pair"], 0)
        self.assertEqual(report["share_of_days_enabled"]["R1-SPY"], 1.0)

    def test_splits_and_buy_and_hold(self) -> None:
        sess = [
            session(date(2021, 11, 30)),
            session(date(2021, 12, 1)),
            session(date(2024, 5, 31)),
            session(date(2024, 6, 3)),
        ]
        self.assertEqual(a.split_range(sess, "design"), (1, 2))
        self.assertEqual(a.split_range(sess, "holdout"), (3, 3))
        bars: a.Bars = {}
        for s, (o, c) in zip(sess, [(100, 100), (100, 101), (110, 120), (121, 122)], strict=True):
            at = a.stamps(*s)
            bars[at["open"]], bars[at["close"]] = (o, o), (c, c)
        got = a.buy_and_hold(sess, bars, 1, 2, a.BASE)
        self.assertAlmostEqual(got["return_ex_fx"], 120 * (1 - 0.0001) / (100 * 1.0001) - 1)
        self.assertAlmostEqual(got["return_after_fx"], (1 + got["return_ex_fx"]) * 0.995 - 1)


class LoaderTests(unittest.TestCase):
    def test_loader_reads_the_minute_dataset_layout(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)

            def put(name: str, value: object) -> dict[str, str]:
                raw = json.dumps(value).encode()
                (root / name).write_bytes(raw)
                return {"file": name, "sha256": hashlib.sha256(raw).hexdigest()}

            days = [date(2024, 3, 4), date(2024, 3, 5)]
            cals = []
            for index in (1, 0):
                opening, close = session(days[index])
                cal = {
                    "today": {
                        "date": days[index].isoformat(),
                        "regularMarket": {
                            "startTime": opening.isoformat(),
                            "endTime": close.isoformat(),
                        },
                    },
                    "previousBusinessDay": {"date": (days[index] - timedelta(days=1)).isoformat()},
                }
                cals.append(put(f"cal-{days[index]}.json", cal))
            pages = {}
            for symbol in a.SYMBOLS:
                candles = []
                for day in reversed(days):
                    sess = session(day)
                    for stamp in sorted(a.needed_times(*sess), reverse=True):
                        candles.append(
                            {
                                "timestamp": stamp.isoformat(),
                                "openPrice": "10",
                                "closePrice": "11",
                                "currency": "USD",
                            }
                        )
                item = put(f"{symbol}-1.json", {"candles": candles})
                item["before"] = session(days[-1])[1].isoformat()
                pages[symbol] = [item]
            manifest = {
                "complete": True,
                "adjusted": True,
                "interval": "1m",
                "symbols": ["SPY", "QQQ"],
                "end": days[-1].isoformat(),
                "calendars": cals,
                "pages": pages,
            }
            (root / "manifest.json").write_text(json.dumps(manifest))
            sessions, data = a.load_minutes(root)
            self.assertEqual([s[0].date() for s in sessions], days)
            self.assertEqual(data["SPY"][a.stamps(*sessions[0])["open"]], (10.0, 11.0))
            self.assertEqual(len(data["QQQ"]), 2 * len(a.needed_times(*sessions[0])))

    def test_holdout_runs_once(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder) / "holdout.json"
            sess = [session(date(2024, 6, 3) + timedelta(days=i)) for i in range(130)]
            data: dict[str, a.Bars] = {s: {} for s in a.SYMBOLS}
            data["SPY"][a.stamps(*sess[0])["open"]] = (10.0, 10.0)
            data["SPY"][a.stamps(*sess[-1])["close"]] = (11.0, 11.0)
            calls = []

            def loader(_path: Path) -> tuple[list[tuple[datetime, datetime]], dict[str, a.Bars]]:
                calls.append(1)
                return sess, data

            with contextlib.redirect_stdout(io.StringIO()):
                a.main([folder, "--split", "holdout", "--out", str(out)], loader)
            self.assertEqual(len(calls), 1)
            with self.assertRaises(SystemExit):
                a.main([folder, "--split", "holdout", "--out", str(out)], loader)
            self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
