import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any

from tools import kr_flow_screen as kr
from tools.kr_flow_screen import Costs, Market, Row

BIG = 400_000_000_000
NO_COSTS = Costs(commission=0.0, tax=0.0, slippage=0.0)


def code(n: int) -> str:
    return f"{100000 + 10 * n:06d}"


def flat_row(price: float = 100.0, volume: float = 1000.0, cap: float = BIG) -> Row:
    return Row(price, price, price, price, volume, cap, 0.0, 0.0)


def build(days: int, tickers: int = 1) -> Market:
    sessions = [f"2016{1 + d // 28:02d}{1 + d % 28:02d}" for d in range(days)]
    names = [code(n) for n in range(tickers)]
    rows: dict[str, list[Row | None]] = {t: [flat_row() for _ in sessions] for t in names}
    return Market(sessions, rows, [frozenset(names)] * days, [flat_row() for _ in sessions])


def trigger(market: Market, ticker: str, day: int, flow: float = 10.0) -> None:
    """Make ticker pass every C1 filter after the close of the given day."""
    series = market.rows[ticker]
    series[day] = Row(100.0, 130.0, 100.0, 130.0, 5000.0, BIG, flow, 0.0)


def edit(series: list[Row | None], day: int, **changes: float) -> None:
    row = series[day]
    assert row is not None
    series[day] = row._replace(**changes)


class SignalTests(unittest.TestCase):
    def test_needs_all_filters_and_ranks_by_score(self) -> None:
        market = build(30, 3)
        for n, flow in enumerate((5.0, 9.0, 7.0)):
            trigger(market, code(n), 25, flow)
        self.assertEqual([t for t, _ in kr.signals(market, 25)], [code(1), code(2), code(0)])

    def test_flow_score_sums_five_days_including_today(self) -> None:
        market = build(30, 1)
        series = market.rows[code(0)]
        for day in range(21, 26):
            series[day] = Row(100.0, 100.0, 100.0, 100.0, 1000.0, BIG, 1.0, 2.0)
        trigger(market, code(0), 25, 1.0)
        edit(series, 25, inst=2.0)
        score = kr.signals(market, 25)[0][1]
        self.assertEqual(score, 4 * 3.0 + 3.0)

    def test_volume_average_excludes_today(self) -> None:
        market = build(30, 1)
        trigger(market, code(0), 25)
        series = market.rows[code(0)]
        edit(series, 25, volume=1500.0)
        self.assertEqual(len(kr.signals(market, 25)), 1)
        edit(series, 25, volume=1499.0)
        self.assertEqual(kr.signals(market, 25), [])
        for day in range(20, 25):
            series[day] = flat_row(volume=2000.0)
        edit(series, 25, volume=2900.0)
        self.assertEqual(kr.signals(market, 25), [])
        edit(series, 25, volume=3000.0)
        self.assertEqual(len(kr.signals(market, 25)), 1)

    def test_close_must_be_above_the_twenty_day_average(self) -> None:
        market = build(30, 1)
        trigger(market, code(0), 25)
        series = market.rows[code(0)]
        for day in range(6, 25):
            series[day] = flat_row(price=1000.0)
        self.assertEqual(kr.signals(market, 25), [])

    def test_top_thirty_is_cut_before_the_filters(self) -> None:
        market = build(30, 35)
        for n in range(35):
            series = market.rows[code(n)]
            series[25] = Row(100.0, 100.0, 100.0, 100.0, 1000.0, BIG, 100.0 - n, 0.0)
        trigger(market, code(34), 25, 1.0)
        self.assertEqual(kr.signals(market, 25), [])
        trigger(market, code(29), 25, 71.0)
        self.assertEqual([t for t, _ in kr.signals(market, 25)], [code(29)])

    def test_at_most_five_are_returned_in_score_order(self) -> None:
        market = build(30, 8)
        for n in range(8):
            trigger(market, code(n), 25, float(n + 1))
        picks = [t for t, _ in kr.signals(market, 25)]
        self.assertEqual(picks, [code(n) for n in (7, 6, 5, 4, 3)])

    def test_cap_threshold_is_inclusive_and_preferred_shares_are_excluded(self) -> None:
        market = build(30, 1)
        trigger(market, code(0), 25)
        row = market.rows[code(0)][25]
        assert row is not None
        market.rows[code(0)][25] = row._replace(cap=kr.MIN_CAP)
        self.assertEqual(len(kr.signals(market, 25)), 1)
        market.rows[code(0)][25] = row._replace(cap=kr.MIN_CAP - 1)
        self.assertEqual(kr.signals(market, 25), [])
        market.rows[code(0)][25] = row
        market.rows["005935"] = market.rows.pop(code(0))
        market.listed = [frozenset(["005935"]) for _ in market.sessions]
        self.assertEqual(kr.signals(market, 25), [])

    def test_as_of_universe_keeps_a_name_until_it_is_delisted(self) -> None:
        market = build(40, 2)
        for day in (25, 30):
            trigger(market, code(1), day)
        market.listed = [frozenset([code(0), code(1)] if d <= 27 else [code(0)]) for d in range(40)]
        market.rows[code(1)][28:] = [None] * 12
        self.assertEqual([t for t, _ in kr.signals(market, 25)], [code(1)])
        self.assertEqual(kr.signals(market, 30), [])

    def test_no_look_ahead_in_signals(self) -> None:
        market = build(40, 3)
        trigger(market, code(0), 25)
        before = kr.signals(market, 25)
        for n in range(3):
            for day in range(26, 40):
                market.rows[code(n)][day] = Row(1.0, 1.0, 1.0, 1.0, 1.0, 1.0, -1e9, -1e9)
        self.assertEqual(kr.signals(market, 25), before)


class SimulationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.patch = {
            "HOLD_OPENS": kr.HOLD_OPENS,
        }

    def market_with_signal(self, day: int = 25, days: int = 45) -> Market:
        market = build(days, 1)
        trigger(market, code(0), day)
        return market

    def test_buys_at_the_next_open_and_sells_at_the_sixth_open(self) -> None:
        market = self.market_with_signal()
        rows = market.rows[code(0)]
        for day in range(26, 45):
            rows[day] = Row(100.0 + day, 100.0 + day, 100.0 + day, 100.0 + day, 1000.0, BIG, 0, 0)
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(len(run.trades), 1)
        trade = run.trades[0]
        self.assertEqual(trade.entry, market.sessions[26])
        self.assertEqual(trade.exit, market.sessions[31])
        self.assertAlmostEqual(trade.ret, (100.0 + 31) / (100.0 + 26) - 1)

    def test_whole_shares_and_idle_cash(self) -> None:
        market = self.market_with_signal()
        run = kr.simulate(market, 22, 44, NO_COSTS)
        trade = run.trades[0]
        self.assertEqual(trade.shares, 2000)
        market.rows[code(0)][26] = Row(30000.0, 30000.0, 30000.0, 30000.0, 1000.0, BIG, 0, 0)
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(run.trades[0].shares, 6)

    def test_target_is_free_cash_over_free_slots(self) -> None:
        market = build(45, 2)
        trigger(market, code(0), 25, 2.0)
        trigger(market, code(1), 25, 1.0)
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual({t.shares for t in run.trades}, {2000})

    def test_costs_include_commission_slippage_and_sell_tax(self) -> None:
        market = self.market_with_signal()
        costs = Costs(commission=0.001, tax=0.002, slippage=0.01)
        run = kr.simulate(market, 22, 44, costs)
        buy = 100.0 * 1.01 * 1.001
        sell = 100.0 * 0.99 * (1 - 0.001 - 0.002)
        self.assertAlmostEqual(run.trades[0].ret, sell / buy - 1)

    def test_a_held_name_is_not_added_to_or_rebought_before_exit(self) -> None:
        market = self.market_with_signal()
        for day in (27, 28):
            trigger(market, code(0), day)
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(len(run.trades), 1)

    def test_at_most_five_positions(self) -> None:
        market = build(45, 8)
        for n in range(8):
            trigger(market, code(n), 25, float(n + 1))
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(len(run.trades), 5)

    def test_a_signal_on_the_last_session_is_not_traded(self) -> None:
        market = self.market_with_signal(day=44)
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(run.trades, [])
        self.assertEqual(run.final, kr.CAPITAL)

    def test_missing_entry_open_is_retried_and_recorded(self) -> None:
        market = self.market_with_signal()
        market.rows[code(0)][26] = Row(0.0, 0.0, 0.0, 100.0, 0.0, BIG, 0, 0)
        market.rows[code(0)][27] = None
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(run.trades[0].entry, market.sessions[28])
        self.assertEqual(run.trades[0].exit, market.sessions[33])
        self.assertEqual([e["kind"] for e in run.events], ["buy_failed", "buy_failed"])

    def test_missing_exit_open_is_retried_at_the_next_open(self) -> None:
        market = self.market_with_signal()
        market.rows[code(0)][31] = Row(0.0, 0.0, 0.0, 100.0, 0.0, BIG, 0, 0)
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(run.trades[0].exit, market.sessions[32])
        self.assertEqual([e["kind"] for e in run.events], ["sell_failed"])

    def test_open_position_at_the_end_is_marked_net_of_sell_costs(self) -> None:
        market = self.market_with_signal(day=40)
        costs = Costs(commission=0.0, tax=0.002, slippage=0.0)
        run = kr.simulate(market, 22, 44, costs)
        self.assertEqual(run.open_positions, 1)
        self.assertAlmostEqual(run.final, 800_000 + 200_000 * (1 - 0.002))

    def test_benchmark_buys_the_first_open_and_pays_the_same_costs(self) -> None:
        market = build(30, 1)
        market.bench = [flat_row(price=1000.0 + d) for d in range(30)]
        costs = Costs(commission=0.001, tax=0.002, slippage=0.01)
        run = kr.benchmark(market, 5, 29, costs)
        unit = 1005.0 * 1.01 * 1.001
        shares = int(kr.CAPITAL // unit)
        cash = kr.CAPITAL - shares * unit
        expected = cash + shares * 1029.0 * (1 - 0.01 - 0.001 - 0.002)
        self.assertAlmostEqual(run.final, expected)
        self.assertEqual(len(run.equity), 25)

    def test_stress_lowers_the_result(self) -> None:
        market = self.market_with_signal()
        base = kr.simulate(market, 22, 44, Costs(slippage=0.001))
        stress = kr.simulate(market, 22, 44, Costs(slippage=0.003))
        self.assertLess(stress.final, base.final)


class VariantTests(unittest.TestCase):
    def test_c1_drops_an_unaffordable_pick_without_replacement(self) -> None:
        market = build(45, 2)
        trigger(market, code(0), 25, 2.0)
        trigger(market, code(1), 25, 1.0)
        market.rows[code(0)][26] = flat_row(price=300000.0)
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual([t.ticker for t in run.trades], [code(1)])
        self.assertEqual([e["kind"] for e in run.events], ["unaffordable"])

    def test_c2_skips_an_unaffordable_pick_and_takes_the_next_ranked(self) -> None:
        market = build(45, 7)
        for n in range(7):
            trigger(market, code(n), 25, float(10 - n))
        market.rows[code(0)][26] = flat_row(price=300000.0)
        run = kr.simulate(market, 22, 44, NO_COSTS, kr.VARIANTS["C2"])
        self.assertEqual(sorted(t.ticker for t in run.trades), [code(n) for n in range(1, 6)])
        self.assertEqual([e["kind"] for e in run.events], ["skipped_unaffordable"])
        self.assertEqual(run.events[0]["ticker"], code(0))

    def test_c2_ranks_by_flow_over_market_cap(self) -> None:
        market = build(30, 2)
        trigger(market, code(0), 25, 10.0)
        trigger(market, code(1), 25, 9.0)
        edit(market.rows[code(1)], 25, cap=kr.MIN_CAP)
        raw = [t for t, _ in kr.passing(market, 25)]
        scaled = kr.passing(market, 25, normalized=True)
        self.assertEqual(raw, [code(0), code(1)])
        self.assertEqual([t for t, _ in scaled], [code(1), code(0)])
        self.assertAlmostEqual(scaled[0][1], 9.0 / kr.MIN_CAP)

    def test_c3_holds_twenty_sessions(self) -> None:
        market = build(70, 1)
        trigger(market, code(0), 25)
        run = kr.simulate(market, 22, 69, NO_COSTS, kr.VARIANTS["C3"])
        self.assertEqual(run.trades[0].entry, market.sessions[26])
        self.assertEqual(run.trades[0].exit, market.sessions[46])

    def test_c3_extends_without_a_new_buy_while_still_top_five(self) -> None:
        market = build(70, 1)
        trigger(market, code(0), 25)
        trigger(market, code(0), 45)
        run = kr.simulate(market, 22, 69, NO_COSTS, kr.VARIANTS["C3"])
        self.assertEqual(len(run.trades), 1)
        self.assertEqual(run.trades[0].exit, market.sessions[66])
        self.assertEqual(len(run.buys), 1)
        self.assertEqual([e["kind"] for e in run.events], ["extended"])

    def test_c3_sells_when_the_name_ranks_outside_the_top_five(self) -> None:
        market = build(70, 7)
        trigger(market, code(0), 25, 1.0)
        for n in range(1, 7):
            trigger(market, code(n), 45, 100.0 + n)
        trigger(market, code(0), 45, 1.0)
        run = kr.simulate(market, 22, 69, NO_COSTS, kr.VARIANTS["C3"])
        first = [t for t in run.trades if t.ticker == code(0)]
        self.assertEqual(first[0].exit, market.sessions[46])

    def test_turnover_is_buy_value_over_average_equity(self) -> None:
        run = kr.Run(
            ["20200102", "20200103"],
            [1_000_000.0, 1_000_000.0],
            1_000_000.0,
            buys=[("20200102", 500_000.0)],
        )
        self.assertAlmostEqual(kr.turnover(run)["2020"], 0.5)


class DelistTests(unittest.TestCase):
    def test_literal_rules_keep_retrying_a_name_that_never_trades_again(self) -> None:
        market = build(45, 1)
        trigger(market, code(0), 25)
        market.rows[code(0)][26:] = [None] * 19
        run = kr.simulate(market, 22, 44, NO_COSTS)
        self.assertEqual(run.trades, [])
        self.assertEqual({e["kind"] for e in run.events}, {"buy_failed"})
        self.assertEqual(len(run.events), 19)

    def test_delist_exit_cancels_a_pending_buy(self) -> None:
        market = build(45, 1)
        trigger(market, code(0), 25)
        market.rows[code(0)][26:] = [None] * 19
        run = kr.simulate(market, 22, 44, NO_COSTS, delist_exit=True)
        self.assertEqual([e["kind"] for e in run.events], ["buy_failed", "buy_cancelled_delisted"])
        self.assertEqual(run.final, kr.CAPITAL)

    def test_delist_exit_sells_a_held_name_at_its_last_close(self) -> None:
        market = build(45, 1)
        trigger(market, code(0), 25)
        market.rows[code(0)][30:] = [None] * 15
        market.rows[code(0)][29] = flat_row(price=50.0)
        run = kr.simulate(market, 22, 44, NO_COSTS, delist_exit=True)
        self.assertEqual(run.trades[0].exit, market.sessions[30])
        self.assertAlmostEqual(run.trades[0].ret, -0.5)
        self.assertEqual([e["kind"] for e in run.events], ["sold_delisted"])


class MetricTests(unittest.TestCase):
    def test_metrics_and_rejection(self) -> None:
        run = kr.Run(
            ["20200102", "20200103", "20210104"],
            [1_000_000.0, 900_000.0, 1_100_000.0],
            1_100_000.0,
            [kr.Trade("a", "x", "y", 1, 0.1), kr.Trade("b", "x", "y", 1, -0.05)],
        )
        got = kr.metrics(run)
        self.assertAlmostEqual(got["total_return"], 0.1)
        self.assertAlmostEqual(got["max_drawdown"], -0.1)
        self.assertEqual(got["trades"], 2)
        self.assertEqual(got["hit_rate"], 0.5)
        self.assertAlmostEqual(got["avg_trade_return"], 0.025)
        self.assertEqual(set(got["yearly"]), {"2020", "2021"})
        good = {"total_return": 0.2}
        bench = {"total_return": 0.1}
        self.assertEqual(kr.rejects(good, bench, good), [])
        self.assertEqual(len(kr.rejects({"total_return": 0.05}, bench, good)), 1)
        self.assertEqual(len(kr.rejects(good, bench, {"total_return": 0.0})), 1)

    def test_split_windows(self) -> None:
        market = build(5, 1)
        market.sessions = ["20151230", "20160104", "20211230", "20220103", "20260102"]
        self.assertEqual(kr.window(market, "design"), (1, 2))
        self.assertEqual(kr.window(market, "holdout"), (3, 4))


class FakeFrame:
    def __init__(self, data: dict[Any, dict[str, float]]) -> None:
        self.data = data
        self.index = list(data)
        self.loc = _Loc(data)

    def iterrows(self) -> Any:
        return iter(self.data.items())


class _Loc:
    def __init__(self, data: dict[Any, dict[str, float]]) -> None:
        self.data = data

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, tuple):
            return self.data[key[0]][key[1]]
        return self.data[key]


class FakeStock:
    def __init__(self) -> None:
        self.calls = 0

    def get_etf_ohlcv_by_date(self, begin: str, end: str, ticker: str) -> FakeFrame:
        bar = {kr.OPEN: 100.0, kr.HIGH: 100.0, kr.LOW: 100.0, kr.CLOSE: 100.0, kr.VOLUME: 10.0}
        zero = dict(bar, **{kr.VOLUME: 0.0})
        return FakeFrame(
            {
                datetime(2016, 1, 4): bar,
                datetime(2016, 1, 5): bar,
                datetime(2016, 1, 6): zero,
            }
        )

    def get_market_ticker_list(self, day: str, market: str) -> list[str]:
        self.calls += 1
        return [code(0)] if market == "KOSPI" and day != "20160105" else []

    def get_market_ohlcv(self, day: str, market: str) -> FakeFrame:
        bar = {kr.OPEN: 1.0, kr.HIGH: 2.0, kr.LOW: 1.0, kr.CLOSE: 2.0, kr.VOLUME: 5.0}
        return FakeFrame({code(0): bar} if market == "KOSPI" else {})

    def get_market_cap(self, day: str, market: str) -> FakeFrame:
        return FakeFrame({code(0): {kr.CAP: 4e11}} if market == "KOSPI" else {})

    def get_market_net_purchases_of_equities(
        self, begin: str, end: str, market: str, investor: str
    ) -> FakeFrame:
        value = 3.0 if investor == kr.INVESTORS[0] else 4.0
        return FakeFrame({code(0): {kr.NET_VALUE: value}} if market == "KOSPI" else {})


class DownloadTests(unittest.TestCase):
    def test_download_caches_loads_and_records_empty_days(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            pauses: list[float] = []
            manifest = kr.download(root, "20160104", "20160106", FakeStock(), pauses.append, 1.0)
            self.assertEqual(manifest["sessions"], ["20160104"])
            self.assertEqual(manifest["failures"], {"20160105": "empty"})
            self.assertTrue(all(p == 1.0 for p in pauses))
            self.assertTrue(pauses)
            calls = FakeStock()
            again = kr.download(root, "20160104", "20160106", calls, lambda _s: None, 1.0)
            self.assertEqual(again, manifest)
            self.assertEqual(calls.calls, 0)
            market = kr.load_market(root, "20160101", "20161231")
            self.assertEqual(market.sessions, ["20160104"])
            row = market.rows[code(0)][0]
            self.assertEqual(row, Row(1.0, 2.0, 1.0, 2.0, 5.0, 4e11, 3.0, 4.0))
            self.assertEqual(market.listed[0], frozenset([code(0)]))
            self.assertEqual(json.loads((root / "manifest.json").read_text()), manifest)


if __name__ == "__main__":
    unittest.main()
