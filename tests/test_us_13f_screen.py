import tempfile
import unittest
import zipfile
from datetime import date, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

from tools import us_13f_screen as f

PERIOD = date(2014, 3, 31)
DEADLINE = date(2014, 5, 15)
NO_COSTS = f.Costs(commission=0.0, slippage=0.0)


def tsv(header: list[str], rows: list[list[str]]) -> str:
    return "\n".join("\t".join(r) for r in [header, *rows]) + "\n"


def make_zip(
    path: Path, subs: list[list[str]], covers: list[list[str]], info: list[list[str]]
) -> None:
    sub_head = ["ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT"]
    cover_head = ["ACCESSION_NUMBER", "AMENDMENTTYPE"]
    info_head = [
        "ACCESSION_NUMBER",
        "NAMEOFISSUER",
        "TITLEOFCLASS",
        "CUSIP",
        "VALUE",
        "SSHPRNAMTTYPE",
        "PUTCALL",
    ]
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("SUBMISSION.tsv", tsv(sub_head, subs))
        archive.writestr("COVERPAGE.tsv", tsv(cover_head, covers))
        archive.writestr("INFOTABLE.tsv", tsv(info_head, info))


def sub(acc: str, filed: str, kind: str, cik: str) -> list[str]:
    return [acc, filed, kind, cik, "31-MAR-2014"]


def row(acc: str, cusip: str, value: str, title: str = "COM", **kw: str) -> list[str]:
    return [acc, "ISSUER", title, cusip, value, kw.get("kind", "SH"), kw.get("putcall", "")]


class ParseTests(unittest.TestCase):
    def parse(self, subs: list[list[str]], covers: list[list[str]], info: list[list[str]]) -> Any:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "x.zip"
            make_zip(path, subs, covers, info)
            return f.parse_dataset(path, {PERIOD: DEADLINE})[PERIOD]

    def test_value_filter_position_cap_and_exclusions(self) -> None:
        subs = [sub(f"A{n}", "10-MAY-2014", "13F-HR", f"{n}") for n in range(1, 6)]
        info = [
            row("A1", "C1", "600000"),
            row("A2", "C1", "499999"),
            row("A3", "C1", "600000", putcall="Call"),
            row("A4", "C1", "300000"),
            row("A4", "C2", "300000", title="PFD SER A"),
            row("A4", "C3", "300000", kind="PRN"),
        ]
        info += [row("A5", f"D{n}", "20000") for n in range(40)]
        info += [row("A5", "D40", "20000")]
        got = self.parse(subs, [["A1", ""]], info)
        self.assertEqual(set(got), {"1"})
        self.assertEqual(got["1"], {"C1": 600_000_000.0})

    def test_positions_with_one_cusip_are_summed(self) -> None:
        got = self.parse(
            [sub("A1", "10-MAY-2014", "13F-HR", "1")],
            [],
            [row("A1", "C1", "400000"), row("A1", "C1", "200000")],
        )
        self.assertEqual(got["1"], {"C1": 600_000_000.0})

    def test_deadline_and_restatement_rules(self) -> None:
        subs = [
            sub("A1", "10-MAY-2014", "13F-HR", "1"),
            sub("A2", "12-MAY-2014", "13F-HR/A", "1"),
            sub("A3", "16-MAY-2014", "13F-HR", "2"),
            sub("A4", "01-MAY-2014", "13F-HR", "3"),
            sub("A5", "14-MAY-2014", "13F-HR/A", "3"),
            sub("A6", "15-MAY-2014", "13F-HR", "4"),
            sub("A7", "10-MAY-2014", "13F-NT", "5"),
        ]
        covers = [["A2", "RESTATEMENT"], ["A5", "NEW HOLDINGS"]]
        info = [row(a, "C" + a, "900000") for a in ("A1", "A2", "A3", "A4", "A5", "A6", "A7")]
        got = self.parse(subs, covers, info)
        self.assertEqual(
            {k: set(v) for k, v in got.items()}, {"1": {"CA2"}, "3": {"CA4"}, "4": {"CA6"}}
        )

    def test_values_are_dollars_from_2023(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "x.zip"
            subs = [["A1", "10-FEB-2023", "13F-HR", "1", "31-DEC-2022"]]
            make_zip(path, subs, [], [row("A1", "C1", "600000000")])
            got = f.parse_dataset(path, {date(2022, 12, 31): date(2023, 2, 14)})
        self.assertEqual(got[date(2022, 12, 31)]["1"], {"C1": 600_000_000.0})

    def test_tables_inside_a_folder_are_found(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "x.zip"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("01JUN2025-31AUG2025_form13f/COVERPAGE.tsv", "A\tB\n1\t2\n")
            with zipfile.ZipFile(path) as archive:
                self.assertEqual(list(f.table(archive, "COVERPAGE.tsv")), [{"A": "1", "B": "2"}])
                with self.assertRaises(ValueError):
                    f.table(archive, "SUBMISSION.tsv")

    def test_missing_columns_fail_loudly(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "x.zip"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tCIK\nA1\t1\n")
                archive.writestr("COVERPAGE.tsv", "ACCESSION_NUMBER\nA1\n")
                archive.writestr("INFOTABLE.tsv", "ACCESSION_NUMBER\nA1\n")
            with self.assertRaises(ValueError):
                f.parse_dataset(path, {PERIOD: DEADLINE})

    def test_zip_links_and_dates(self) -> None:
        html = (
            '<a href="/files/x/01dec2013-28feb2014_form13f.zip">a</a>'
            '<a href="/files/x/2024q2_form13f.zip">b</a>'
        )
        links = f.zip_links(html)
        self.assertEqual(links[0][1:], (date(2013, 12, 1), date(2014, 2, 28)))
        self.assertEqual(links[1][1:], (date(2024, 4, 1), date(2024, 6, 30)))

    def test_title_filter_and_calendar(self) -> None:
        self.assertTrue(f.is_common_title("COM"))
        self.assertTrue(f.is_common_title("CL A"))
        for title in ("PFD", "CONV NOTE", "SPDR ETF", "WARRANTS", "UNIT SER 1"):
            self.assertFalse(f.is_common_title(title))
        self.assertEqual(f.deadline(PERIOD), DEADLINE)
        self.assertEqual(f.deadline(date(2015, 12, 31)), date(2016, 2, 14))
        self.assertEqual(f.deadline(date(2015, 12, 31), roll=True), date(2016, 2, 16))
        self.assertEqual(f.deadline(date(2014, 12, 31), roll=True), date(2015, 2, 17))
        self.assertEqual(f.deadline(PERIOD, roll=True), DEADLINE)
        sessions = [date(2014, 5, 14), date(2014, 5, 15), date(2014, 5, 16), date(2014, 5, 19)]
        self.assertEqual(f.rebalance_day(PERIOD, sessions), date(2014, 5, 16))
        design = f.periods_between(*f.SPLITS["design"])
        self.assertEqual(
            (design[0], design[-1], len(design)), (date(2013, 12, 31), date(2019, 9, 30), 24)
        )


class MappingTests(unittest.TestCase):
    def test_only_cusips_are_sent_and_results_are_mapped(self) -> None:
        sent: list[list[dict[str, str]]] = []

        def post(jobs: list[dict[str, str]]) -> list[dict[str, Any]]:
            sent.append(jobs)
            return [
                {"data": [{"ticker": "AAA", "securityType2": "Common Stock", "name": "X"}]}
                if j["idValue"] != "C2"
                else {"warning": "No identifier found."}
                for j in jobs
            ]

        slept: list[float] = []
        got = f.map_cusips(["C1", "C2", "C3"], post, batch=2, sleep=slept.append, pause=2.6)
        self.assertEqual(got["C1"], {"ticker": "AAA", "type": "Common Stock"})
        self.assertIsNone(got["C2"])
        self.assertEqual(len(sent), 2)
        for jobs in sent:
            for job in jobs:
                self.assertEqual(set(job), {"idType", "idValue", "exchCode"})
        self.assertEqual(slept, [2.6, 2.6])

    def test_answer_count_mismatch_fails(self) -> None:
        with self.assertRaises(ValueError):
            f.map_cusips(["C1", "C2"], lambda jobs: [{}], batch=2, sleep=lambda _s: None)


def stock(ticker: str, kind: str = "Common Stock") -> dict[str, str]:
    return {"ticker": ticker, "type": kind}


class TargetTests(unittest.TestCase):
    def test_top_ten_consensus_with_value_tie_break_and_exclusions(self) -> None:
        mapping: dict[str, dict[str, str] | None] = {
            "E": stock("ETF1", "ETP"),
            "U": None,
            **{f"S{n}": stock(f"T{n}") for n in range(12)},
        }
        filers = {
            "1": {"E": 900.0, "U": 800.0, "S0": 100.0, "S1": 90.0, "S2": 50.0},
            "2": {"S0": 70.0, "S1": 85.0, "S3": 10.0},
            "3": {"S4": 1000.0, "S2": 5.0},
        }
        got = f.targets(filers, mapping)
        self.assertEqual([t for t, _, _ in got][:3], ["T1", "T0", "T2"])
        self.assertEqual(got[0][1:], (2, 175.0))
        names = [t for t, _, _ in got]
        self.assertNotIn("ETF1", names)
        self.assertEqual(len(names), 5)

    def test_only_each_filers_ten_largest_mapped_names_count(self) -> None:
        mapping: dict[str, dict[str, str] | None] = {f"S{n}": stock(f"T{n}") for n in range(12)}
        filers = {"1": {f"S{n}": float(100 - n) for n in range(12)}}
        got = f.targets(filers, mapping)
        self.assertEqual(len(got), 10)
        self.assertNotIn("T10", [t for t, _, _ in got])

    def test_share_classes_with_one_ticker_count_once(self) -> None:
        mapping: dict[str, dict[str, str] | None] = {"A": stock("X"), "B": stock("X")}
        got = f.targets({"1": {"A": 10.0, "B": 5.0}}, mapping)
        self.assertEqual(got, [("X", 1, 15.0)])


class CusipRankTests(unittest.TestCase):
    def test_ranking_by_cusip_needs_no_mapping_and_skips_funds(self) -> None:
        official = {"E": "SPDR S&P 500 ETF TR UNIT", "S0": "ACME INC COM", "S1": "BETA INC CL A"}
        mapping: dict[str, dict[str, str] | None] = {
            "S0": stock("ACM"),
            "F": stock("FND", "Mutual Fund"),
        }
        skip = f.excluded_cusips(official, {"E", "S0", "S1", "F", "U"}, mapping)
        self.assertEqual(skip, {"E", "F"})
        filers = {"1": {"E": 900.0, "F": 800.0, "S0": 100.0, "S1": 90.0, "U": 50.0}}
        filers["2"] = {"S1": 70.0, "U": 60.0}
        got = f.cusip_targets(filers, skip)
        self.assertEqual([c for c, _, _ in got], ["S1", "U", "S0"])
        self.assertEqual(got[0][1:], (2, 160.0))
        mapping["S1"] = {"ticker": "BKS", "type": "Common Stock", "from": "2015-01-02"}
        self.assertEqual(f.stock_key(mapping, "S1", date(2014, 12, 31)), "CUSIP:S1")
        self.assertEqual(f.stock_key(mapping, "S1", date(2015, 1, 2)), "BKS")
        self.assertEqual(f.stock_key(mapping, "S0"), "ACM")
        self.assertEqual(f.stock_key(mapping, "U"), "CUSIP:U")
        self.assertEqual(f.stock_key(mapping, "F"), "CUSIP:F")
        self.assertEqual(f.list_name(date(2013, 12, 31)), "2013q4")


def series(start: date, days: int, price: float) -> dict[date, tuple[float, float]]:
    out: dict[date, tuple[float, float]] = {}
    day = start
    while len(out) < days:
        if day.weekday() < 5:
            out[day] = (price, price)
        day += timedelta(days=1)
    return out


class SimulationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.start = date(2014, 5, 16)
        self.bars: f.Bars = {"SPY": series(self.start, 30, 100.0)}
        for name in ("A", "B"):
            self.bars[name] = series(self.start, 30, 10.0)
        self.sessions = sorted(self.bars["SPY"])

    def test_equal_weights_and_costs_at_the_open(self) -> None:
        plan = [(self.sessions[0], ["A", "B"])]
        run = f.simulate(plan, self.bars, self.sessions, self.sessions[-1], NO_COSTS)
        self.assertAlmostEqual(run.equity[0], f.CAPITAL)
        costs = f.Costs(commission=0.001, slippage=0.0005)
        run = f.simulate(plan, self.bars, self.sessions, self.sessions[-1], costs)
        expected = f.CAPITAL / (1.0005 * 1.001) * 0.9995 * 0.999
        self.assertAlmostEqual(run.final, expected)

    def test_second_rebalance_resets_weights_and_sells_leavers(self) -> None:
        self.bars["A"] = {d: (10.0 if d < self.sessions[10] else 20.0,) * 2 for d in self.sessions}
        plan = [(self.sessions[0], ["A", "B"]), (self.sessions[10], ["B", "C"])]
        self.bars["C"] = series(self.start, 30, 5.0)
        run = f.simulate(plan, self.bars, self.sessions, self.sessions[-1], NO_COSTS)
        self.assertAlmostEqual(run.final, 1050.0, delta=0.01)
        self.assertEqual([e["ticker"] for e in run.events if e["kind"] == "sold"], ["A"])

    def test_unpriced_slot_stays_cash_and_is_reported(self) -> None:
        plan = [(self.sessions[0], ["A", "Z"])]
        run = f.simulate(plan, self.bars, self.sessions, self.sessions[-1], NO_COSTS)
        self.assertEqual(run.unpriced[self.sessions[0].isoformat()], 0.5)
        self.assertEqual(run.events[0]["kind"], "unpriced_target")
        self.assertAlmostEqual(run.final, f.CAPITAL)

    def test_delisted_holding_is_sold_at_the_last_close_and_stays_cash(self) -> None:
        self.bars["A"] = {d: (10.0, 8.0) for d in self.sessions[:5]}
        plan = [(self.sessions[0], ["A", "B"])]
        run = f.simulate(plan, self.bars, self.sessions, self.sessions[-1], NO_COSTS)
        self.assertEqual([e["kind"] for e in run.events], ["sold_delisted"])
        self.assertAlmostEqual(run.final, 350.0 + 350.0 * 0.8, delta=0.01)

    def test_benchmark_and_metrics(self) -> None:
        run = f.benchmark(self.bars, self.sessions, self.sessions[0], self.sessions[-1], NO_COSTS)
        self.assertAlmostEqual(run.final, f.CAPITAL)
        summary = f.metrics(run)
        self.assertEqual(summary["max_drawdown"], 0.0)
        bad = {"total_return": -0.1}
        self.assertEqual(len(f.rejects(bad, {"total_return": 0.2}, bad, {})), 3)
        self.assertIn("inconclusive", f.rejects(bad, bad, bad, {"x": 0.2})[-1])

    def test_lookahead_none_plan_uses_only_the_given_open(self) -> None:
        self.bars["A"] = {d: (10.0, 10.0) for d in self.sessions}
        self.bars["A"][self.sessions[1]] = (20.0, 20.0)
        plan = [(self.sessions[0], ["A"])]
        run = f.simulate(plan, self.bars, self.sessions, self.sessions[1], NO_COSTS)
        self.assertAlmostEqual(run.equity[0], 700.0)
        self.assertAlmostEqual(run.equity[1], 1400.0)


class EdgarTests(unittest.TestCase):
    def test_user_agent_comes_only_from_the_environment(self) -> None:
        with mock.patch.dict("os.environ", {}, clear=True), self.assertRaises(SystemExit):
            f.Edgar()
        with mock.patch.dict("os.environ", {"SEC_USER_AGENT": "agent"}, clear=True):
            edgar = f.Edgar(sleep=lambda _s: None)
            with self.assertRaises(ValueError):
                edgar.get("https://example.com/x")
            self.assertEqual(edgar.agent, "agent")

    def test_requests_are_paced(self) -> None:
        waits: list[float] = []
        with mock.patch.dict("os.environ", {"SEC_USER_AGENT": "agent"}, clear=True):
            edgar = f.Edgar(sleep=waits.append)
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = b"x"
        with mock.patch("urllib.request.urlopen", return_value=response) as opened:
            edgar.get("https://www.sec.gov/a")
            edgar.get("https://www.sec.gov/b")
        request = opened.call_args[0][0]
        self.assertEqual(request.get_header("User-agent"), "agent")
        self.assertTrue(waits and all(0 < w <= f.EDGAR_INTERVAL for w in waits))
        self.assertGreaterEqual(f.EDGAR_INTERVAL, 0.1)


class EndToEndTests(unittest.TestCase):
    def test_run_split_on_cached_files(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            period = date(2013, 12, 31)
            sessions = series(date(2014, 1, 2), 300, 100.0)
            f.write_json(
                root / "filers" / f"{period.isoformat()}.json.gz",
                {
                    "period": period.isoformat(),
                    "deadline": "2014-02-14",
                    "filers": {"1": {"C1": 1e9}},
                },
            )
            f.write_json(root / "figi.json", {"C1": stock("AAA")})
            f.write_json(
                root / "prices" / "SPY.json.gz",
                [[d.isoformat(), o, c] for d, (o, c) in sessions.items()],
            )
            f.write_json(
                root / "prices" / "AAA.json.gz",
                [[d.isoformat(), o, c] for d, (o, c) in sessions.items()],
            )
            result = f.run_split(root, "design", 0.0005)
            self.assertEqual(len(result["plan"]), 1)
            self.assertEqual(result["plan"][0][1], ["AAA"])
            self.assertLess(result["strategy"]["total_return"], 0)
            self.assertGreater(result["strategy"]["total_return"], -0.01)


if __name__ == "__main__":
    unittest.main()
