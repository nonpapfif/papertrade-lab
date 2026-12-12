import json
import tempfile
import unittest
from datetime import UTC, date, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from typing import Any, Self
from unittest import mock

from papertrade.api import ApiError
from tools import f1_forward as f1
from tools import filing_pick_forward as fp
from tools import us_13f_screen as screen

INFO = b"""<informationTable xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable">
<infoTable><nameOfIssuer>ACME</nameOfIssuer><titleOfClass>COM</titleOfClass><cusip>000000001</cusip>
<value>100</value><shrsOrPrnAmt><sshPrnamt>5</sshPrnamt><sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>
</infoTable>
<infoTable><nameOfIssuer>ACME</nameOfIssuer><titleOfClass>COM</titleOfClass><cusip>000000001</cusip>
<value>50</value><shrsOrPrnAmt><sshPrnamt>5</sshPrnamt><sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>
</infoTable>
<infoTable><nameOfIssuer>ACME</nameOfIssuer><titleOfClass>COM</titleOfClass><cusip>000000001</cusip>
<value>70</value><shrsOrPrnAmt><sshPrnamt>5</sshPrnamt><sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>
<putCall>Call</putCall></infoTable>
<infoTable><nameOfIssuer>BETA</nameOfIssuer><titleOfClass>NOTE 2.5%</titleOfClass><cusip>000000002</cusip>
<value>90</value><shrsOrPrnAmt><sshPrnamt>5</sshPrnamt><sshPrnamtType>PRN</sshPrnamtType></shrsOrPrnAmt>
</infoTable></informationTable>"""

KST = timezone(timedelta(hours=9))


class SeoulClock(datetime):
    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        return cls.fromtimestamp(datetime(2027, 2, 15, 0, 30, tzinfo=KST).timestamp(), tz)


class SeoulDate(date):
    @classmethod
    def today(cls) -> Self:
        return cls(2027, 2, 15)


class StopUpdate(Exception):
    pass


COVER = b"""<edgarSubmission xmlns="http://www.sec.gov/edgar/thirteenffiler"><headerData/>
<formData><coverPage><reportCalendarOrQuarter>09-30-2026</reportCalendarOrQuarter>
<amendmentInfo><amendmentType>RESTATEMENT</amendmentType></amendmentInfo></coverPage>
<summaryPage><tableEntryTotal>12</tableEntryTotal><tableValueTotal>900000000</tableValueTotal>
</summaryPage></formData><periodOfReport>09-30-2026</periodOfReport></edgarSubmission>"""


class F1ForwardTest(unittest.TestCase):
    def test_form_index_keeps_listed_forms_up_to_the_deadline(self) -> None:
        text = (
            "13F-HR           ACME  CAPITAL LLC        1234567     2026-11-14  "
            "edgar/data/1234567/0001-26-1.txt          \n"
            "13F-HR           LATE LLC                 7654321     2026-11-15  "
            "edgar/data/7654321/0001-26-2.txt          \n"
            "13F-NT           NOTICE LLC               1111111     2026-11-01  "
            "edgar/data/1111111/0001-26-3.txt          \n"
        )
        rows = f1.form_index(text, ("13F-HR", "13F-HR/A"), date(2026, 11, 14))
        self.assertEqual(rows, [("13F-HR", "1234567", date(2026, 11, 14),
                                 "edgar/data/1234567/0001-26-1.txt")])

    def test_cover_and_positions(self) -> None:
        self.assertEqual(
            f1.cover(COVER),
            {"period": "09-30-2026", "amendment": "RESTATEMENT", "entries": "12",
             "value": "900000000"},
        )
        held, names = f1.positions(INFO, date(2026, 11, 1))
        self.assertEqual(held, {"000000001": 150.0})
        self.assertEqual(names, {"000000001": "ACME"})

    def test_embedded_picks_the_named_xml_block(self) -> None:
        text = b"<DOCUMENT><XML>\n" + COVER + b"\n</XML></DOCUMENT><DOCUMENT><XML>\n" + INFO + b"\n</XML>"
        self.assertEqual(f1.embedded(text, "edgarSubmission"), COVER)
        self.assertEqual(f1.embedded(text, "informationTable"), INFO)
        with self.assertRaises(ValueError):
            f1.embedded(b"<XML><other/></XML>", "informationTable")

    def test_sec_list_columns(self) -> None:
        line = "B38564108*CMB.TECH NV                   SHS                                    E"
        self.assertEqual(f1.sec_list(line + "\nheader line"), {"B38564108": "CMB.TECH NV SHS"})

    def test_period_quarters(self) -> None:
        self.assertEqual(f1.period_quarters(date(2026, 12, 31)), ["2027/QTR1"])

    def test_snapshot_waits_for_the_new_york_deadline_date(self) -> None:
        filers = mock.Mock(return_value={})
        edgar = mock.Mock()
        edgar.return_value.get.return_value = b""
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(f1, "datetime", SeoulClock, create=True),
            mock.patch.object(f1, "date", SeoulDate),
            mock.patch.object(f1, "Edgar", edgar),
            mock.patch.object(f1, "edgar_filers", filers),
            mock.patch.object(f1, "fetch_figi", side_effect=StopUpdate),
            self.assertRaises(StopUpdate),
        ):
            f1.update(Path(folder), Path(folder), date(2026, 12, 10), None)
        self.assertEqual([c.args[0] for c in filers.call_args_list], [date(2026, 9, 30)])

    def test_failed_price_download_keeps_old_prices_and_reports_incomplete(self) -> None:
        days = ["2026-12-10", "2026-12-11"]
        manifest: dict[str, Any] = {"done": [], "failed": {}}
        deadlines: list[float | None] = []

        def fetch(
            root: Path, settings_root: Path, tickers: list[str], floor: str,
            deadline: float | None = None,
        ) -> dict[str, Any]:
            deadlines.append(deadline)
            for ticker in tickers:
                if ticker == "AAPL":
                    manifest["failed"][ticker] = "ApiError cooldown"
                else:
                    rows = [[d, 10.0, 10.0] for d in days]
                    f1.write_json(root / "prices" / f"{ticker}.json.gz", rows)
                    manifest["done"].append(ticker)
            return manifest

        plan = [(date(2026, 12, 10), ["AAPL", "SPY"])]
        old = [[d, 100.0, 50.0] for d in days]
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            f1.write_json(root / "prices" / "AAPL.json.gz", old)
            with (
                mock.patch.object(f1, "datetime", SeoulClock, create=True),
                mock.patch.object(f1, "date", SeoulDate),
                mock.patch.object(f1, "Edgar"),
                mock.patch.object(f1, "edgar_filers", return_value={}),
                mock.patch.object(f1, "sec_list", return_value={}),
                mock.patch.object(f1, "fetch_figi"),
                mock.patch.object(f1, "load_mapping", return_value={}),
                mock.patch.object(f1, "fetch_prices", fetch),
                mock.patch.object(f1, "plan_for", return_value=plan),
                mock.patch("papertrade.api.MarketClient"),
                mock.patch("papertrade.core.Settings"),
            ):
                result = f1.update(root, root, date(2026, 12, 10), None)
            self.assertEqual(f1.read_json(root / "prices" / "AAPL.json.gz"), old)
        self.assertEqual(result["state"], "prices_incomplete")
        self.assertEqual(result["failed"], {"AAPL": "ApiError cooldown"})
        self.assertNotIn("strategy", result)
        self.assertEqual(len(deadlines), 2)
        self.assertEqual(len(set(deadlines)), 1)
        self.assertIsNotNone(deadlines[0])


class F1ReportTest(unittest.TestCase):
    def report(self, prices: dict[str, list[str]]) -> dict[str, Any]:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for ticker, days in prices.items():
                f1.write_json(root / "prices" / f"{ticker}.json.gz",
                              [[d, 10.0, 10.0] for d in days])
            return f1.report(root, [(date(2026, 12, 1), ["AAA"])], date(2026, 12, 1), {})

    def days(self, count: int) -> list[str]:
        return [f"2026-12-{n:02d}" for n in range(1, count + 1)]

    def test_benchmark_without_the_first_or_last_session_is_incomplete(self) -> None:
        days = self.days(3)
        for qqq in (days[1:], days[:-1]):
            result = self.report({"SPY": days, "QQQ": qqq, "AAA": days})
            self.assertEqual(result["state"], "prices_incomplete")
            self.assertIn("QQQ", result["failed"])
            self.assertNotIn("strategy", result)

    def test_recent_delisting_is_labelled_unconfirmed(self) -> None:
        days = self.days(8)
        result = self.report({"SPY": days, "QQQ": days, "AAA": days[:-1]})
        self.assertEqual(result["state"], "delisting_unconfirmed")
        self.assertEqual(result["unconfirmed_delisting"], ["AAA"])
        result = self.report({"SPY": days, "QQQ": days, "AAA": days[:2]})
        self.assertEqual(result["state"], "tracking")


class FetchPricesTest(unittest.TestCase):
    def test_shorter_history_than_saved_keeps_the_saved_file(self) -> None:
        page = {"candles": [{"timestamp": "2026-12-02T09:30:00-05:00", "openPrice": "1",
                             "closePrice": "2"}], "nextBefore": None}
        client = mock.Mock()
        client.return_value.daily.return_value = page
        saved = [["2026-12-01", 100.0, 100.0], ["2026-12-02", 101.0, 101.0]]
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch("tools.download_client.DownloadClient", client),
            mock.patch("papertrade.core.Settings"),
            mock.patch.object(screen.time, "sleep"),
        ):
            root = Path(folder)
            screen.write_json(root / "prices" / "AAA.json.gz", saved)
            manifest = screen.fetch_prices(root, root, ["AAA"], "2026-11-29")
            self.assertEqual(screen.read_json(root / "prices" / "AAA.json.gz"), saved)
        self.assertIn("AAA", manifest["failed"])
        self.assertEqual(manifest["done"], [])

    def fetch(self, errors: list[ApiError], deadline: float) -> tuple[dict[str, Any], list[float]]:
        clock = [1000.0]
        sleeps: list[float] = []

        def sleep(seconds: float) -> None:
            sleeps.append(seconds)
            clock[0] += seconds

        def daily(ticker: str, before: str, adjusted: bool) -> dict[str, Any]:
            if errors:
                raise errors.pop(0)
            return {"candles": [{"timestamp": "2026-12-10T09:30:00-05:00", "openPrice": "1",
                                 "closePrice": "2"}], "nextBefore": None}

        client = mock.Mock()
        client.return_value.daily.side_effect = daily
        fake_time = mock.Mock(time=lambda: clock[0], monotonic=lambda: clock[0], sleep=sleep)
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch("tools.download_client.DownloadClient", client),
            mock.patch("papertrade.core.Settings"),
            mock.patch.object(screen, "time", fake_time),
        ):
            manifest = screen.fetch_prices(Path(folder), Path(folder), ["AAPL"], "2026-12-01",
                                           deadline=deadline)
        return manifest, sleeps

    def test_waits_for_rate_limit_and_cooldown_then_retries(self) -> None:
        errors = [ApiError("429", status=429, code="rate-limit-exceeded", retry_at=1003.0),
                  ApiError("cooldown", code="cooldown", retry_at=None)]
        manifest, sleeps = self.fetch(errors, deadline=1600.0)
        self.assertEqual(manifest["failed"], {})
        self.assertEqual(manifest["done"], ["AAPL"])
        self.assertEqual(sleeps, [3.0, 2.0, 0.3])

    def test_gives_up_when_the_wait_passes_the_deadline(self) -> None:
        errors = [ApiError("cooldown", code="cooldown", retry_at=2000.0)]
        manifest, sleeps = self.fetch(errors, deadline=1600.0)
        self.assertEqual(manifest["failed"], {"AAPL": "ApiError cooldown"})
        self.assertEqual(sleeps, [])


class FilingPickTest(unittest.TestCase):
    def week(
        self, cash: float, holdings: dict[str, Any], quotes: dict[str, Any], weeks: int
    ) -> dict[str, Any]:
        state = {"status": "active", "start": "2026-06-01", "cash": cash, "cutoff": "2026-11-30",
                 "holdings": holdings, "benchmarks": {"SPY": 1.0, "QQQ": 1.0},
                 "weeks": [{"week": f"2026-W{n:02d}"} for n in range(1, weeks)]}
        book = {s: {"symbol": s, **q} for s, q in quotes.items()}
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(fp, "datetime", mock.Mock(now=lambda tz=None: datetime(
                2026, 12, 8, 16, tzinfo=UTC))),
            mock.patch.object(fp, "US", mock.Mock(
                trading_date=mock.Mock(return_value="2026-12-08"),
                session=mock.Mock(return_value=(
                    datetime(2026, 12, 8, 14, 30, tzinfo=UTC),
                    datetime(2026, 12, 8, 21, tzinfo=UTC))))),
            mock.patch.object(fp, "collect", return_value=[]),
            mock.patch.object(fp, "Edgar"),
            mock.patch.object(fp, "quote", lambda client, s: book[s]),
            mock.patch("papertrade.api.MarketClient"),
            mock.patch("papertrade.core.Settings"),
        ):
            root = Path(folder)
            (root / "state.json").write_text(json.dumps(state))
            fp.run(root, root)
            result: dict[str, Any] = json.loads((root / "state.json").read_text())
        return result

    def test_exact_stop_loss_value_stops(self) -> None:
        quotes = {"SPY": {"bid": 1.0, "ask": 1.0}, "QQQ": {"bid": 1.0, "ask": 1.0}}
        state = self.week(560.0, {}, quotes, weeks=5)
        self.assertEqual(state["weeks"][-1]["equity"], 560.0)
        self.assertEqual(state["status"], "failed: stop loss")

    def test_missing_bid_does_not_decide_the_final_week(self) -> None:
        holdings = {"AAPL": {"shares": 7.0, "reason": "r", "since": "d", "mark": 100.0}}
        quotes = {"AAPL": {"bid": None, "ask": 65.0},
                  "SPY": {"bid": 1.0, "ask": 1.0}, "QQQ": {"bid": 1.0, "ask": 1.0}}
        state = self.week(0.0, holdings, quotes, weeks=26)
        self.assertEqual(state["weeks"][-1]["stale_marks"], ["AAPL"])
        self.assertEqual(state["status"], "active")

    def test_feed_keeps_plain_8k(self) -> None:
        text = (
            "<entry><accession-number>A-1</accession-number><filing-date>2026-12-08"
            "</filing-date><filing-type>8-K</filing-type></entry>"
            "<entry><accession-number>A-2</accession-number><filing-date>2026-12-08"
            "</filing-date><filing-type>8-K/A</filing-type></entry>"
        )
        self.assertEqual(fp.feed(text), [("A-1", date(2026, 12, 8), "8-K")])

    def test_filing_text_reads_8k_and_ex99_only(self) -> None:
        submission = (
            "ITEM INFORMATION:\t\tOther Events\n"
            "<DOCUMENT>\n<TYPE>8-K\n<FILENAME>a.htm\n<TEXT><p>Main &amp; body</p>"
            "<ix:header>hidden</ix:header></TEXT></DOCUMENT>"
            "<DOCUMENT>\n<TYPE>EX-99.1\n<FILENAME>b.htm\n<TEXT><b>Press</b></TEXT></DOCUMENT>"
            "<DOCUMENT>\n<TYPE>EX-99.2\n<FILENAME>c.pdf\n<TEXT>binary</TEXT></DOCUMENT>"
            "<DOCUMENT>\n<TYPE>EX-104\n<FILENAME>d.htm\n<TEXT>cover</TEXT></DOCUMENT>"
        )
        items, text = fp.filing_text(submission)
        self.assertEqual(items, "Other Events")
        self.assertEqual(text, "[8-K] Main & body\n[EX-99.1] Press")

    def test_validate(self) -> None:
        held = {"AAPL": {}}
        ok = '{"hold": [{"symbol": "MSFT", "reason": "r"}], "dropped": [{"symbol": "AAPL"}]}'
        self.assertEqual(fp.validate(ok, held, {"MSFT"}), {"MSFT": "r"})
        self.assertEqual(fp.validate("```json\n" + ok + "\n```", held, {"MSFT"}), {"MSFT": "r"})
        self.assertEqual(fp.validate(ok, held, set()), "new pick without a filing")
        missing = '{"hold": [{"symbol": "MSFT", "reason": "r"}]}'
        self.assertEqual(fp.validate(missing, held, {"MSFT"}), "holding not accounted for")
        outside = '{"hold": [{"symbol": "ZZZZ", "reason": "r"}], "dropped": [{"symbol": "AAPL"}]}'
        self.assertEqual(fp.validate(outside, held, {"ZZZZ"}), "outside universe")
        self.assertTrue(str(fp.validate("nope", held, set())).startswith("unreadable"))

    def test_trade_sells_at_bid_and_splits_cash_over_open_slots(self) -> None:
        state = {"cash": 100.0, "holdings": {"AAPL": {"shares": 1.0, "reason": "a", "since": "d",
                                                      "mark": 10.0},
                                             "MSFT": {"shares": 2.0, "reason": "m", "since": "d",
                                                      "mark": 10.0}}}
        quotes = {"AAPL": {"bid": 10.0, "ask": 10.1}, "MSFT": {"bid": 20.0, "ask": 20.2},
                  "NVDA": {"bid": 5.0, "ask": 5.0}}
        fills = fp.trade(state, {"MSFT": "m2", "NVDA": "n"}, quotes, "2026-12-10")
        self.assertEqual([f["side"] for f in fills], ["sell", "buy"])
        cash_after_sale = 100.0 + 10.0 * 0.999
        spend = cash_after_sale / 4
        self.assertAlmostEqual(state["holdings"]["NVDA"]["shares"], spend / (5.0 * 1.001))
        self.assertAlmostEqual(state["cash"], cash_after_sale - spend)
        self.assertEqual(state["holdings"]["MSFT"]["reason"], "m2")
        self.assertAlmostEqual(fp.value(state, quotes),
                               state["cash"] + (2 * 20 + state["holdings"]["NVDA"]["shares"] * 5)
                               * 0.999)


if __name__ == "__main__":
    unittest.main()
