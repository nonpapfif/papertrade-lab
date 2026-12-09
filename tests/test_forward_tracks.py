import unittest
from datetime import date

from tools import f1_forward as f1
from tools import filing_pick_forward as fp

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


class FilingPickTest(unittest.TestCase):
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
