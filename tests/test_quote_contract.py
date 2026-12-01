"""Quote classification at the decoded market-data boundary."""

import io
import json
import math
import unittest

from papertrade.api import MarketClient
from tools.live_execution import classify_book
from tools.paper_market import KR, US


class QuoteContractTests(unittest.TestCase):
    def test_decoded_quantities_in_rest_and_stream_shapes(self) -> None:
        cases = (
            ("0", True), ("-0", True), (0, True), (-0.0, True),
            ("-1e-400", True), (math.nextafter(0.0, -1.0), False),
            ("1e400", False), ("Infinity", False), ("NaN", False),
            (True, False), (None, False), ({}, False),
        )
        for market in (KR, US):
            for side in ("asks", "bids"):
                for value, valid in cases:
                    with self.subTest(market=market.code, side=side, value=value):
                        book = {"currency": market.currency,
                                "asks": [{"price": 5010, "volume": "2"}],
                                "bids": [{"price": "5000", "volume": 2.0}]}
                        book[side].append({"price": "5000", "volume": value})
                        response = io.BytesIO(json.dumps({"result": book}).encode())
                        stream = json.loads(json.dumps({"data": book}))
                        for quote in (MarketClient._payload(response)["result"], stream["data"]):
                            kind, asks, bids = classify_book(market, quote)
                            self.assertEqual(kind, "two_sided" if valid else "quote_invalid")
                            if valid:
                                self.assertEqual((asks, bids), ({5010: 2}, {5000: 2}))

    def test_zero_volume_off_grid_and_signed_padding_on_either_side(self) -> None:
        for side in ("asks", "bids"):
            for price, expected in ((5005, "quote_invalid"), (-0.0, "two_sided")):
                with self.subTest(side=side, price=price):
                    book = {"currency": "KRW", "asks": [{"price": 5010, "volume": 1}],
                            "bids": [{"price": 5000, "volume": 1}]}
                    book[side].insert(0, {"price": price, "volume": "-0.0"})
                    self.assertEqual(classify_book(KR, book)[0], expected)
                    book["currency"] = "USD"
                    self.assertEqual(classify_book(US, book)[0],
                                     "quote_invalid" if price == 0 else "two_sided")
