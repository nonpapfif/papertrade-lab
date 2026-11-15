from __future__ import annotations

import sqlite3
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from tosslab.contracts import Quote
from tosslab.paper import FeePolicy, Intent, PaperAccount, Side

D = Decimal
BASE = datetime(2026, 11, 12, 14, 30, tzinfo=UTC)


def at(seconds: int) -> datetime:
    return BASE + timedelta(seconds=seconds)


def intent(
    key: str,
    quantity: int = 2,
    *,
    side: Side = "BUY",
    limit: str = "51",
    second: int = 0,
    symbol: str = "AAPL",
    owner: str = "fixture/v1",
) -> Intent:
    return Intent(key, "US", symbol, side, quantity, D(limit), at(second), owner)


def quote(
    second: int,
    *,
    ask_size: int = 4,
    bid_size: int = 4,
    ask: str = "50",
    bid: str = "49",
    receive_second: int | None = None,
) -> Quote:
    return Quote(
        "US", "AAPL", at(second), at(second if receive_second is None else receive_second),
        ((D(bid), bid_size),), ((D(ask), ask_size),),
    )


class PaperAccountTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "account.sqlite"

    @contextmanager
    def _competing_writer(
        self, account: PaperAccount, before_release: Callable[[], None],
    ) -> Iterator[None]:
        with closing(sqlite3.connect(self.path)) as writer:
            writer.execute("BEGIN IMMEDIATE")

            def release_on_begin(statement: str) -> None:
                if statement == "BEGIN IMMEDIATE" and writer.in_transaction:
                    before_release()
                    writer.rollback()

            account._db.set_trace_callback(release_on_begin)
            try:
                yield
            finally:
                account._db.set_trace_callback(None)

    def test_fee_inclusive_reservations_survive_restart(self) -> None:
        fees = FeePolicy(D("100"), D("0"), "one-percent fixture")
        entry = intent("entry", limit="50")
        with PaperAccount(self.path, "US", D("150"), fees) as first:
            self.assertEqual(first.submit(entry).reserved_cash, D("101"))
            rejected = first.submit(intent("rival", 1, symbol="MSFT", limit="49"))
            self.assertEqual(rejected.reason, "insufficient available cash")
        with PaperAccount(self.path, "US", D("150"), fees) as reopened:
            self.assertEqual(reopened.summary().available_cash, D("49"))
            self.assertEqual(reopened.submit(entry).reserved_cash, D("101"))
            with self.assertRaisesRegex(ValueError, "different content"):
                reopened.submit(replace(entry, quantity=1))
            reopened.cancel("entry")
            self.assertEqual(reopened.summary().available_cash, D("150"))
            self.assertEqual(reopened.submit(rejected.intent), rejected)
        with self.assertRaisesRegex(ValueError, "different assumptions"):
            PaperAccount(self.path, "US", D("150"))

    def test_account_files_keep_separate_liquidity(self) -> None:
        first_intent = intent("first", 3)
        with (
            PaperAccount(self.path, "US", D("600")) as account,
            PaperAccount(self.path.with_name("sibling.sqlite"), "US", D("600")) as sibling,
        ):
            account.submit(first_intent)
            account.submit(intent("second", 3))
            sibling.submit(first_intent)
            observed = quote(1, ask_size=4)
            fills = account.apply_quote(observed)
            self.assertEqual([(fill.intent_id, fill.quantity) for fill in fills], [
                ("first", 3), ("second", 1),
            ])
            self.assertEqual(sibling.apply_quote(observed)[0].quantity, 3)
            self.assertEqual(account.apply_quote(quote(1, receive_second=2)), ())
            self.assertEqual(account.apply_quote(quote(1, ask_size=20)), ())
            self.assertEqual(account.summary().reserved_cash, D("102"))
            (fill,) = account.apply_quote(quote(2))
            self.assertEqual(fill.quantity, 2)
            self.assertEqual(account.summary().positions[0].quantity, 6)
            self.assertEqual(sibling.summary().positions[0].quantity, 3)

    def test_quote_causality_and_freshness(self) -> None:
        with PaperAccount(self.path, "US", D("150")) as account:
            account.submit(intent("entry", second=5))
            self.assertEqual(account.apply_quote(quote(4)), ())
            self.assertEqual(account.apply_quote(quote(5)), ())
            self.assertEqual(account.apply_quote(quote(6, receive_second=5)), ())
            self.assertEqual(account.apply_quote(quote(7), now=at(6)), ())
            self.assertEqual(account.apply_quote(quote(9), now=at(15)), ())
            self.assertEqual(account.apply_quote(quote(9, bid="50")), ())
            self.assertEqual(account.apply_quote(quote(9, ask="52")), ())
            self.assertEqual(account.apply_quote(quote(8)), ())
            self.assertEqual(account.summary().fill_count, 0)
            self.assertEqual(account.summary().orders[0].status, "OPEN")
            (filled,) = account.apply_quote(quote(10, receive_second=11), now=at(13))
            self.assertEqual(
                (filled.source_at, filled.received_at, filled.processed_at),
                (at(10), at(11), at(13)),
            )

    def test_live_quote_rechecks_age_and_deadline_after_acquiring_write_lock(self) -> None:
        current = at(2)

        def advance(seconds: int) -> None:
            nonlocal current
            current = at(seconds)

        with PaperAccount(self.path, "US", D("150")) as account:
            account.submit(intent("entry"))
            with self._competing_writer(account, lambda: advance(8)):
                self.assertEqual(account.apply_quote(quote(1), clock=lambda: current), ())
            with self._competing_writer(account, lambda: advance(9)):
                self.assertEqual(
                    account.apply_quote(quote(8), clock=lambda: current, deadline=at(9)), ()
                )
            summary = account.summary()
            self.assertEqual(summary.fill_count, 0)
            self.assertEqual(summary.orders[0].status, "OPEN")
            with self._competing_writer(account, lambda: advance(10)):
                (fill,) = account.apply_quote(quote(8), clock=lambda: current, deadline=at(11))
            self.assertEqual(fill.processed_at, at(10))

    def test_live_submit_deadline_rejection_leaves_no_intent_or_reservation(self) -> None:
        current = at(1)

        def advance_to_close() -> None:
            nonlocal current
            current = at(3)

        entry = intent("entry", second=1)
        with PaperAccount(self.path, "US", D("150")) as account:
            with self._competing_writer(account, advance_to_close):
                expired = account.submit(entry, clock=lambda: current, deadline=at(3))
            self.assertEqual(expired.status, "REJECTED")
            self.assertEqual(expired.reason, "submission deadline elapsed")
            summary = account.summary()
            self.assertEqual(summary.orders, ())
            self.assertEqual(summary.available_cash, D("150"))

    def test_live_acceptance_time_preserves_retry_and_excludes_earlier_books_after_restart(
        self,
    ) -> None:
        current = at(1)

        def advance() -> None:
            nonlocal current
            current = at(3)

        entry = intent("entry", second=1)
        with PaperAccount(self.path, "US", D("150")) as account:
            with self._competing_writer(account, advance):
                original = account.submit(entry, clock=lambda: current, deadline=at(4))
        with PaperAccount(self.path, "US", D("150")) as reopened:
            self.assertEqual(reopened.submit(entry, clock=lambda: at(5), deadline=at(4)), original)
            self.assertEqual(original.intent.decided_at, at(1))
            self.assertEqual(reopened.apply_quote(quote(2), now=at(4)), ())
            self.assertEqual(reopened.apply_quote(quote(3), now=at(4)), ())
            self.assertEqual(reopened.apply_quote(quote(4), now=at(4))[0].quantity, 2)

    def test_legacy_ledger_migrates_without_rewriting_decision_time(self) -> None:
        entry = intent("entry")
        with PaperAccount(self.path, "US", D("150")) as account:
            saved = account.submit(entry)
        with closing(sqlite3.connect(self.path)) as legacy:
            legacy.execute("ALTER TABLE orders DROP COLUMN accepted_at")
        with PaperAccount(self.path, "US", D("150")) as reopened:
            self.assertEqual(reopened.submit(entry), saved)
            self.assertEqual(reopened.apply_quote(quote(1))[0].processed_at, at(1))

    def test_multilevel_partial_fill_and_cancel(self) -> None:
        with PaperAccount(self.path, "US", D("250")) as account:
            account.submit(intent("entry", 4, limit="52"))
            observed = replace(
                quote(1),
                asks=((D("50"), 1), (D("51"), 2), (D("53"), 4)),
            )
            self.assertEqual([(x.price, x.quantity) for x in account.apply_quote(observed)], [
                (D("50"), 1), (D("51"), 2),
            ])
            partial = account.summary().orders[0]
            self.assertEqual((partial.status, partial.remaining_quantity), ("PARTIAL", 1))
            self.assertEqual(account.summary().cash, D("98"))
            self.assertEqual(account.summary().available_cash, D("46"))
            self.assertEqual(account.cancel("entry").status, "CANCELLED")
            self.assertEqual(account.apply_quote(quote(2)), ())
            self.assertEqual(account.summary().available_cash, D("98"))
            self.assertEqual(account.summary().positions[0].quantity, 3)

    def test_unmatched_quotes_do_not_need_the_database_write_lock(self) -> None:
        with PaperAccount(self.path, "US", D("150")) as account:
            account.submit(intent("entry", limit="49"))
            writer = sqlite3.connect(self.path)
            self.addCleanup(writer.close)
            writer.execute("BEGIN IMMEDIATE")
            account._db.execute("PRAGMA busy_timeout = 0")
            self.assertEqual(account.apply_quote(quote(1)), ())
            unrelated = replace(quote(2), symbol="MSFT")
            self.assertEqual(account.apply_quote(unrelated), ())
            writer.rollback()
            self.assertEqual(account.apply_quote(quote(3, bid="48", ask="49"))[0].quantity, 2)

    def test_exit_respects_owner_and_reserved_shares_with_costs(self) -> None:
        fees = FeePolicy(D("100"), D("200"), "cost fixture")
        with PaperAccount(self.path, "US", D("200"), fees) as account:
            account.submit(intent("entry", limit="50"))
            account.apply_quote(quote(1))
            foreign = intent("foreign", side="SELL", limit="53", second=1, owner="fixture/v2")
            self.assertEqual(account.submit(foreign).reason, "position owner mismatch")
            first_exit = intent("exit", side="SELL", limit="53", second=1)
            self.assertEqual(account.submit(first_exit).reserved_quantity, 2)
            over_exit = intent("extra", 1, side="SELL", limit="53", second=1)
            self.assertEqual(account.submit(over_exit).reason, "insufficient available shares")
            (first_fill,) = account.apply_quote(quote(2, bid_size=1, bid="55", ask="56"))
            self.assertEqual(first_fill.realized_pnl, D("3.4"))
            held = account.summary().positions[0]
            self.assertEqual((held.quantity, held.available_quantity, held.owner), (
                1, 0, "fixture/v1",
            ))
            account.cancel("exit")
            self.assertEqual(account.summary().positions[0].available_quantity, 1)
            account.submit(intent("final", 1, side="SELL", limit="53", second=2))
            account.apply_quote(quote(3, bid="54", ask="55"))
            summary = account.summary()
            self.assertEqual(summary.positions, ())
            self.assertEqual(summary.realized_pnl, D("5.82"))
            self.assertEqual(summary.cash, D("205.82"))
            self.assertEqual(summary.fees, D("3.18"))
            self.assertEqual(sum(fill.net_cash_flow for fill in account.fills()), D("5.82"))

    def test_kr_whole_units_and_market_isolation(self) -> None:
        base = Intent("entry", "KR", "005930", "BUY", 2, D("10000"), at(0), "fixture/v1")
        with PaperAccount(self.path, "KR", D("20000")) as account:
            with self.assertRaisesRegex(ValueError, "whole won"):
                account.submit(replace(base, limit_price=D("9999.5")))
            with self.assertRaisesRegex(ValueError, "whole-share"):
                account.submit(replace(base, quantity=True))
            with self.assertRaisesRegex(ValueError, "match paper account"):
                account.submit(intent("wrong-market"))
            self.assertEqual(account.apply_quote(quote(1)), ())
            account.submit(base)
            (first_fill,) = account.apply_quote(Quote(
                "KR", "005930", at(1), at(1), ((D("9900"), 8),), ((D("10000"), 1),),
            ))
            self.assertEqual(first_fill.quantity, 1)
            opposite = replace(base, intent_id="exit", side="SELL", quantity=1)
            self.assertEqual(account.submit(opposite).reason, "opposite side already pending")

    def test_process_death_before_and_after_commit_keeps_one_fill(self) -> None:
        script = """
import os
import sys
from datetime import UTC, datetime
from decimal import Decimal
from tosslab.contracts import Quote
from tosslab.paper import PaperAccount

account = PaperAccount(sys.argv[1], "US", Decimal("150"))
if sys.argv[2] == "before":
    account._db.set_trace_callback(lambda sql: os._exit(17) if sql == "COMMIT" else None)
timestamp = datetime(2026, 11, 12, 14, 30, 1, tzinfo=UTC)
account.apply_quote(Quote("US", "AAPL", timestamp, timestamp,
                         ((Decimal("49"), 4),), ((Decimal("50"), 4),)))
os._exit(19)
"""
        for phase, expected_code, committed in (("before", 17, False), ("after", 19, True)):
            with self.subTest(phase=phase):
                path = self.path.with_name(f"{phase}.sqlite")
                entry = intent("entry", limit="50")
                with PaperAccount(path, "US", D("150")) as account:
                    account.submit(entry)
                result = subprocess.run(
                    [sys.executable, "-c", script, str(path), phase],
                    cwd=Path(__file__).resolve().parents[1],
                    capture_output=True,
                    timeout=10,
                    check=False,
                )
                self.assertEqual(result.returncode, expected_code, result.stderr.decode())
                with (
                    PaperAccount(path, "US", D("150")) as reopened,
                    PaperAccount(path, "US", D("150")) as second_reader,
                ):
                    self.assertEqual(reopened.summary().fill_count, int(committed))
                    self.assertEqual(
                        reopened.summary().reserved_cash, D("0" if committed else "100"),
                    )
                    self.assertEqual(len(reopened.apply_quote(quote(1))), int(not committed))
                    self.assertEqual(second_reader.apply_quote(quote(1)), ())
                    self.assertEqual(second_reader.submit(entry).status, "FILLED")
                    self.assertEqual(second_reader.summary().fill_count, 1)
                    self.assertEqual(second_reader.summary().cash, D("50"))


if __name__ == "__main__":
    unittest.main()
