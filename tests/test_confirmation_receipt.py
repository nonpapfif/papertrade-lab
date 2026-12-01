"""Local wall receipt, queue timing and execution observation identity."""

import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

from tests.test_async_layered_paper import kr_event
from tools.account_executor import AccountAction, AccountProtocolError
from tools.paper_market import KR
from tools.run_async_live_validation import Runtime


class WallReceiptTests(unittest.IsolatedAsyncioTestCase):
    def runtime(self) -> Runtime:
        runtime = Runtime(25_000, Mock(), profile="broker-constrained", market=KR)
        self.addAsyncCleanup(runtime.close)
        runtime.regular_window = (0, float("inf"))
        runtime.candidates = ["005930"]
        runtime.features["005930"] = kr_event(0)["feature"]
        return runtime

    async def deliver(
        self, run: Runtime, sequence: int, source: float, receipt: float, processed: float,
        *, bids_only: bool = False, volume: int = 100,
    ) -> None:
        start = datetime.fromisoformat(kr_event(0)["received_at"])
        book = kr_event(0, volume=volume)["book"]
        if bids_only:
            book["asks"] = []
        book["timestamp"] = (start + timedelta(seconds=source)).isoformat()
        received = (start + timedelta(seconds=receipt)).astimezone(UTC).isoformat()
        await run._consume_event({
            "sequence": sequence, "kind": "book", "payload": ["005930", book],
            "received": received, "at": (start + timedelta(seconds=processed)).isoformat(),
        }, 0)

    async def test_queued_confirmation_uses_the_receipt_boundary(self) -> None:
        for receipt, expected in ((0.999999, False), (1, True), (1.000001, True)):
            with self.subTest(receipt=receipt):
                run = self.runtime()
                await self.deliver(run, 1, 0, 0, 0)
                account = run.account
                intent = account.pending[0]
                await self.deliver(run, 2, 0.5, receipt, 2)
                self.assertEqual(bool(account.book.trades), expected)
                if not expected:
                    self.assertEqual(account.pending[0], intent)
                    self.assertEqual(account.reserved_cash, intent.reserved)
                    self.assertEqual(account.times[0], account._books[0]["timestamp"])
                    self.assertFalse(account.outcomes)
                    self.assertFalse(account.book.order_attempts)
                    await self.deliver(run, 3, 2, 2, 3)
                    self.assertEqual(len(account.book.trades), 1)
                    self.assertEqual(len(account.book.order_attempts), 1)

    async def test_early_bids_only_exit_marks_and_observes_without_consuming_depth(self) -> None:
        run = self.runtime()
        await self.deliver(run, 1, 0, 0, 0)
        await self.deliver(run, 2, 1, 1, 1)
        run.features["005930"] = replace(kr_event(0)["feature"], r15=-0.01)
        await self.deliver(run, 3, 2, 2, 2, bids_only=True)
        account = run.account
        intent = account.pending[0]
        await self.deliver(run, 4, 2.5, 2.9, 3.1, bids_only=True, volume=1)
        self.assertEqual(account.pending[0], intent)
        self.assertEqual(account.prices[0], 4995)
        self.assertEqual(account._mark_bases[0], "best_bid")
        side = account.book.liquidity[0]["SELL"]
        self.assertEqual(side[0].isoformat(), kr_event(0)["received_at"].replace(
            "09:00:00", "09:00:02.500000"
        ))
        self.assertFalse(side[1])
        self.assertEqual(len(account.book.trades), 1)
        await self.deliver(run, 5, 3.2, 3.2, 4, bids_only=True, volume=1)
        self.assertEqual(account.outcomes[-1]["status"], "partial")
        self.assertEqual(account.book.liquidity[0]["SELL"][1][4995], (1, 0))
        self.assertEqual(account.book.positions[0].quantity, 3)

    async def test_future_receipt_is_not_a_confirmation(self) -> None:
        run = self.runtime()
        await self.deliver(run, 1, 0, 0, 0)
        await self.deliver(run, 2, 1, 3, 2)
        self.assertTrue(run.account.pending)
        self.assertFalse(run.account.book.order_attempts)
        await self.deliver(run, 3, 2, 3, 4)
        self.assertEqual(len(run.account.book.trades), 1)

    async def test_receipt_before_or_at_decision_cannot_confirm(self) -> None:
        for receipt in (0.5, 1):
            with self.subTest(receipt=receipt):
                run = self.runtime()
                await self.deliver(run, 1, 0, 0, 1)
                await self.deliver(run, 2, 0.25, receipt, 3)
                self.assertTrue(run.account.pending)
                self.assertFalse(run.account.book.order_attempts)
                await self.deliver(run, 3, 2, 2, 4)
                self.assertEqual(len(run.account.book.trades), 1)

    async def test_forward_wall_step_is_indistinguishable_in_recorded_times(self) -> None:
        run = self.runtime()
        await self.deliver(run, 1, 0, 0, 0)
        await self.deliver(run, 2, 0.1, 5, 5)
        self.assertEqual(len(run.account.book.trades), 1)

    def test_missing_or_invalid_publication_receipt_cannot_enter_queue(self) -> None:
        run = self.runtime()
        for receipt in (None, "", "2026-11-05T09:00:01"):
            with self.subTest(receipt=receipt), self.assertRaises(ValueError):
                run.publish("book", ("005930", kr_event(0)["book"]), received=receipt)
        self.assertEqual(run.sequence, 0)
        self.assertTrue(run.queue.empty())

    def test_worker_refuses_missing_or_different_submission_receipt(self) -> None:
        row = kr_event(0)
        for receipt in (None, kr_event(1)["received_at"]):
            payload = {**row, "source_received_at": receipt} if receipt else row
            action = AccountAction("book", payload, row["received_at"])
            with self.assertRaisesRegex(AccountProtocolError, "receipt differs"):
                action.check_book_receipt()
