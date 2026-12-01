"""Coverage and eligibility of saved paper account evidence."""

import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from tools.adaptive_journal import AdaptiveJournal
from tools.paper_campaign.evidence import aggregate, compact_rows, observed_coverage
from tools.runtime_audit import RuntimeAudit

START = datetime(2026, 11, 9, 14, 30, tzinfo=UTC)


def account_row(**fields: Any) -> dict[str, Any]:
    return {
        "equity": 1000,
        "initial_equity": 1000,
        "closed": 0,
        "open_positions": 0,
        "pending_intents": 0,
        **fields,
    }


class EvidenceTests(unittest.TestCase):
    def test_held_quote_health_excludes_only_the_affected_pair(self) -> None:
        def session(equity: int, closed: int, eligible: bool) -> dict[str, Any]:
            cash = account_row(equity=equity, closed=closed)
            holding = account_row(
                equity=equity,
                closed=closed,
                open_positions=1,
                comparison_eligible=eligible,
            )
            return {
                "qualified": True,
                "metrics": {
                    "exposed": {"incumbent": cash, "candidate": holding},
                    "healthy": {"incumbent": cash, "candidate": cash},
                },
            }

        stale = session(2000, 4, False)
        recovery = session(1100, 5, True)
        later = session(1210, 7, True)
        first = aggregate([stale])
        self.assertEqual(first["exposed"]["qualified_sessions"], 0)
        self.assertEqual(first["exposed"]["qualified_closed_trades"], 0)
        self.assertEqual(first["exposed"]["qualified_candidate_return_pct_total"], 0)
        self.assertEqual(first["exposed"]["latest"]["candidate"]["equity"], 2000)
        self.assertTrue(first["exposed"]["has_exposure"])
        self.assertEqual(first["healthy"]["qualified_sessions"], 1)
        second = aggregate([stale, recovery])
        self.assertTrue(second["exposed"]["comparison_eligible"])
        self.assertFalse(second["exposed"]["return_baseline_eligible"])
        self.assertEqual(second["exposed"]["qualified_sessions"], 0)
        self.assertEqual(second["exposed"]["qualified_closed_trades"], 0)
        stats = aggregate([stale, recovery, later])
        self.assertEqual(stats["exposed"]["qualified_sessions"], 1)
        self.assertEqual(stats["exposed"]["qualified_closed_trades"], 2)
        self.assertAlmostEqual(stats["exposed"]["qualified_candidate_return_pct_total"], 10)
        self.assertEqual(stats["healthy"]["qualified_sessions"], 3)

    def test_missing_held_quote_health_fails_closed(self) -> None:
        status = {
            "shared_slots": [
                {
                    "slot_id": "slot",
                    "comparison": {
                        "accounts": {
                            "incumbent": {"paper": {"account": account_row()}},
                            "candidate": {"paper": {"account": account_row(open_positions=1)}},
                        }
                    },
                }
            ]
        }
        accounts = compact_rows(status, "USD")["slot"]
        self.assertTrue(accounts["incumbent"]["comparison_eligible"])
        self.assertFalse(accounts["candidate"]["comparison_eligible"])
        self.assertEqual(
            accounts["candidate"]["comparison_exclusions"][0]["reason"], "missing_quote_health"
        )

    def test_live_quote_health_must_cover_the_decision_time(self) -> None:
        earlier = (START - timedelta(seconds=10)).isoformat()
        later = (START + timedelta(seconds=10)).isoformat()
        now = START.isoformat()
        for cut, expiry, reason in (
            (None, later, "missing_quote_health"),
            (later, later, "future_quote_health"),
            (earlier, None, "missing_quote_health"),
            (earlier, earlier, "stale_quote_health"),
            (earlier, now, None),
            (earlier, later, None),
        ):
            with self.subTest(cut=cut, expiry=expiry):
                account = account_row(
                    open_positions=1,
                    comparison_eligible=True,
                    quote_health_as_of=cut,
                    comparison_valid_until=expiry,
                )
                status = {
                    "shared_slots": [
                        {
                            "slot_id": "slot",
                            "comparison": {
                                "accounts": {
                                    "candidate": {
                                        "paper": {
                                            "account": account,
                                        }
                                    }
                                }
                            },
                        }
                    ]
                }
                live = compact_rows(status, "USD", as_of=START)["slot"]["candidate"]
                self.assertEqual(live["comparison_eligible"], reason is None)
                self.assertEqual(live["equity"], 1000)
                self.assertEqual(
                    [item["reason"] for item in live["comparison_exclusions"]],
                    [] if reason is None else [reason],
                )
                close = compact_rows(status, "USD")["slot"]["candidate"]
                self.assertTrue(close["comparison_eligible"])

    def test_coverage_includes_all_books_and_penalizes_silence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "journal.sqlite3"
            with AdaptiveJournal.open(path, {"test": True}, resume=False) as journal:
                for elapsed in (0, 20, 180, 360):
                    at = (START + timedelta(seconds=elapsed)).isoformat()
                    journal.append(
                        {
                            "kind": "book",
                            "received": at,
                            "outputs": {"test": {"accepted_book": True}},
                        }
                    )
                chain = journal.evidence()["chain_sha256"]
                journal.complete()
            coverage = observed_coverage(path, chain, START.timestamp(), START.timestamp() + 420)
            self.assertEqual(coverage["accepted_books"], 4)
            self.assertEqual(coverage["maximum_gap_seconds"], 180)
            self.assertAlmostEqual(coverage["fraction"], 200 / 420)

    def test_evidence_failure_keeps_original_error(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        audit = RuntimeAudit(root / "audit.sqlite3", "fixture")
        with self.assertRaisesRegex(ValueError, "positive interval"):
            observed_coverage(root / "missing", "chain", 100, 100, audit=audit)
        with closing(sqlite3.connect(audit.path)) as db:
            rows = db.execute("SELECT component, code, occurrences FROM runtime_incidents")
            self.assertIn(("evidence", "coverage_failed", 1), rows.fetchall())
