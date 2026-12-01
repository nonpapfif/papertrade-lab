"""Coverage and eligibility of saved paper account evidence."""

import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from tools.paper_campaign.evidence import account_eligible, compact_rows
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
    def test_held_and_flat_account_eligibility(self) -> None:
        self.assertFalse(account_eligible(account_row(open_positions=1, comparison_eligible=False)))
        self.assertTrue(account_eligible(account_row(open_positions=1, comparison_eligible=True)))
        self.assertTrue(account_eligible(account_row()))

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

    def test_audit_operation_keeps_original_error(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        audit = RuntimeAudit(root / "audit.sqlite3", "fixture")
        with (
            self.assertRaisesRegex(ValueError, "positive interval"),
            audit.operation("evidence", "coverage_failed"),
        ):
            raise ValueError("positive interval")
        with closing(sqlite3.connect(audit.path)) as db:
            rows = db.execute("SELECT component, code, occurrences FROM runtime_incidents")
            self.assertIn(("evidence", "coverage_failed", 1), rows.fetchall())
