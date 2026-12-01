"""Verify approval at the runner CLI and preserve journals across source changes."""

import asyncio
import contextlib
import io
import sys
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

from papertrade.jsonio import atomic_json
from tools import run_async_live_validation as runner
from tools.adaptive_journal import AdaptiveJournal, JournalError, read_status
from tools.shared_feed_slots import SharedFeedSlots
from tools.slot_control import SlotControl


class IdentityTests(unittest.TestCase):
    def test_cli_refuses_invalid_repair_before_opening_a_journal(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        approval = root / "engineering-recovery" / "restart.json"
        journal = root / "schedule" / "journal.sqlite3"
        cutoff = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
        common = ["runner", "--output", str(root), "--adaptive", "--end-at", cutoff,
                  "--profile", "broker-constrained"]
        cases = [
            (["--journal", str(journal)], approval, SystemExit),
            (["--resume"], approval, SystemExit),
            (["--journal", str(journal), "--resume"], root / "other.json", RuntimeError),
            (["--journal", str(journal), "--resume"], approval, FileNotFoundError),
        ]
        with (
            patch.object(runner, "campaign") as campaign,
            patch.object(AdaptiveJournal, "open") as opened,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            for flags, path, error in cases:
                with (
                    self.subTest(flags=flags, path=path),
                    patch.object(sys, "argv", [*common, *flags, "--repair-approval", str(path)]),
                    self.assertRaises(error),
                ):
                    runner.main()
            atomic_json(approval, {"source_commit": "mismatched"})
            atomic_json(approval.parent / "engineering-job" / "exit.json", {"returncode": 0})
            atomic_json(approval.parent / "supervisor" / "status.json", {"phase": "blocked"})
            with (
                patch.object(sys, "argv", [*common, "--resume", "--journal", str(journal),
                                           "--repair-approval", str(approval)]),
                self.assertRaisesRegex(RuntimeError, "published source"),
            ):
                runner.main()
            campaign.assert_not_called()
            opened.assert_not_called()

    def test_normal_resume_preserves_old_journal_and_replay_checks_outputs(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = root / "fixture.sqlite3"
        identity = {"source_sha256": {"former.py": "fixture"}}
        with AdaptiveJournal.open(path, identity, resume=False) as journal:
            journal.append({
                "kind": "clock", "sequence": 1, "payload": None, "received": 0,
                "at": datetime.now(UTC).isoformat(), "checkpoints": {"unexpected": {}},
            })
        original = path.read_bytes(), read_status(path)
        with self.assertRaisesRegex(JournalError, "identity"), AdaptiveJournal.open(
            path, {"source_sha256": {}}, resume=True
        ):
            self.fail("Unexpected resume")
        self.assertEqual((path.read_bytes(), read_status(path)), original)
        with (
            AdaptiveJournal.open(path, identity, resume=True) as journal,
            SlotControl.open(root / "slots", initialize=True) as control,
        ):
            slots = SharedFeedSlots(Mock(), runner.subscription_set, Mock(), journal, control)
            with self.assertRaisesRegex(JournalError, "replay diverged"):
                asyncio.run(slots.restore())
