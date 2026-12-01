"""Reject retired repair flags and preserve journals across source changes."""

import asyncio
import contextlib
import io
import sys
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock, patch

from tools import run_async_live_validation as runner
from tools import schedule_async_live_validation as scheduler
from tools.adaptive_journal import AdaptiveJournal, JournalError, read_status
from tools.shared_feed_slots import SharedFeedSlots
from tools.slot_control import SlotControl


class IdentityTests(unittest.TestCase):
    def test_retired_cli_flags_are_refused_before_io(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for entry, flag in ((runner.main, "--repair-approval"), (scheduler.main, "--repair")):
            stderr = io.StringIO()
            with (
                self.subTest(flag=flag),
                patch.object(sys, "argv", ["fixture", "--output", str(root / "output"),
                                          flag, str(root / "missing")]),
                patch.object(runner, "campaign") as campaign,
                patch.object(scheduler, "run_schedule") as schedule,
                patch.object(AdaptiveJournal, "open") as opened,
                contextlib.redirect_stderr(stderr),
                self.assertRaises(SystemExit) as rejected,
            ):
                entry()
            self.assertEqual(rejected.exception.code, 2)
            self.assertIn("unrecognized arguments: " + flag, stderr.getvalue())
            campaign.assert_not_called()
            schedule.assert_not_called()
            opened.assert_not_called()
            self.assertEqual(list(root.iterdir()), [])

    def test_normal_resume_preserves_old_journal_and_replay_checks_outputs(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = root / "fixture.sqlite3"
        identity = {"source_sha256": {"former.py": "fixture"}, "execution_liquidity_version": 1}
        with AdaptiveJournal.open(path, identity, resume=False) as journal:
            journal.append({
                "kind": "clock", "sequence": 1, "payload": None, "received": 0,
                "at": datetime.now(UTC).isoformat(), "checkpoints": {"unexpected": {}},
            })
        original = path.read_bytes(), read_status(path)
        changes: list[dict[str, object]] = [{"source_sha256": {}}, {"execution_liquidity_version": 2}]
        for changed in changes:
            with (
                self.subTest(changed=changed), self.assertRaisesRegex(JournalError, "identity"),
                AdaptiveJournal.open(path, {**identity, **changed}, resume=True),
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
