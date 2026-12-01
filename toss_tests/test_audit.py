from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from threading import Event
from unittest.mock import patch

from tosslab.audit import AuditStatus, ErrorAudit


class AuditTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "errors.jsonl"

    def test_idle_has_no_audit_file(self) -> None:
        audit = ErrorAudit(self.path)
        self.assertEqual(audit.close(), AuditStatus(0, 0, 0, 0, False))
        self.assertFalse(self.path.exists())

    def test_repeated_errors_are_aggregated_without_leaking_messages(self) -> None:
        audit = ErrorAudit(self.path, capacity=1)
        self.addCleanup(audit.close)
        for _ in range(10_000):
            audit.record("KR", "prices", ValueError("SECRET_ACCESS_TOKEN"))
        self.assertEqual(audit.close(), AuditStatus(10_000, 0, 0, 0, False))
        raw = self.path.read_text(encoding="utf-8")
        self.assertNotIn("SECRET_ACCESS_TOKEN", raw)
        rows = [json.loads(line) for line in raw.splitlines()]
        self.assertEqual(sum(row["occurrences"] for row in rows), 10_000)
        self.assertLess(len(rows), 100)
        for row in rows:
            self.assertEqual((row["market"], row["operation"], row["kind"]), (
                "KR", "prices", "ValueError",
            ))
            self.assertLessEqual(
                datetime.fromisoformat(row["first_at"]),
                datetime.fromisoformat(row["last_at"]),
            )

        reopened = ErrorAudit(self.path)
        reopened.record("US", "calendar", "SECRET_REFRESH_TOKEN")
        self.assertEqual(reopened.close(), AuditStatus(1, 0, 0, 0, False))
        appended = self.path.read_text(encoding="utf-8")
        self.assertTrue(appended.startswith(raw))
        self.assertNotIn("SECRET_REFRESH_TOKEN", appended)
        self.assertEqual(json.loads(appended.splitlines()[-1])["kind"], "ReportedError")

    def test_distinct_overflow_and_bounded_close_while_writer_is_blocked(self) -> None:
        audit = ErrorAudit(self.path, capacity=1)
        entered, release = Event(), Event()
        self.addCleanup(audit.close)
        self.addCleanup(release.set)
        append = audit._append

        def blocked_append(batch: dict) -> None:
            entered.set()
            if not release.wait(2):
                raise OSError("Test did not release the writer")
            append(batch)

        with patch.object(audit, "_append", side_effect=blocked_append):
            audit.record("US", "prices", ValueError())
            self.assertTrue(entered.wait(1))
            audit.record("US", "prices", ValueError())
            audit.record("US", "prices", TypeError())
            status = audit.close(timeout=0)
            self.assertEqual(status, AuditStatus(0, 1, 0, 2, True))
            audit.record("US", "prices", ValueError())
            release.set()
            self.assertEqual(audit.close(), AuditStatus(2, 2, 0, 0, False))

    def test_storage_failures_count_every_unpersisted_event(self) -> None:
        audit = ErrorAudit(self.path / "missing-parent.jsonl")
        self.addCleanup(audit.close)
        with self.assertLogs("tosslab.audit", level="ERROR") as log:
            audit.record("KR", "prices", TypeError("authentication token"))
            audit.record("KR", "prices", TypeError("authentication token"))
            self.assertEqual(audit.close(), AuditStatus(0, 0, 2, 0, False))
        self.assertIn("FileNotFoundError", log.output[0])
        self.assertNotIn("authentication token", log.output[0])


if __name__ == "__main__":
    unittest.main()
