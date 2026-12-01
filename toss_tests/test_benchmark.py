from __future__ import annotations

import json
import math
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from tosslab.benchmark import _read_workload, run_benchmark

_BASE = datetime(2026, 11, 12, 14, 30, tzinfo=UTC)
_SCHEMA = """
CREATE TABLE market_data_history (
    sequence INTEGER PRIMARY KEY,
    market TEXT NOT NULL,
    kind TEXT NOT NULL,
    parameters TEXT NOT NULL DEFAULT '[]',
    symbol TEXT NOT NULL,
    source_time TEXT NOT NULL,
    received_time TEXT NOT NULL,
    source_epoch REAL NOT NULL,
    received_epoch REAL NOT NULL,
    source_identity TEXT NOT NULL,
    payload TEXT NOT NULL
) STRICT
"""


def _at(second: float) -> datetime:
    return _BASE + timedelta(seconds=second)


def _book(
    db: sqlite3.Connection,
    received: float,
    *,
    source: float | None = None,
    identity: str = "toss-rest",
    market: str = "US",
    symbol: str = "TEST",
    kind: str = "book",
    bid: str | int = "49",
    ask: str | float = "50",
    valid: bool = True,
) -> None:
    source_at = _at(source if source is not None else received)
    received_at = _at(received)
    payload = {
        "symbol": symbol,
        "timestamp": source_at.isoformat(),
        "currency": {"US": "USD", "KR": "KRW"}[market] if valid else "other",
        "bids": [{"price": bid, "volume": 2}],
        "asks": [{"price": ask, "volume": "3"}],
    }
    db.execute(
        """
        INSERT INTO market_data_history (market, kind, symbol, source_time, received_time,
            source_epoch, received_epoch, source_identity, payload)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (market, kind, symbol, source_at.isoformat(), received_at.isoformat(),
         source_at.timestamp(), received_at.timestamp(), identity, json.dumps(payload)),
    )


class BenchmarkTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.archive = Path(temporary.name) / "archive ? #.sqlite"
        self.db = sqlite3.connect(self.archive)
        self.addCleanup(self.db.close)
        self.db.execute(_SCHEMA)

    def test_densest_bin_uses_received_time_ties_bounds_and_row_limit(self) -> None:
        _book(self.db, 63, symbol="later-3")
        _book(self.db, 60, symbol="later-1")
        _book(self.db, 62, symbol="later-2")
        _book(self.db, 3, symbol="first-by-sequence", identity="toss-ws", bid=49, ask=50.25)
        _book(self.db, 3, symbol="second-by-sequence")
        _book(self.db, 1, symbol="first-by-receipt", source=-2)
        _book(self.db, 4, kind="price")
        _book(self.db, 4, identity="other")
        self.db.commit()

        quotes, window = _read_workload(self.archive, -math.inf, math.inf, 2)
        self.assertEqual([q.symbol for q in quotes], ["first-by-receipt", "first-by-sequence"])
        self.assertEqual(quotes[0].source_at, _at(-2))
        self.assertEqual(quotes[1].asks, ((Decimal("50.25"), 3),))
        self.assertEqual(window["minute_start"], _at(0).isoformat())
        self.assertEqual(window["matching_records"], 3)
        self.assertEqual(window["read_by_source"], {"toss-rest": 1, "toss-ws": 1, "toss-websocket": 0})
        self.assertEqual(window["records_truncated"], 1)

        quotes, window = _read_workload(self.archive, _at(2).timestamp(), _at(60).timestamp(), 10)
        self.assertEqual([q.symbol for q in quotes], ["first-by-sequence", "second-by-sequence"])
        self.assertEqual(window["range_start"], _at(2).isoformat())
        self.assertEqual(window["range_end_exclusive"], _at(60).isoformat())
        self.assertEqual(window["matching_records"], 2)

    def test_real_websocket_source_identity_counts_toward_peak(self) -> None:
        _book(self.db, 1, identity="toss-rest")
        _book(self.db, 50, identity="toss-ws")
        _book(self.db, 61, identity="toss-websocket", symbol="first")
        _book(self.db, 62, identity="toss-websocket", symbol="second")
        _book(self.db, 63, identity="toss-websocket", symbol="third")
        _book(self.db, 64, identity="toss-websocket", kind="price")
        self.db.commit()

        quotes, window = _read_workload(self.archive, -math.inf, math.inf, 10)
        self.assertEqual([quote.symbol for quote in quotes], ["first", "second", "third"])
        self.assertEqual(window["minute_start"], _at(60).isoformat())
        self.assertEqual(window["matching_records"], 3)
        self.assertEqual(window["read_by_source"], {"toss-rest": 0, "toss-ws": 0, "toss-websocket": 3})

    def test_read_only_connection_sees_committed_wal_books(self) -> None:
        self.db.execute("PRAGMA journal_mode = WAL")
        self.db.execute("PRAGMA wal_autocheckpoint = 0")
        _book(self.db, 1)
        self.db.commit()
        wal = self.archive.with_name(self.archive.name + "-wal")
        before = (self.archive.read_bytes(), wal.read_bytes())
        quotes, _ = _read_workload(self.archive, -math.inf, math.inf, 10)
        self.assertEqual(len(quotes), 1)
        self.assertEqual((self.archive.read_bytes(), wal.read_bytes()), before)

    def test_checkpointed_wal_archive_in_read_only_directory(self) -> None:
        self.db.execute("PRAGMA journal_mode = WAL")
        _book(self.db, 1)
        self.db.commit()
        self.db.close()
        directory = self.archive.parent
        directory.chmod(0o500)
        try:
            quotes, _ = _read_workload(self.archive, -math.inf, math.inf, 10)
            self.assertEqual(len(quotes), 1)
            self.assertEqual(list(directory.iterdir()), [self.archive])
        finally:
            directory.chmod(0o700)

    def test_cli_replays_identical_workload_through_real_ledger_and_faulting_audit(self) -> None:
        _book(self.db, 1, symbol="SNOW")
        _book(self.db, 2, source=1, symbol="SNOW", identity="toss-ws")
        _book(self.db, 3, source=-3, symbol="SNOW")
        _book(self.db, 4, bid="60", symbol="SNOW")
        _book(self.db, 5, market="KR", symbol="001234", ask=50.25)
        _book(self.db, 6, valid=False)
        _book(self.db, 7, symbol="SNOW")
        for second in range(8, 17):
            _book(self.db, second, source=7, symbol="SNOW")
        self.db.commit()
        before = self.archive.read_bytes()
        output = self.archive.with_name("evidence.json")

        result = subprocess.run(
            [sys.executable, "-m", "tosslab.benchmark", "--archive", str(self.archive),
             "--speed", "1000", "--output", str(output)],
            capture_output=True, text=True, timeout=10,
        )

        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        self.assertEqual(result.stdout, output.read_text(encoding="utf-8"))
        evidence = json.loads(result.stdout)
        self.assertEqual(evidence["scope"], "paper_ledger_microbenchmark")
        self.assertTrue(evidence["checks_passed"])
        self.assertNotIn("SNOW", result.stdout)
        self.assertEqual(evidence["window"]["parse_rejections"], 1)
        self.assertEqual(evidence["window"]["replayed_quotes"], 15)
        baseline, fault = evidence["cases"]
        self.assertEqual((baseline["case"], fault["case"]), ("baseline", "stalled_audit"))
        for case in (baseline, fault):
            self.assertEqual(case["expected_fills"], 3)
            self.assertEqual(case["actual_fills"], 3)
            self.assertEqual(case["returned_fills"], 3)
            self.assertTrue(1 <= case["backlog_max"] <= 15)
            for key in (
                "process_ms", "apply_quote_ms", "queue_wait_ms", "receipt_to_processed_ms",
                "fill_apply_quote_ms",
            ):
                latency = case[key]
                self.assertTrue(0 <= latency["p50"] <= latency["p95"] <= latency["p99"])
        self.assertIsNone(baseline["audit"])
        audit = fault["audit"]
        self.assertGreater(audit["failed"], 0)
        self.assertGreater(audit["dropped"], 0)
        self.assertFalse(audit["worker_alive"])
        self.assertEqual(fault["audit_events"], 16)
        self.assertEqual(audit["failed"] + audit["dropped"] + audit["recorded"], 16)
        self.assertEqual(self.archive.read_bytes(), before)

    def test_rejects_empty_range_and_missing_archive(self) -> None:
        with self.assertRaisesRegex(ValueError, "No Toss book records"):
            run_benchmark(self.archive)
        missing = self.archive.with_name("missing.sqlite")
        with self.assertRaises(sqlite3.OperationalError):
            run_benchmark(missing)
        self.assertFalse(missing.exists())
        with self.assertRaisesRegex(ValueError, "start < end"):
            run_benchmark(self.archive, start=_at(10), end=_at(10))

    def test_cli_does_not_overwrite_existing_output(self) -> None:
        _book(self.db, 1)
        self.db.commit()
        output = self.archive.with_name("existing.json")
        output.write_text("preserve", encoding="utf-8")
        result = subprocess.run(
            [sys.executable, "-m", "tosslab.benchmark", "--archive", str(self.archive),
             "--output", str(output)],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(output.read_text(encoding="utf-8"), "preserve")
