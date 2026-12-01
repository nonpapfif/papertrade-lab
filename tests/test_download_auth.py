"""Offline authentication checks at the downloader entry points and dispatch boundary."""

from __future__ import annotations

import hashlib
import io
import json
import os
import signal
import threading
import time
import unittest
import urllib.error
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from email.message import Message
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, ClassVar
from unittest.mock import Mock, PropertyMock, patch

from papertrade.api import MarketClient
from papertrade.core import Settings
from tools import download_market_day as day
from tools import download_market_month as month
from tools.download_client import CACHE_ERROR, PROVIDER_ERROR, DownloadAuthError, DownloadClient

CANDLES = "/api/v1/candles"


class DownloadAuthTests(unittest.TestCase):
    def setUp(self) -> None:
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        old_mask = os.umask(0o077)
        self.addCleanup(os.umask, old_mask)
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.directory = self.root / "credentials"
        self.directory.mkdir(mode=0o700)
        self.cache = self.directory / "TOSS_ACCESS_TOKEN.json"
        self.ident = self.directory / "TOSS_CLIENT_ID"
        self.ident.write_text("fixture")
        self.ident.chmod(0o600)
        self.settings = Settings(self.root, {"limits": {"minimum_request_interval": 0}})
        self.enterContext(
            patch.object(
                Settings, "secrets_dir", new_callable=PropertyMock, return_value=self.directory
            )
        )
        self.transport = Mock()
        self.enterContext(
            patch("urllib.request.build_opener", side_effect=lambda *a: Mock(open=self.transport))
        )
        self.data = {
            "expires_at": time.time() + 3600,
            "access_token": "fake",
            "client_digest": hashlib.sha256(b"fixture").hexdigest(),
        }
        self.write(self.data)

    def write(self, data: Any) -> None:
        pending = self.directory / "other-process.tmp"
        pending.write_text(json.dumps(data))
        pending.chmod(0o600)
        pending.replace(self.cache)

    def snapshot(self) -> dict[str, Any]:
        return {
            p.name: (p.read_bytes(), p.stat().st_mode, p.stat().st_mtime_ns)
            for p in self.directory.iterdir()
        }

    def test_cache_validation(self) -> None:
        for field, values in (
            ("expires_at", (False, True, 0, 1119, 1120, float("nan"), float("inf"), "1200")),
            ("access_token", ("", None, "one two", "a\tb", "a\nb", "a\rb", "\uac00", "\x7f")),
            ("client_digest", ("wrong", None)),
        ):
            for value in values:
                with self.subTest(field=field, value=value):
                    self.write({**self.data, field: value})
                    before = self.snapshot()
                    with (
                        patch("time.time", return_value=1000),
                        self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
                    ):
                        DownloadClient(self.settings).get(CANDLES)
                    self.assertEqual(self.snapshot(), before)
        self.write({**self.data, "expires_at": 1121})
        with patch("time.time", return_value=1000):
            self.assertEqual(DownloadClient(self.settings).access_token(), "fake")
        self.transport.assert_not_called()

    def test_invalid_files(self) -> None:
        for kind in ("missing", "json", "type", "link", "mode", "directory", "owner", "id_link"):
            with self.subTest(kind=kind):
                self.write(self.data)
                if kind == "missing":
                    self.cache.unlink()
                elif kind == "json":
                    self.cache.write_text("{")
                elif kind == "type":
                    self.write([])
                elif kind == "link":
                    self.cache.unlink()
                    self.cache.symlink_to(self.ident)
                elif kind == "mode":
                    self.cache.chmod(0o644)
                elif kind == "directory":
                    self.directory.chmod(0o755)
                elif kind == "id_link":
                    self.ident.unlink()
                    self.ident.symlink_to(self.cache)
                with (
                    patch("os.getuid", return_value=os.getuid() + (kind == "owner")),
                    self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
                ):
                    DownloadClient(self.settings).get(CANDLES)
                self.directory.chmod(0o700)
        self.transport.assert_not_called()

    def test_atomic_replacement_after_descriptor_open(self) -> None:
        client = DownloadClient(self.settings)
        original = os.open
        opened = []

        def read(path: Path, flags: int, *args: Any) -> int:
            opened.append(path.name)
            self.assertEqual(flags, os.O_RDONLY | os.O_NOFOLLOW)
            fd = original(path, flags, *args)
            if path == self.cache and opened.count(path.name) == 1:
                self.write({**self.data, "access_token": "replacement"})
            return fd

        with patch("os.open", side_effect=read):
            self.assertEqual(client.access_token(), "fake")
            self.assertEqual(client.access_token(), "replacement")
        self.assertEqual(opened, [self.ident.name, self.cache.name] * 2)

    def test_start_and_status_at_both_entry_points(self) -> None:
        self.cache.unlink()
        for module in (day, month):
            output = self.root / module.__name__
            args = ["test", "--root", str(self.root), "--output", str(output)]
            args += (
                ["--date", "2026-10-01"]
                if module is day
                else ["--month", "2026-10", "--through", "2026-10-01", "--seed", "test"]
            )
            buf = io.StringIO()
            with (
                patch("sys.argv", args),
                patch.object(Settings, "load", return_value=self.settings),
                redirect_stdout(buf),
            ):
                if module is day:
                    self.assertEqual(day.main(), 1)
                else:
                    with self.assertRaises(SystemExit) as ex:
                        month.main()
                    self.assertEqual(ex.exception.code, 1)
            self.assertIn(CACHE_ERROR, buf.getvalue())
            self.assertNotIn(str(self.directory), buf.getvalue())
            self.assertFalse(output.exists())
            with patch("sys.argv", args + ["--status"]), patch.object(Settings, "load") as load:
                with self.assertRaises((FileNotFoundError, day.sqlite3.OperationalError)):
                    module.main()
                load.assert_not_called()
        self.transport.assert_not_called()

    def test_no_token_mutators_or_oauth(self) -> None:
        client = DownloadClient(self.settings)
        before = self.snapshot()
        for fn, args in (
            (MarketClient._request, ("POST", "/oauth2/token")),
            (MarketClient.access_token, ()),
            (MarketClient._invalidate_token, ()),
            (DownloadClient._invalidate_token, ()),
        ):
            with self.subTest(fn=fn), self.assertRaises(DownloadAuthError):
                fn(client, *args)
        self.assertEqual(self.snapshot(), before)
        self.transport.assert_not_called()

    def test_expiry_between_validation_and_admission(self) -> None:
        self.write({**self.data, "expires_at": 1121})
        client = DownloadClient(self.settings)
        with patch("time.time", return_value=1000):
            client.access_token()
        from urllib.request import Request

        with (
            patch("time.time", return_value=1001),
            self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
        ):
            client._open(Request("https://fixture.invalid/api/v1/candles"), 15)
        self.transport.assert_not_called()

    def test_stop_precedes_close_and_new_admission(self) -> None:
        for status in (401, 403):
            for code in ("expired-token", "invalid-token", "token-revoked", "unknown"):
                with self.subTest(status=status, code=code):
                    gate = month.RateGate(10)
                    first = month.GatedClient(self.settings, gate, gate.observe)
                    other = month.GatedClient(self.settings, gate, gate.observe)
                    before = self.snapshot()
                    body = Mock()

                    def close(gate: month.RateGate = gate, other: DownloadClient = other) -> None:
                        self.assertEqual(gate.admission.reason, PROVIDER_ERROR)
                        with self.assertRaises(DownloadAuthError):
                            other.get(CANDLES)

                    body.close.side_effect = close
                    self.transport.reset_mock()
                    self.transport.side_effect = urllib.error.HTTPError(
                        "https://fixture.invalid", status, code, Message(), body
                    )
                    with self.assertRaisesRegex(DownloadAuthError, PROVIDER_ERROR):
                        first.get(CANDLES)
                    body.read.assert_not_called()
                    self.assertEqual(self.transport.call_count, 1)
                    self.assertEqual(self.snapshot(), before)

    def test_admitted_header_waits_overlap_and_later_worker_is_refused(self) -> None:
        gate = month.RateGate(10)
        workers = [month.GatedClient(self.settings, gate, gate.observe) for _ in range(3)]
        admitted = threading.Barrier(2, timeout=5)
        stopped = threading.Event()
        original = workers[2].opener.open
        paused = threading.Event()
        resume = threading.Event()

        def check(*args: Any, **kwargs: Any) -> Any:
            paused.set()
            self.assertTrue(resume.wait(5))
            return original(*args, **kwargs)

        class Response(io.BytesIO):
            status = 200
            headers: ClassVar[dict[str, str]] = {}

        def transport(request: Any, timeout: int) -> Any:
            admitted.wait()
            if "winner" in request.full_url:
                self.assertTrue(stopped.wait(5))
                return Response(b'{"result":{}}')
            raise urllib.error.HTTPError(request.full_url, 401, "denied", Message(), io.BytesIO())

        self.transport.side_effect = transport

        def queued() -> None:
            threading.current_thread().name = "before-admission"
            with self.assertRaises(DownloadAuthError):
                workers[2].get(CANDLES)

        with (
            patch.object(gate, "reserve"),
            patch.object(workers[2].opener, "open", side_effect=check),
        ):
            with ThreadPoolExecutor(3) as pool:
                late = pool.submit(queued)
                self.assertTrue(paused.wait(5))
                ok = pool.submit(workers[0].get, CANDLES, symbol="winner")
                reject = pool.submit(workers[1].get, CANDLES)
                try:
                    with self.assertRaises(DownloadAuthError):
                        reject.result(5)
                finally:
                    stopped.set()
                    resume.set()
                self.assertEqual(ok.result(5), {})
                late.result(5)
            with self.assertRaises(DownloadAuthError):
                workers[0].get(CANDLES)
        self.assertEqual(self.transport.call_count, 2)

    def test_expiry_after_dispatch_wait_and_on_retry(self) -> None:
        for status in (429, 503, None):
            with self.subTest(status=status):
                self.write(self.data)
                output = self.root / str(status)
                downloader = day.Downloader(self.settings, output, "2026-10-01")
                self.addCleanup(downloader.close)
                self.transport.reset_mock()
                err = (
                    urllib.error.URLError("offline")
                    if status is None
                    else urllib.error.HTTPError(
                        "https://fixture.invalid", status, "", Message(), io.BytesIO(b"{}")
                    )
                )
                self.transport.side_effect = err
                waits = iter((False, True))

                def wait(waits: Iterator[bool] = waits) -> None:
                    if next(waits):
                        self.write({**self.data, "expires_at": time.time() + 119})

                with (
                    patch.object(downloader, "wait", side_effect=wait),
                    patch.object(downloader.client, "_reserve"),
                    redirect_stdout(io.StringIO()),
                    self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
                ):
                    downloader.request(CANDLES)
                self.assertEqual(self.transport.call_count, 1)
                self.assertGreater(downloader.meta("next_request_at"), time.time())

        self.write(self.data)
        gate = month.RateGate(5)
        client = month.GatedClient(self.settings, gate, gate.observe)
        with (
            patch.object(gate, "reserve", side_effect=self.cache.unlink),
            self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
        ):
            client.get(CANDLES)
        self.assertEqual(self.transport.call_count, 1)

    def test_worker_stop_preserves_day_and_month_cursors(self) -> None:
        # A real month starts from a tiny synthetic seed. Calendar requests use
        # the controller; the one candle request uses the thread-local client.
        seed = self.root / "seed.sqlite3"
        with day.sqlite3.connect(seed) as db:
            db.executescript(day.SCHEMA)
            db.executemany(
                "INSERT INTO metadata VALUES (?,?)",
                [("state", '"complete"'), ("universe_captured_at", '"fixture"')],
            )
            db.execute(
                "INSERT INTO symbols(market,symbol,name,before_query) VALUES "
                "('US','TEST','sample','2026-10-01T18:00:00Z')"
            )
        paths = []

        class Response(io.BytesIO):
            status = 200
            headers: ClassVar[dict[str, str]] = {}

        def open_request(request: Any, timeout: int) -> Response:
            path = request.selector.split("?")[0]
            paths.append(path)
            if path == CANDLES:
                raise urllib.error.HTTPError(request.full_url, 401, "", Message(), io.BytesIO())
            today: dict[str, Any] = {"date": "2026-10-01"}
            if path.endswith("US"):
                today["regularMarket"] = {
                    "startTime": "2026-10-01T14:00:00Z",
                    "endTime": "2026-10-01T18:00:00Z",
                }
            return Response(json.dumps({"result": {"today": today}}).encode())

        self.transport.side_effect = open_request
        output = self.root / "month"
        args = [
            "month",
            "--root",
            str(self.root),
            "--output",
            str(output),
            "--seed",
            str(seed),
            "--month",
            "2026-10",
            "--through",
            "2026-10-01",
        ]
        before = self.snapshot()
        with (
            patch("sys.argv", args),
            patch.object(Settings, "load", return_value=self.settings),
            patch.object(month.RateGate, "reserve"),
            redirect_stdout(io.StringIO()),
            self.assertRaises(SystemExit) as ex,
        ):
            month.main()
        self.assertEqual(ex.exception.code, 1)
        self.assertEqual(
            paths, ["/api/v1/market-calendar/KR", "/api/v1/market-calendar/US", CANDLES]
        )
        self.assertEqual(self.snapshot(), before)
        saved = json.loads((output / "status.json").read_text())
        self.assertEqual((saved["state"], saved["message"]), ("blocked", PROVIDER_ERROR))
        dataset = self.root / "state/datasets/2026-10-01"
        with day.sqlite3.connect(dataset / "market.sqlite3") as db:
            self.assertEqual(
                db.execute("SELECT pages,bars,status FROM symbols").fetchone(), (0, 0, "pending")
            )
        self.cache.unlink()
        self.transport.reset_mock()
        with (
            patch("sys.argv", args + ["--resume-blocked"]),
            patch.object(Settings, "load", return_value=self.settings),
            redirect_stdout(io.StringIO()),
            self.assertRaises(SystemExit),
        ):
            month.main()
        self.transport.assert_not_called()

    def test_separate_processes_never_write_or_lock_the_cache(self) -> None:
        import subprocess
        import sys

        script = """
import os, sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.error import HTTPError
from email.message import Message
from io import BytesIO
from tools.download_client import DownloadAuthError, DownloadClient
directory = Path(sys.argv[1])
opened = []
def audit(event, args):
    if event == 'open' and isinstance(args[0], str) and Path(args[0]).parent == directory:
        opened.append(Path(args[0]).name)
        assert args[2] & (os.O_ACCMODE | os.O_CREAT | os.O_TRUNC) == 0
    if event in ('os.remove', 'os.rename', 'os.chmod', 'fcntl.flock'):
        raise AssertionError(event)
sys.addaudithook(audit)
client = DownloadClient(SimpleNamespace(secrets_dir=directory, get=lambda *args: 0))
assert client.access_token() == 'fake'
client.open_transport = Mock(side_effect=HTTPError('https://fixture.invalid', 401, '', Message(), BytesIO()))
try:
    client.get('/api/v1/candles')
except DownloadAuthError:
    pass
else:
    raise AssertionError('401 accepted')
assert client.open_transport.call_count == 1
assert opened == ['TOSS_CLIENT_ID', 'TOSS_ACCESS_TOKEN.json'] * 2
"""
        before = self.snapshot()
        with ThreadPoolExecutor(2) as pool:
            runs = [
                pool.submit(
                    subprocess.run,
                    [sys.executable, "-c", script, str(self.directory)],
                    capture_output=True,
                    timeout=10,
                )
                for _ in range(2)
            ]
            for result in runs:
                proc = result.result()
                self.assertEqual(proc.returncode, 0, proc.stderr.decode())
        self.assertEqual(self.snapshot(), before)

    def test_existing_day_cli_stop_and_interrupted_restart(self) -> None:
        output = self.root / "day"
        args = ["day", "--root", str(self.root), "--output", str(output), "--date", "2026-10-01"]
        self.transport.side_effect = KeyboardInterrupt
        with (
            patch("sys.argv", args),
            patch.object(Settings, "load", return_value=self.settings),
            redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(day.main(), 0)
        self.assertEqual(json.loads((output / "status.json").read_text())["state"], "paused")
        self.write({**self.data, "expires_at": 1})
        with (
            patch("sys.argv", args),
            patch.object(Settings, "load", return_value=self.settings),
            redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(day.main(), 1)
        self.assertEqual(self.transport.call_count, 1)
        self.write(self.data)
        body = Mock()
        body.close.side_effect = KeyboardInterrupt
        self.transport.side_effect = urllib.error.HTTPError(
            "https://fixture.invalid", 401, "unsafe fixture text", Message(), body
        )
        with (
            patch("sys.argv", args),
            patch.object(Settings, "load", return_value=self.settings),
            patch.object(day.Downloader, "wait"),
            redirect_stdout(io.StringIO()) as printed,
        ):
            self.assertEqual(day.main(), 1)
        self.assertEqual(self.transport.call_count, 2)
        self.assertNotIn("unsafe fixture text", printed.getvalue())
        saved = json.loads((output / "status.json").read_text())
        self.assertEqual(saved["state"], "blocked")
        self.assertEqual(saved["last_event"]["kind"], "authentication_stopped")

    def test_admissions_do_not_reopen_after_late_responses(self) -> None:
        for late in (200, 401, 429, 503, None):
            with self.subTest(late=late):
                self.check_late_response(late)

    def check_late_response(self, late: int | None) -> None:
        class Response(io.BytesIO):
            status = 200
            headers: ClassVar[dict[str, str]] = {}

        gate = month.RateGate(5)
        clients = [month.GatedClient(self.settings, gate, gate.observe) for _ in range(3)]
        others_admitted = threading.Barrier(3, timeout=5)
        stopped = threading.Event()
        calls = []

        def transport(request: Any, timeout: int, status: int | None = late) -> Response:
            symbol = request.full_url.split("=")[-1]
            calls.append(symbol)
            others_admitted.wait()
            if symbol == "reject":
                raise urllib.error.HTTPError(request.full_url, 401, "", Message(), io.BytesIO())
            if not stopped.wait(5):
                raise AssertionError("Refusal was not reported")
            if status is None:
                raise urllib.error.URLError("offline")
            if status != 200:
                raise urllib.error.HTTPError(request.full_url, status, "", Message(), io.BytesIO())
            return Response(b'{"result":{}}')

        self.transport.side_effect = transport
        with ThreadPoolExecutor(3) as pool, patch.object(gate, "reserve"):
            futures = [
                pool.submit(client.get, CANDLES, symbol=symbol)
                for client, symbol in zip(clients, ("reject", "a", "b"), strict=True)
            ]
            try:
                with self.assertRaises(DownloadAuthError):
                    futures[0].result(5)
            finally:
                stopped.set()
            for future in futures[1:]:
                if late == 200:
                    self.assertEqual(future.result(5), {})
                else:
                    with self.assertRaises((day.ApiError, DownloadAuthError)):
                        future.result(5)
            for client in clients:
                with self.assertRaisesRegex(DownloadAuthError, PROVIDER_ERROR):
                    client.get(CANDLES)
        self.assertCountEqual(calls, ["reject", "a", "b"])
        if late == 429:
            self.assertGreater(gate.cooldowns["MARKET_DATA_CHART"], time.time())

    def test_cache_only_transport_keeps_redirect_refusal(self) -> None:
        from papertrade.api import NoRedirect

        factory = self.enterContext(patch("urllib.request.build_opener"))
        DownloadClient(self.settings)
        _, redirect = factory.call_args.args
        self.assertIsInstance(redirect, NoRedirect)
        self.assertIsNone(
            redirect.redirect_request(None, None, 302, "", {}, "https://fixture.invalid")
        )

    def test_early_oauth_refusal_and_invalidation_stop(self) -> None:
        client = DownloadClient(self.settings)
        with patch.object(client, "_reserve") as reserve, self.assertRaises(DownloadAuthError):
            MarketClient._request(client, "POST", "/oauth2/token", form={})
        reserve.assert_not_called()
        with self.assertRaises(DownloadAuthError):
            client._invalidate_token()
        with self.assertRaisesRegex(DownloadAuthError, PROVIDER_ERROR):
            client.get(CANDLES)
        self.transport.assert_not_called()

    def test_cache_failure_wakes_no_later_than_gate_wait(self) -> None:
        gate = month.RateGate(5)
        gate.defer("MARKET_DATA_CHART", 1000)
        client = month.GatedClient(self.settings, gate, gate.observe)
        waits = []

        def waiting(timeout: float) -> None:
            waits.append(timeout)
            gate.admission.stop(CACHE_ERROR)

        with (
            patch.object(gate.condition, "wait", side_effect=waiting),
            self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
        ):
            client.get(CANDLES)
        self.assertEqual(waits, [0.25])
        self.transport.assert_not_called()

    def test_admitted_worker_may_open_after_refusal(self) -> None:
        gate = month.RateGate(5)
        earlier = month.GatedClient(self.settings, gate, gate.observe)
        refusing = month.GatedClient(self.settings, gate, gate.observe)
        admitted = threading.Event()
        released = threading.Event()
        original = gate.admission.check
        count = 0

        def check(expiry: float | None = None) -> None:
            nonlocal count
            original(expiry)
            if threading.current_thread().name.startswith("earlier") and expiry is not None:
                count += 1
                if count == 2:
                    admitted.set()
                    self.assertTrue(released.wait(5))

        self.transport.side_effect = lambda request, timeout: self.reject(request.full_url)
        with (
            ThreadPoolExecutor(1, thread_name_prefix="earlier") as pool,
            patch.object(gate.admission, "check", side_effect=check),
            patch.object(gate, "reserve"),
        ):
            future = pool.submit(earlier.get, CANDLES, symbol="earlier")
            try:
                self.assertTrue(admitted.wait(5))
                with self.assertRaises(DownloadAuthError):
                    refusing.get(CANDLES, symbol="refusing")
                self.assertEqual(self.transport.call_count, 1)
            finally:
                released.set()
            with self.assertRaises(DownloadAuthError):
                future.result(5)
        self.assertEqual(
            [c.args[0].full_url.split("=")[-1] for c in self.transport.call_args_list],
            ["refusing", "earlier"],
        )

    @staticmethod
    def reject(url: str) -> None:
        raise urllib.error.HTTPError(url, 401, "", Message(), io.BytesIO())

    def test_directory_symlink_and_foreign_file_owner(self) -> None:
        alias = self.root / "alias"
        alias.symlink_to(self.directory, target_is_directory=True)
        with (
            patch.object(Settings, "secrets_dir", new_callable=PropertyMock, return_value=alias),
            self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
        ):
            DownloadClient(self.settings).get(CANDLES)
        from types import SimpleNamespace

        original = os.fstat

        def foreign(fd: int) -> Any:
            info = original(fd)
            if info.st_ino == self.cache.stat().st_ino:
                return SimpleNamespace(st_uid=info.st_uid + 1, st_mode=info.st_mode)
            return info

        with (
            patch("os.fstat", side_effect=foreign),
            self.assertRaisesRegex(DownloadAuthError, CACHE_ERROR),
        ):
            DownloadClient(self.settings).get(CANDLES)
        self.transport.assert_not_called()

    def test_parallel_shutdown_keeps_late_server_cooldown(self) -> None:
        gate = month.RateGate(10)
        collector = month.ParallelDay(
            self.settings, self.root / "parallel", "2026-10-01", self.root / "seed", gate, 2
        )
        self.addCleanup(collector.close)
        cursor = "2026-10-02T00:00:00Z"
        with collector.db:
            collector.set_meta("initialized", True)
            collector.db.executemany(
                "INSERT INTO symbols(market,symbol,name,before_query) VALUES ('US',?,?,?)",
                [(s, s, cursor) for s in ("A", "B", "C")],
            )
        in_flight = threading.Barrier(2, timeout=5)
        stopped = threading.Event()
        body = Mock()
        body.close.side_effect = stopped.set
        deadline = time.time() + 599

        def opened(request: Any, timeout: int) -> None:
            in_flight.wait()
            if "symbol=A" in request.selector:
                raise urllib.error.HTTPError(request.full_url, 401, "", Message(), body)
            self.assertTrue(stopped.wait(5))
            headers = Message()
            headers["Retry-After"] = "600"
            raise urllib.error.HTTPError(request.full_url, 503, "", headers, io.BytesIO())

        self.transport.side_effect = opened
        with patch.object(gate, "reserve"), redirect_stdout(io.StringIO()), (
            self.assertRaisesRegex(DownloadAuthError, PROVIDER_ERROR)
        ):
            collector.run()
        self.assertGreater(gate.cooldowns["MARKET_DATA_CHART"], deadline)
        self.assertEqual(self.transport.call_count, 2)
        self.assertEqual(collector.meta("state"), "blocked")
        self.assertEqual([tuple(r) for r in collector.db.execute(
            "SELECT pages,before_query FROM symbols"
        )], [(0, cursor)] * 3)
