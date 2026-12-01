"""Synthetic entry-point, evidence and retention tests for the historical probe."""

from __future__ import annotations

import io
import json
import shutil
import tempfile
import time
import unittest
import urllib.error
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
from email.message import Message
from pathlib import Path
from typing import Any, ClassVar
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

from papertrade.core import Settings
from tools import probe_bar_history as probe

CHECK_SOURCE = probe.source
SECRET = "synthetic-private-marker"
AS_OF = "2026-12-02T00:00:00+00:00"


def stock(m: str) -> dict[str, Any]:
    return {
        "symbol": probe.MARKETS[m][0],
        "currency": probe.MARKETS[m][1],
        "market": probe.EXCHANGE[m],
        "name": SECRET,
        "englishName": SECRET,
        "isinCode": SECRET,
        "securityType": "STOCK",
        "isCommonShare": True,
        "status": "ACTIVE",
        "sharesOutstanding": "34",
    }


def calendar(m: str, date: str) -> dict[str, Any]:
    tz = ZoneInfo(probe.MARKETS[m][2])
    at = datetime.fromisoformat(date).replace(tzinfo=tz)

    def day(delta: int) -> dict[str, Any]:
        local = at + timedelta(days=delta)
        hours = {
            "regularMarket": {
                "startTime": local.replace(hour=9).astimezone(ZoneInfo("Asia/Seoul")).isoformat(),
                "endTime": local.replace(hour=16).astimezone(ZoneInfo("Asia/Seoul")).isoformat(),
            }
        }
        return {"date": local.date().isoformat(), **({"integrated": hours} if m == "KR" else hours)}

    return {"previousBusinessDay": day(-1), "today": day(0), "nextBusinessDay": day(1)}


def page(m: str, query: dict[str, str]) -> dict[str, Any]:
    at = datetime.fromisoformat(query["before"])
    if query["interval"] == "1d":
        at = at.astimezone(ZoneInfo(probe.MARKETS[m][2])).replace(hour=0, minute=0, second=0)
        step = timedelta(days=1)
    else:
        at = at.replace(second=0, microsecond=0)
        step = timedelta(minutes=1)
    return {
        "candles": [
            {
                "timestamp": at.astimezone(ZoneInfo("Asia/Seoul")).isoformat(),
                "openPrice": "002.0",
                "highPrice": "3",
                "lowPrice": "1",
                "closePrice": "2",
                "volume": "0",
                "currency": probe.MARKETS[m][1],
            }
        ],
        "nextBefore": (at - step).isoformat(),
    }


class Response(io.BytesIO):
    status = 200
    headers: ClassVar[dict[str, str]] = {"X-RateLimit-Limit": "20"}


class ProbeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.out = self.tmp / "evidence"
        self.cache = self.tmp / "secrets"
        self.cache.mkdir(mode=0o700)
        self.wall = datetime.fromisoformat(AS_OF).timestamp()
        self.elapsed = 0.0
        self.commit = "a" * 40
        self.identity = {"commit": self.commit, "files": {}}
        synthetic = Settings(self.tmp, {"limits": {"minimum_request_interval": 0.01}})
        self.enterContext(patch.object(Settings, "load", return_value=synthetic))
        self.enterContext(patch.object(probe, "source", side_effect=self.check_source))
        self.enterContext(
            patch.object(
                Settings,
                "secrets_dir",
                new_callable=unittest.mock.PropertyMock,
                return_value=self.cache,
            )
        )
        for name, content in (
            ("TOSS_CLIENT_ID", "fixture"),
            (
                "TOSS_ACCESS_TOKEN.json",
                json.dumps(
                    {
                        "access_token": SECRET,
                        "expires_at": self.wall + 1000,
                        "client_digest": probe.digest(b"fixture"),
                    }
                ),
            ),
        ):
            f = self.cache / name
            f.write_text(content)
            f.chmod(0o600)
        self.transport = Mock(side_effect=self.open)
        self.enterContext(
            patch(
                "urllib.request.build_opener", side_effect=lambda *args: Mock(open=self.transport)
            )
        )
        self.enterContext(patch.object(time, "time", side_effect=lambda: self.wall + self.elapsed))
        self.enterContext(patch.object(time, "monotonic", side_effect=lambda: self.elapsed))
        self.enterContext(patch.object(time, "sleep", side_effect=self.sleep))
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.modify = lambda result: result
        self.fault: int | None = None
        self.at = 4
        self.hash = probe.digest(probe.canonical(probe.plan(datetime.fromisoformat(AS_OF))))
        self.args = [
            "--execute",
            "--as-of",
            AS_OF,
            "--output",
            str(self.out),
            "--expected-plan",
            self.hash,
            "--expected-source",
            self.commit,
        ]

    def check_source(self, commit: str, live: bool) -> dict:
        probe.require(commit == self.commit, "source")
        return self.identity

    def sleep(self, sec: float) -> None:
        self.elapsed += sec

    def open(self, request: Any, timeout: float) -> Response:
        url = urlsplit(request.full_url)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        self.assertEqual(request.get_method(), "GET")
        self.requests.append((url.path, query))
        if len(self.requests) == self.at and self.fault:
            raise urllib.error.HTTPError(
                request.full_url, self.fault, SECRET, Message(), io.BytesIO(SECRET.encode())
            )
        market = "KR" if url.path.endswith("KR") or "005930" in query.values() else "US"
        result: Any
        if url.path.endswith("/stocks"):
            result = [stock(market)]
        elif "market-calendar" in url.path:
            result = calendar(market, query["date"])
        else:
            self.assertIn("%2B", request.full_url) if "+" in query["before"] else None
            result = page(market, query)
        if len(self.requests) == self.at:
            result = self.modify(result)
        return Response(probe.canonical({"result": result}))

    def cli(self, args: list[str]) -> tuple[int, dict]:
        buff = io.StringIO()
        err = io.StringIO()
        with redirect_stdout(buff), redirect_stderr(err):
            code = probe.main(args)
        self.assertNotIn(SECRET, buff.getvalue() + err.getvalue())
        for f in self.out.glob("*"):
            if f.is_file():
                self.assertNotIn(SECRET.encode(), f.read_bytes())
        return code, json.loads(buff.getvalue())

    def test_complete_moved_and_missing_seal(self) -> None:
        code, data = self.cli(self.args)
        self.assertEqual(
            (code, data["counts"]), (0, {"admitted": 22, "responses": 22, "chart": 16, "other": 6})
        )
        self.assertEqual(len(self.requests), 22)
        self.assertEqual(
            self.requests[4][1]["before"], page("KR", self.requests[3][1])["nextBefore"]
        )
        self.assertTrue(
            all(
                q["adjusted"] == "false" and q["count"] == "200"
                for p, q in self.requests
                if p.endswith("candles")
            )
        )
        moved = self.tmp / "moved"
        self.out.rename(moved)
        args = ["--verify", str(moved)]
        self.assertEqual(self.cli(args + ["--expected-seal", data["seal_sha256"]])[0], 0)
        self.assertEqual(self.cli(args + ["--expected-seal", "0" * 64])[0], 4)
        (moved / "seal.json").unlink()
        self.assertEqual(self.cli(args)[0], 3)
        self.assertEqual(self.cli(args + ["--expected-seal", data["seal_sha256"]])[0], 4)

    def test_safe_invalid_and_withheld(self) -> None:
        for key, value, kind in [
            ("highPrice", "0", "failed_market_check"),
            ("currency", "USD", "failed_market_check"),
            ("openPrice", SECRET, "withheld"),
            (SECRET, SECRET, "withheld"),
        ]:
            with self.subTest(key=key):

                def mutate(p: dict, key: str = key, value: str = value) -> dict:
                    p["candles"][0][key] = value
                    return p

                self.modify = mutate
                self.assertEqual(self.cli(self.args)[0], 2)
                terminal = json.loads((self.out / "008.json").read_bytes())
                self.assertEqual(terminal["kind"], kind)
                self.assertEqual("payload" in terminal, kind == "failed_market_check")
                self.assertEqual("parsed_result_sha256" in terminal, kind == "failed_market_check")
                self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)
                self.assertEqual(len(self.requests), 4)
                shutil.rmtree(self.out)
                self.requests.clear()

    def test_provider_errors(self) -> None:
        for status in (301, 401, 403, 404, 429, 503):
            with self.subTest(status=status):
                self.fault = status
                self.assertEqual(self.cli(self.args)[0], 2)
                self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)
                self.assertEqual(len(self.requests), 4)
                self.requests.clear()
                shutil.rmtree(self.out)

    def test_dry_and_preflight(self) -> None:
        (self.cache / "TOSS_ACCESS_TOKEN.json").unlink()
        self.assertEqual(self.cli(["--as-of", AS_OF])[1]["plan_sha256"], self.hash)
        for idx in (-1, -3):
            args = self.args.copy()
            args[idx] = "wrong"
            self.assertEqual(self.cli(args)[0], 4)
        self.assertEqual(self.cli(self.args)[0], 2)
        self.assertFalse(self.out.exists())
        self.transport.assert_not_called()

    def test_identity_schema(self) -> None:
        for market in probe.MARKETS:
            row = stock(market)
            self.assertEqual(probe.project_identity([row], market)["symbol"], row["symbol"])
            for key in row:
                changed = row.copy()
                del changed[key]
                with self.subTest(key=key), self.assertRaises(probe.Refusal):
                    probe.project_identity([changed], market)
            for bad in (
                [row, row],
                [],
                [dict(row, market="AMEX")],
                [dict(row, name="x" * 257)],
                [dict(row, securityType="new")],
                [dict(row, isinCode=None)],
                [dict(row, koreanMarketDetail={SECRET: SECRET})],
            ):
                with self.assertRaises(probe.Refusal):
                    probe.project_identity(bad, market)

    def test_tampered_evidence(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        args = ["--verify", str(self.out)]
        for name in ("seal.json", "002.json", "044.json", "identity.json"):
            file = self.out / name
            raw = file.read_bytes()
            file.write_bytes(raw.replace(b"{", b"{ ", 1))
            self.assertEqual(self.cli(args)[0], 4)
            file.write_bytes(raw)
        (self.out / "044.json").unlink()
        self.assertEqual(self.cli(args)[0], 4)
        (self.out / "seal.json").unlink()
        self.assertEqual(self.cli(args)[0], 3)
        (self.out / "042.json").unlink()
        self.assertEqual(self.cli(args)[0], 4)

    def test_hit_limits_exactly(self) -> None:
        counts = {"chart": 0, "other": 0, "admitted": 0}
        for _ in range(16):
            probe.tally(counts, True)
        with self.assertRaises(probe.Refusal):
            probe.tally(counts, True)
        for _ in range(8):
            probe.tally(counts, False)
        with self.assertRaises(probe.Refusal):
            probe.tally(counts, False)
        with self.assertRaises(probe.Refusal):
            probe.tally({"chart": 0, "other": 0, "admitted": 24}, True)

    def test_calendar_holiday_half_day_and_dst(self) -> None:
        for when, offset in (("2026-07-03", -4), ("2026-11-27", -5)):
            result = calendar("US", when)
            hours = result["today"]["regularMarket"]
            hours["endTime"] = (
                datetime.fromisoformat(hours["endTime"])
                .astimezone(ZoneInfo("America/New_York"))
                .replace(hour=13)
                .astimezone(ZoneInfo("Asia/Seoul"))
                .isoformat()
            )
            probe.retain(result, "US", False)
            window = probe.span(result["today"], "US")
            self.assertIsNotNone(window)
            assert window is not None
            self.assertEqual(window[1].astimezone(ZoneInfo("America/New_York")).hour, 13)
            self.assertEqual(
                window[1].astimezone(ZoneInfo("America/New_York")).utcoffset(),
                timedelta(hours=offset),
            )
            result["today"]["regularMarket"] = None
            self.assertIsNone(probe.span(result["today"], "US"))
        self.at = 2

        def closed(result: dict) -> dict:
            for day in result.values():
                day["integrated"] = None
            return result

        self.modify = closed
        self.assertEqual(self.cli(self.args)[0], 2)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)

    def test_page_validation_and_retention_are_separate(self) -> None:
        before = datetime.fromisoformat("2026-11-03T15:00:00-05:00")
        q = {"before": before.isoformat(), "interval": "1m"}
        for key, val, code in (
            ("timestamp", "2026-11-03T15:00:01-05:00", "bar_order"),
            ("timestamp", "2026-11-03T14:59:01-05:00", "bar_alignment"),
            ("currency", "KRW", "bar_identity"),
            ("highPrice", "0", "ohlc"),
        ):
            p = page("US", q)
            p["candles"][0][key] = val
            probe.retain(p, "US", True)
            with self.subTest(key=key), self.assertRaisesRegex(probe.Refusal, code):
                probe.validate_page(p, "US", "1m", before, None, before)
        for bad in (SECRET, None, True, float("inf"), "1" * 31, "NaN", "1e999"):
            p = page("US", q)
            p["candles"][0]["volume"] = bad
            with self.assertRaises(probe.Refusal):
                probe.retain(p, "US", True)
        p = page("US", q)
        p["candles"] *= 2
        with self.assertRaisesRegex(probe.Refusal, "bar_order"):
            probe.validate_page(p, "US", "1m", before, None, before)
        p = {"candles": [], "nextBefore": None}
        self.assertEqual(probe.validate_page(p, "US", "1m", before, None, before)["bars"], 0)
        p = page("US", q)
        self.assertEqual(
            probe.validate_page(p, "US", "1m", before, before + timedelta(seconds=1), before)[
                "outside_window"
            ],
            1,
        )
        with self.assertRaisesRegex(probe.Refusal, "bar_order"):
            probe.validate_page(p, "US", "1m", before, None, before - timedelta(minutes=1))
        p["nextBefore"] = before.isoformat()
        with self.assertRaisesRegex(probe.Refusal, "cursor"):
            probe.validate_page(p, "US", "1m", before, None, before)
        p["nextBefore"] = SECRET
        with self.assertRaisesRegex(probe.Refusal, "withheld"):
            probe.retain(p, "US", True)

    def test_nested_withholding_and_boundaries(self) -> None:
        q = {"before": AS_OF, "interval": "1m"}
        value: Any
        for value in ([], {}, 17, SECRET):
            for key in ("today", "integrated", "regularMarket", "startTime"):
                with self.subTest(key=key):
                    obj = calendar("KR", "2026-11-02")
                    current = obj
                    for name in ("today", "integrated", "regularMarket", "startTime"):
                        if name == key:
                            current[SECRET] = value
                            break
                        current = current[name]
                    with self.assertRaisesRegex(probe.Refusal, "withheld"):
                        probe.retain(obj, "KR", False)
        row = stock("KR")
        detail = {"liquidationTrading": False, "krxTradingSuspended": False, "nxtSupported": True}
        row.update(koreanMarketDetail=detail, listDate=None, delistDate=None, leverageFactor=None)
        probe.project_identity([row], "KR")
        for field in detail:
            with self.assertRaises(probe.Refusal):
                probe.project_identity([{**row, "koreanMarketDetail": {**detail, field: 1}}], "KR")
        for key in ("name", "englishName", "isinCode"):
            probe.project_identity([{**row, key: "a" * 256}], "KR")
            with self.assertRaises(probe.Refusal):
                probe.project_identity([{**row, key: "a" * 257}], "KR")
        p = page("KR", q)
        p["candles"] *= 200
        probe.retain(p, "KR", True)
        p["candles"].append(p["candles"][0])
        with self.assertRaises(probe.Refusal):
            probe.retain(p, "KR", True)
        probe.number_text("1" * 30)
        with self.assertRaises(probe.Refusal):
            probe.number_text("1" * 31)
        h = probe.headers(
            {
                "X-RateLimit-Limit": SECRET,
                "Set-Cookie": SECRET,
                "Retry-After": "Mon, 02 Nov 2026 09:00:00 GMT",
            }
        )
        self.assertEqual(
            h, {"X-RateLimit-Limit": "withheld", "Retry-After": "Mon, 02 Nov 2026 09:00:00 GMT"}
        )

    def test_storage_failure_before_and_after_admission(self) -> None:
        write = probe.Evidence.write
        for step, sent in (
            ("identity.json", 0),
            ("001.json", 0),
            ("002.json", 1),
            ("seal.tmp", 22),
        ):

            def fail(log: probe.Evidence, name: str, obj: dict, step: str = step) -> str:
                if name == step:
                    raise OSError(SECRET)
                return write(log, name, obj)

            with patch.object(probe.Evidence, "write", fail):
                self.assertNotEqual(self.cli(self.args)[0], 0)
            self.assertEqual(len(self.requests), sent)
            self.assertFalse((self.out / "seal.json").exists())
            self.requests.clear()
            shutil.rmtree(self.out)

    def test_no_replace_and_directory_sync_failure(self) -> None:
        temp = self.tmp / "temp"
        target = self.tmp / "target"
        temp.write_text("new")
        target.write_text("old")
        with self.assertRaises(OSError):
            probe.publish_seal(temp, target)
        self.assertEqual(target.read_text(), "old")
        sync = probe.sync_dir

        def fail_after(path: Path) -> None:
            if (path / "seal.json").exists():
                raise OSError(SECRET)
            sync(path)

        with patch.object(probe, "sync_dir", fail_after):
            self.assertNotEqual(self.cli(self.args)[0], 0)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 0)

    def test_expiry_after_admission_fsync(self) -> None:
        save = probe.Evidence.append
        called: list[bool] = []

        def write(log: probe.Evidence, **fields: Any) -> None:
            save(log, **fields)
            if fields["kind"] == "admitted_outcome_unknown" and not called:
                self.elapsed += 2
                called.append(True)

        cache = self.cache / "TOSS_ACCESS_TOKEN.json"
        data = json.loads(cache.read_bytes())
        data["expires_at"] = self.wall + 121
        cache.write_text(json.dumps(data))
        with patch.object(probe.Evidence, "append", write):
            code, result = self.cli(self.args)
        self.assertEqual(code, 2)
        self.assertEqual(result["counts"]["admitted"], 1)
        self.transport.assert_not_called()
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)

    def test_no_continuation_and_wrong_identity_stop(self) -> None:
        self.at = 1
        self.modify = lambda _: [dict(stock("KR"), market="NASDAQ")]
        self.assertEqual(self.cli(self.args)[0], 2)
        self.assertEqual(len(self.requests), 1)
        shutil.rmtree(self.out)
        self.requests.clear()
        self.at = 4
        self.modify = lambda p: {**p, "nextBefore": None}
        self.assertEqual(self.cli(self.args)[0], 2)
        self.assertEqual(len(self.requests), 4)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)

    def test_parse_and_transport_failures_do_not_disclose_values(self) -> None:
        for body in (b'{"' + SECRET.encode() + b'"', b"[]", b'{"result":true}'):
            self.transport.side_effect = lambda *args, body=body, **kwargs: Response(body)
            code, data = self.cli(self.args)
            self.assertEqual(code, 2)
            self.assertEqual(data["counts"]["admitted"], 1)
            self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)
            self.assertNotIn("payload", json.loads((self.out / "002.json").read_bytes()))
            shutil.rmtree(self.out)
        self.transport.side_effect = urllib.error.URLError(SECRET)
        self.assertEqual(self.cli(self.args)[0], 2)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)

    def test_dirty_sources_and_paths(self) -> None:
        with patch.object(probe, "source", side_effect=probe.Refusal("source_mismatch")):
            self.assertEqual(self.cli(self.args)[0], 4)
        alias = self.tmp / "alias"
        alias.symlink_to(self.tmp, target_is_directory=True)
        for path in (alias / "run", self.tmp, Path("relative")):
            args = self.args.copy()
            args[args.index("--output") + 1] = str(path)
            self.assertEqual(self.cli(args)[0], 4)
        self.transport.assert_not_called()

    def test_disk_clock_and_oversize(self) -> None:
        with patch("shutil.disk_usage", return_value=Mock(free=1)):
            self.assertNotEqual(self.cli(self.args)[0], 0)
        self.transport.assert_not_called()
        with patch("papertrade.api.MAX_RESPONSE_BYTES", 32):
            self.assertEqual(self.cli(self.args)[0], 2)
        self.assertEqual(len(self.requests), 1)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)
        shutil.rmtree(self.out)
        self.requests.clear()
        with patch.object(time, "sleep", side_effect=lambda _: self.sleep(probe.MAX_SECONDS + 1)):
            self.assertEqual(self.cli(self.args)[0], 2)
        self.assertLessEqual(len(self.requests), 1)

    def test_all_prefixes_and_all_sealed_files(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        seal = self.out / "seal.json"
        signed = seal.read_bytes()
        seal.unlink()
        for file in sorted(self.out.glob("[0-9]*.json"), reverse=True):
            self.assertEqual(self.cli(["--verify", str(self.out)])[0], 3)
            file.unlink()
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 3)
        seal.write_bytes(signed)
        seal.chmod(0o600)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)

    def test_secret_markers_never_hashed_or_serialized_before_projection(self) -> None:
        encode = probe.canonical

        def checked(value: Any) -> bytes:
            raw = encode(value)
            self.assertNotIn(SECRET.encode(), raw)
            return raw

        # The fixture serializes the provider's wire body separately.
        self.transport.side_effect = lambda req, timeout: Response(
            json.dumps(
                {"result": [stock("KR")] if "stocks?" in req.full_url else {SECRET: SECRET}}
            ).encode()
        )
        with patch.object(probe, "canonical", side_effect=checked):
            self.assertEqual(self.cli(self.args)[0], 2)
        record = json.loads((self.out / "004.json").read_bytes())
        self.assertEqual(record["kind"], "withheld")
        self.assertNotIn("payload", record)
        self.assertNotIn("parsed_result_sha256", record)

    def test_crash_before_transport(self) -> None:
        synced = []
        original = probe.sync_dir

        def fail(path: Path) -> None:
            if (path / "001.json").exists():
                synced.append(True)
                raise OSError(SECRET)
            original(path)

        with patch.object(probe, "sync_dir", fail):
            self.assertNotEqual(self.cli(self.args)[0], 0)
        self.assertTrue(synced)
        self.transport.assert_not_called()
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 3)

    def test_identity_forgeries_and_copied_seals(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        first = (self.out / "seal.json").read_bytes()
        shutil.rmtree(self.out)
        self.requests.clear()
        self.assertEqual(self.cli(self.args)[0], 0)
        good = (self.out / "seal.json").read_bytes()
        (self.out / "seal.json").write_bytes(first)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)
        (self.out / "seal.json").write_bytes(good)
        file = self.out / "002.json"
        raw = file.read_bytes()
        for mutate in (
            lambda r: r.update(kind="returned_result"),
            lambda r: r.update(payload={}),
            lambda r: r["projection"].update(currency="USD"),
            lambda r: r["projection"].update(other=4),
        ):
            row = json.loads(raw)
            mutate(row)
            file.write_bytes(probe.canonical(row))
            self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)
        file.write_bytes(raw)
        (self.out / "extra").write_bytes(b"")
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)

    def test_record_fsync_precedes_transport_and_seal_count_is_checked(self) -> None:
        import os

        original = os.fsync
        synced = set()

        def observe(fd: int) -> None:
            synced.add(os.fstat(fd).st_ino)
            original(fd)

        original_open = self.open

        def opened(request: Any, timeout: float) -> Response:
            n = 2 * len(self.requests) + 1
            self.assertIn((self.out / f"{n:03d}.json").stat().st_ino, synced)
            return original_open(request, timeout)

        self.transport.side_effect = opened
        with patch.object(os, "fsync", side_effect=observe):
            self.assertEqual(self.cli(self.args)[0], 0)
        seal = self.out / "seal.json"
        data = json.loads(seal.read_bytes())
        data["count"] -= 1
        seal.write_bytes(probe.canonical(data))
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)

    def test_seal_binds_last_record_for_both_outcomes(self) -> None:
        for fault, expected in ((None, 0), (404, 2)):
            with self.subTest(fault=fault):
                self.fault = fault
                self.assertEqual(self.cli(self.args)[0], expected)
                seal_path = self.out / "seal.json"
                seal = json.loads(seal_path.read_bytes())
                last = self.out / f"{seal['count']:03d}.json"
                record = json.loads(last.read_bytes())
                record["metadata"]["headers"]["X-RateLimit-Limit"] = "777"
                changed = probe.canonical(record)
                last.write_bytes(changed)
                verify = ["--verify", str(self.out)]
                self.assertEqual(self.cli(verify), (4, {"outcome": "invalid"}))
                # This control changes only the binding. The record passes its own checks.
                seal["ordered_records"][-1] = probe.digest(changed)
                seal_path.write_bytes(probe.canonical(seal))
                self.assertEqual(self.cli(verify)[0], expected)
                shutil.rmtree(self.out)
                self.requests.clear()

    def test_ordered_digests_with_correct_record_count(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        path = self.out / "seal.json"
        seal = json.loads(path.read_bytes())
        digests = seal["ordered_records"]
        for name, changed in (
            ("omitted", digests[1:]),
            ("replaced", [digests[1], *digests[1:]]),
            ("reordered", [digests[1], digests[0], *digests[2:]]),
        ):
            with self.subTest(change=name):
                path.write_bytes(probe.canonical({**seal, "ordered_records": changed}))
                self.assertEqual(self.cli(["--verify", str(self.out)]), (4, {"outcome": "invalid"}))

    def test_real_source_preflight_rejects_mismatch_dirty_and_changed_blob(self) -> None:
        for head, status, blob in (
            ("b" * 40, b"", b""),
            (self.commit, b" M tracked", b""),
            (self.commit, b"", b"changed"),
        ):

            def git(*args: str, h: str = head, st: bytes = status, b: bytes = blob) -> bytes:
                if args[0] == "rev-parse":
                    return h.encode()
                if args[0] == "status":
                    return st
                return b or (probe.ROOT / args[1].split(":", 1)[1]).read_bytes()

            with patch.object(probe, "git", side_effect=git), self.assertRaises(probe.Refusal):
                CHECK_SOURCE(self.commit, True)

    def test_untrusted_records_are_rejected_even_unsealed(self) -> None:
        self.at = 1
        self.modify = lambda row: [dict(row[0], unexpected=SECRET)]
        self.assertEqual(self.cli(self.args)[0], 2)
        seal = self.out / "seal.json"
        good = seal.read_bytes()
        seal.unlink()
        f = self.out / "002.json"
        raw = f.read_bytes()
        for key, value in (
            ("payload", {}),
            ("parsed_result_sha256", "f" * 64),
            ("kind", "verified_identity_projection"),
        ):
            item = json.loads(raw)
            item[key] = value
            f.write_bytes(probe.canonical(item))
            self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)
        f.write_bytes(raw)
        item = json.loads(good)
        item.update(outcome="sealed_complete", reason="passed")
        seal.write_bytes(probe.canonical(item))
        seal.chmod(0o600)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)

    def test_interrupt_at_each_persisted_step(self) -> None:
        original = probe.Evidence.write
        for after in (False, True):
            for step in ("identity.json", *(f"{i:03d}.json" for i in range(1, 45)), "seal.tmp"):
                self.elapsed = 0

                def crash(
                    writer: probe.Evidence,
                    name: str,
                    obj: dict,
                    step: str = step,
                    after: bool = after,
                ) -> str:
                    if step == name and not after:
                        raise SystemExit(77)
                    digest = original(writer, name, obj)
                    if step == name:
                        raise SystemExit(77)
                    return digest

                with (
                    self.subTest(after=after, step=step),
                    patch.object(probe.Evidence, "write", crash),
                ):
                    with self.assertRaises(SystemExit):
                        self.cli(self.args)
                    code, result = self.cli(["--verify", str(self.out)])
                    self.assertEqual(code, 4 if step == "identity.json" and not after else 3)
                    self.assertNotIn("counts", result)
                self.requests.clear()
                shutil.rmtree(self.out)

    def test_same_plan_with_different_prices(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        p = json.loads((self.out / "identity.json").read_bytes())["plan_sha256"]
        sent = list(self.requests)
        first = json.loads((self.out / "008.json").read_bytes())["parsed_result_sha256"]
        self.requests.clear()
        shutil.rmtree(self.out)

        def change(value: dict) -> dict:
            value["candles"][0]["openPrice"] = "1.0050"
            return value

        self.modify = change
        self.assertEqual(self.cli(self.args)[0], 0)
        self.assertEqual(p, json.loads((self.out / "identity.json").read_bytes())["plan_sha256"])
        self.assertEqual(sent, self.requests)
        self.assertNotEqual(
            first, json.loads((self.out / "008.json").read_bytes())["parsed_result_sha256"]
        )

    def test_first_error_stops_after_unknown_outcome(self) -> None:
        class Unexpected(Exception):
            pass

        def boom(*args: Any, **kwargs: Any) -> None:
            raise Unexpected(SECRET)

        self.transport.side_effect = boom
        self.assertNotEqual(self.cli(self.args)[0], 0)
        self.assertEqual(self.transport.call_count, 1)
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 3)

    def test_partial_last_file_and_unsafe_symlink(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        (self.out / "seal.json").unlink()
        f = self.out / "044.json"
        f.write_bytes(b'{"')
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)
        f.unlink()
        f.symlink_to(self.out / "001.json")
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)

    def test_cache_matrix_blocks_before_output(self) -> None:
        cache = self.cache / "TOSS_ACCESS_TOKEN.json"
        base = json.loads(cache.read_bytes())
        cases: list[Any] = [
            {**base, "expires_at": v}
            for v in (
                True,
                self.wall - 1,
                self.wall + 119,
                self.wall + 120,
                float("nan"),
                float("inf"),
            )
        ]
        cases += [{**base, "access_token": v} for v in ("", "invalid\r\n", True)]
        cases += [[], {**base, "client_digest": "wrong"}]
        for item in cases:
            cache.write_text(json.dumps(item))
            self.assertNotEqual(self.cli(self.args)[0], 0)
            self.assertFalse(self.out.exists())
        cache.write_text("{")
        self.assertNotEqual(self.cli(self.args)[0], 0)
        cache.write_text(json.dumps(base))
        cache.chmod(0o644)
        self.assertNotEqual(self.cli(self.args)[0], 0)
        cache.unlink()
        cache.symlink_to(self.cache / "TOSS_CLIENT_ID")
        self.assertNotEqual(self.cli(self.args)[0], 0)
        self.transport.assert_not_called()
        self.assertEqual(
            sorted(p.name for p in self.cache.iterdir()),
            ["TOSS_ACCESS_TOKEN.json", "TOSS_CLIENT_ID"],
        )

    def test_retention_exact_source_fields_only(self) -> None:
        row = stock("KR")
        value: Any
        for key in row:
            for value in ([], {}, None):
                with self.subTest(key=key), self.assertRaises(probe.Refusal):
                    probe.project_identity([{**row, key: value}], "KR")
        for key in ("name", "englishName", "isinCode"):
            with self.assertRaises(probe.Refusal):
                probe.project_identity([{**row, key: ""}], "KR")
        for retained in ({"symbol": "AAPL", "market": "NASDAQ", "currency": "USD"},):
            self.assertEqual(probe.project_identity([stock("US")], "US"), retained)
        self.at = 1
        self.modify = lambda rows: [{**rows[0], SECRET: SECRET}]
        self.assertEqual(self.cli(self.args)[0], 2)
        self.assertEqual(len(self.requests), 1)
        result = json.loads((self.out / "002.json").read_bytes())
        self.assertEqual(result["kind"], "withheld")
        self.assertNotIn("payload", result)
        self.assertNotIn("parsed_result_sha256", result)

    def test_unsealed_changed_link(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        (self.out / "seal.json").unlink()
        path = self.out / "044.json"
        item = json.loads(path.read_bytes())
        item["previous"] = "a" * 64
        path.write_bytes(probe.canonical(item))
        self.assertEqual(self.cli(["--verify", str(self.out)])[0], 4)

    def test_exact_market_boundaries(self) -> None:
        self.assertEqual(self.cli(self.args)[0], 0)
        for offset, market, latest, start, pre, first in (
            (
                0,
                "KR",
                "2026-12-01T16:00:00+09:00",
                "2022-11-23",
                "2022-11-22T23:59:59+09:00",
                "2022-11-23T16:00:00+09:00",
            ),
            (
                11,
                "US",
                "2026-12-02T06:00:00+09:00",
                "2021-12-01",
                "2021-11-30T19:59:59-05:00",
                "2021-12-02T06:00:00+09:00",
            ),
        ):
            entries = self.requests[offset : offset + 11]
            sym, _, zone, _ = probe.MARKETS[market]
            self.assertEqual(entries[0], ("/api/v1/stocks", {"symbols": sym}))
            current = "2026-12-02" if market == "KR" else "2026-12-01"
            self.assertEqual(
                entries[1:3],
                [(f"/api/v1/market-calendar/{market}", {"date": d}) for d in (current, start)],
            )

            def midnight(d: str, zone: str = zone) -> str:
                return datetime.fromisoformat(d).replace(tzinfo=ZoneInfo(zone)).isoformat()

            for i, interval, at in (
                (3, "1m", latest),
                (5, "1d", midnight("2026-12-01")),
                (7, "1m", pre),
                (8, "1m", first),
                (9, "1d", midnight("2000-01-01")),
                (10, "1d", midnight("1990-01-01")),
            ):
                self.assertEqual(
                    entries[i],
                    (
                        "/api/v1/candles",
                        {
                            "symbol": sym,
                            "interval": interval,
                            "adjusted": "false",
                            "count": "200",
                            "before": at,
                        },
                    ),
                )
            for i in (4, 6):
                self.assertEqual(
                    entries[i][1]["before"], page(market, entries[i - 1][1])["nextBefore"]
                )

    def test_stop_on_stricter_headers_and_clock_jump(self) -> None:
        for head in (
            {"Retry-After": "60"},
            {"X-RateLimit-Remaining": "0"},
            {"X-RateLimit-Limit": SECRET},
        ):
            with patch.object(Response, "headers", head):
                self.assertEqual(self.cli(self.args)[0], 2)
            self.assertEqual(len(self.requests), 1)
            self.assertEqual(self.cli(["--verify", str(self.out)])[0], 2)
            self.requests.clear()
            shutil.rmtree(self.out)
        self.transport.side_effect = lambda *args, **kwargs: self.change_clock()
        self.assertNotEqual(self.cli(self.args)[0], 0)
        self.assertEqual(self.transport.call_count, 4)

    def change_clock(self) -> Response:
        self.wall -= 60
        return Response(b'{"result":{}}')
