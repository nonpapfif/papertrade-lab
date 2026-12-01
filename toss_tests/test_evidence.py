import asyncio
import json
import sqlite3
import tempfile
import unittest
from collections.abc import Mapping
from contextlib import closing
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from tosslab.evidence import ALPHA_VANTAGE, OPENDART, SEC_EDGAR, EvidenceSources, Fetch

CUTOFF = datetime(2026, 1, 6, 15, 30, tzinfo=UTC)
OBSERVED = CUTOFF + timedelta(days=1)
DART_KEY = "fake-dart-key"
ALPHA_KEY = "fake-alpha-key"
UA = "TossTradingLab audit research@example.test"


def filings(*rows: tuple[str, str, str | None]) -> dict[str, object]:
    return {"filings": {"recent": {
        "accessionNumber": [f"0000320193-26-{i:06d}" for i in range(len(rows))],
        "form": [row[0] for row in rows],
        "filingDate": [row[1] for row in rows],
        "acceptanceDateTime": [row[2] for row in rows],
    }}}


def disclosure(day: str, name: str, corp_code: str = "00126380") -> dict[str, str]:
    return {
        "corp_code": corp_code, "rcept_dt": day, "rcept_no": f"{day}000001", "report_nm": name,
    }


class EvidenceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.budget = Path(directory) / "budget.sqlite"
        self.now = OBSERVED.timestamp()

    def sources(self, fetch: Fetch, **kwargs: Any) -> EvidenceSources:
        return EvidenceSources(
            self.budget, fetch=fetch, clock=lambda: self.now, **kwargs,
        )

    async def test_missing_credentials_entitlements_and_exact_market_mappings(self) -> None:
        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            self.fail("Unconfigured providers must skip")

        sources = self.sources(fetch)
        us = await sources.for_symbol("US", "AAPL", CUTOFF)
        kr = await sources.for_symbol("KR", "005930", CUTOFF)
        self.assertEqual(us, {})
        self.assertEqual(us.provider_status, {
            ALPHA_VANTAGE: {"state": "skipped", "code": "missing_credentials"},
            SEC_EDGAR: {"state": "skipped", "code": "missing_user_agent"},
        })
        self.assertEqual(kr.provider_status[OPENDART]["code"], "missing_credentials")

        mapped = self.sources(
            fetch, alpha_vantage_api_key=ALPHA_KEY, sec_user_agent=UA,
            sec_ciks={"AAPL": 320193}, opendart_api_key=DART_KEY,
            opendart_corp_codes={"005930": "00126380"},
        )
        us = await mapped.for_symbol("US", "005930", CUTOFF)
        kr = await mapped.for_symbol("KR", "AAPL", CUTOFF)
        self.assertEqual(us.provider_status[ALPHA_VANTAGE]["code"], "not_entitled")
        self.assertEqual(us.provider_status[SEC_EDGAR]["code"], "unmapped_symbol")
        self.assertEqual(kr.provider_status[OPENDART]["code"], "unmapped_symbol")
        self.assertFalse(self.budget.exists())
        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            await mapped.for_symbol("US", "AAPL", CUTOFF.replace(tzinfo=None))
        with self.assertRaisesRegex(ValueError, "above 25"):
            self.sources(fetch, alpha_vantage_daily_limit=26)

    async def test_news_and_sec_point_in_time_inputs_and_separate_audit(self) -> None:
        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            parsed = urlsplit(url)
            if parsed.netloc == "www.alphavantage.co":
                params = parse_qs(parsed.query)
                self.assertEqual(params["function"], ["NEWS_SENTIMENT"])
                self.assertEqual(params["tickers"], ["AAPL"])
                self.assertEqual(params["time_to"], ["20260106T1531"])
                self.assertEqual(params["apikey"], [ALPHA_KEY])
                self.assertNotIn("User-Agent", headers)
                return 200, {"feed": [
                    {"time_published": "20260106T153001", "title": "Future news"},
                    {"time_published": "20260106T153000", "title": "Public news", "url": url},
                ]}
            self.assertEqual(url, "https://data.sec.gov/submissions/CIK0000320193.json")
            self.assertEqual(headers["User-Agent"], UA)
            return 200, filings(
                ("10-K", "2026-01-06", "2026-01-06T10:30:00-05:00"),
                ("10-K/A", "2026-01-06", "2026-01-06T15:30:01Z"),
                ("8-K", "2026-01-07", "2026-01-06T12:00:00Z"),
                ("8-K/A", "2026-01-06", "2026-01-06T12:00:00Z"),
                ("20-F", "2026-01-06", "2026-01-06T10:00:00Z"),
                ("6-K", "2026-01-06", None),
                ("10-Q", "2026-01-05", None),
            )

        sources = EvidenceSources.from_env(
            self.budget, fetch=fetch, clock=lambda: self.now, environ={
                "TOSSLAB_ALPHA_VANTAGE_API_KEY": ALPHA_KEY,
                "TOSSLAB_ALPHA_VANTAGE_NEWS_ENTITLED": "true",
                "TOSSLAB_SEC_CIKS": '{"AAPL": 320193}',
                "TOSSLAB_SEC_USER_AGENT": UA,
            },
        )
        result = await sources.for_symbol("US", "aapl", CUTOFF)
        self.assertEqual(set(result), {"news", "fundamentals"})
        self.assertEqual(result.provider_status, {
            ALPHA_VANTAGE: {"state": "ok"}, SEC_EDGAR: {"state": "ok"},
        })
        news, = result["news"]
        self.assertEqual(news["data"], {"title": "Public news"})
        self.assertEqual(news["published_at"], CUTOFF.isoformat())
        self.assertEqual(news["received_at"], OBSERVED.isoformat())
        exact, ambiguous, dated = result["fundamentals"]
        self.assertEqual(exact["data"]["form"], "10-K")
        self.assertEqual(exact["data"]["accepted_at"], CUTOFF.isoformat())
        self.assertEqual(ambiguous["data"]["acceptance_timestamp"], "2026-01-06T10:00:00Z")
        self.assertEqual(ambiguous["published_at"], "2026-01-06T15:00:00+00:00")
        self.assertEqual(dated["data"]["filing_date"], "2026-01-05")
        self.assertEqual(dated["published_at"], "2026-01-06T05:00:00+00:00")
        self.assertNotIn(ALPHA_KEY, json.dumps(result))

    async def test_dart_uses_korea_date_and_retains_receipt_date(self) -> None:
        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            parsed = urlsplit(url)
            self.assertEqual(parsed.netloc, "opendart.fss.or.kr")
            params = parse_qs(parsed.query)
            self.assertEqual(params["corp_code"], ["00126380"])
            self.assertEqual(params["end_de"], ["20260106"])
            self.assertEqual(params["last_reprt_at"], ["N"])
            return 200, {"status": "000", "list": [
                disclosure("20260107", "Same local cutoff date"),
                disclosure("20260106", "Prior local date"),
                disclosure("20260106", "Different issuer", "01234567"),
            ]}

        sources = EvidenceSources.from_env(
            self.budget, fetch=fetch, clock=lambda: self.now, environ={
                "TOSSLAB_OPENDART_API_KEY": DART_KEY,
                "TOSSLAB_OPENDART_CORP_CODES": '{"005930": "00126380"}',
                "TOSSLAB_OPENDART_DAILY_LIMIT": "3",
            },
        )
        result = await sources.for_symbol("KR", "005930", CUTOFF)
        item, = result["fundamentals"]
        self.assertEqual(item["data"]["title"], "Prior local date")
        self.assertEqual(item["data"]["receipt_date"], "2026-01-06")
        self.assertEqual(item["published_at"], "2026-01-06T15:00:00+00:00")
        self.assertEqual(item["received_at"], OBSERVED.isoformat())

    async def test_shared_request_survives_cancellation_and_repeat_uses_new_budget(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            nonlocal calls
            calls += 1
            with closing(sqlite3.connect(self.budget)) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM requests").fetchone()[0], calls)
            started.set()
            await release.wait()
            return 200, {"feed": [{"time_published": "20260106T150000", "title": "Shared"}]}

        sources = self.sources(
            fetch, alpha_vantage_api_key=ALPHA_KEY, alpha_vantage_news_entitled=True,
            alpha_vantage_daily_limit=2,
        )
        first = asyncio.create_task(sources.for_symbol("US", "AAPL", CUTOFF))
        await asyncio.wait_for(started.wait(), timeout=2)
        other_cutoff = CUTOFF.astimezone(timezone(timedelta(hours=9)))
        second = asyncio.create_task(sources.for_symbol("us", "aapl", other_cutoff))
        third = asyncio.create_task(sources.for_symbol("US", "AAPL", CUTOFF))
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        release.set()
        second_result, third_result = await asyncio.gather(second, third)
        self.assertEqual(calls, 1)
        second_result["news"][0]["data"]["title"] = "Edited"
        second_result.provider_status.clear()
        self.assertEqual(third_result["news"][0]["data"]["title"], "Shared")
        self.assertEqual(third_result.provider_status[ALPHA_VANTAGE]["state"], "ok")
        await sources.for_symbol("US", "AAPL", CUTOFF)
        limited = await sources.for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(calls, 2)
        self.assertEqual(limited.provider_status[ALPHA_VANTAGE]["code"], "quota_exhausted")

    async def test_daily_budget_is_atomic_persistent_and_uses_request_time(self) -> None:
        calls: list[str] = []

        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            calls.append(urlsplit(url).hostname or "")
            if calls[-1] == "opendart.fss.or.kr":
                return 200, {"status": "013"}
            return 200, {"feed": []}

        config = dict(
            alpha_vantage_api_key=ALPHA_KEY, alpha_vantage_news_entitled=True,
            alpha_vantage_daily_limit=1, opendart_api_key=DART_KEY,
            opendart_corp_codes={"005930": "00126380"}, opendart_daily_limit=1,
        )
        first = self.sources(fetch, **config)
        second = self.sources(fetch, **config)
        a, b = await asyncio.gather(
            first.for_symbol("US", "AAPL", CUTOFF), second.for_symbol("US", "MSFT", CUTOFF),
        )
        codes = {r.provider_status[ALPHA_VANTAGE].get("code") for r in (a, b)}
        self.assertEqual(codes, {None, "quota_exhausted"})
        fresh = self.sources(fetch, **config)
        earlier = CUTOFF - timedelta(days=10)
        limited = await fresh.for_symbol("US", "AAPL", earlier)
        self.assertEqual(limited.provider_status[ALPHA_VANTAGE]["code"], "quota_exhausted")
        kr = await fresh.for_symbol("KR", "005930", CUTOFF)
        self.assertEqual(kr.provider_status[OPENDART]["state"], "ok")
        self.now += 86_399
        limited = await fresh.for_symbol("KR", "005930", CUTOFF)
        self.assertEqual(limited.provider_status[OPENDART]["code"], "quota_exhausted")
        self.now += 1
        await fresh.for_symbol("US", "AAPL", earlier)
        await fresh.for_symbol("KR", "005930", CUTOFF)
        self.assertEqual(calls.count("www.alphavantage.co"), 2)
        self.assertEqual(calls.count("opendart.fss.or.kr"), 2)

    async def test_sec_rate_limit_across_instances_and_http_cooldown(self) -> None:
        calls = 0

        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            nonlocal calls
            calls += 1
            return (200, filings()) if calls <= 10 else (429, "private response")

        config = dict(sec_user_agent=UA, sec_ciks={"AAPL": 320193})
        first = self.sources(fetch, **config)
        second = self.sources(fetch, **config)
        for _ in range(10):
            await first.for_symbol("US", "AAPL", CUTOFF)
        limited = await second.for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(calls, 10)
        self.assertEqual(limited.provider_status[SEC_EDGAR]["code"], "rate_limited")
        self.now += 1
        remote = await second.for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(remote.provider_status[SEC_EDGAR]["http_status"], 429)
        self.now += 2
        blocked = await first.for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(remote.provider_status[SEC_EDGAR], blocked.provider_status[SEC_EDGAR])
        self.assertEqual(calls, 11)

    async def test_vendor_errors_block_without_echoing_urls_or_payloads(self) -> None:
        calls: list[str] = []

        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            host = urlsplit(url).netloc
            calls.append(host)
            if host == "www.alphavantage.co":
                return 200, {"Information": f"Rate limit: 25 requests per day for {url}"}
            return 200, {"status": "020", "message": url}

        config = dict(
            alpha_vantage_api_key=ALPHA_KEY, alpha_vantage_news_entitled=True,
            opendart_api_key=DART_KEY, opendart_corp_codes={"005930": "00126380"},
        )
        for _ in range(2):
            fresh = self.sources(fetch, **config)
            us = await fresh.for_symbol("US", "AAPL", CUTOFF)
            kr = await fresh.for_symbol("KR", "005930", CUTOFF)
            self.assertEqual(us.provider_status[ALPHA_VANTAGE], {
                "state": "error", "code": "quota_exhausted", "http_status": 200,
            })
            self.assertEqual(kr.provider_status[OPENDART], {
                "state": "error", "code": "quota_exhausted", "http_status": 200,
                "vendor_code": "020",
            })
        self.assertEqual(len(calls), 2)
        self.assertNotIn(ALPHA_KEY.encode(), self.budget.read_bytes())
        self.assertNotIn(DART_KEY.encode(), self.budget.read_bytes())
        self.now += 86_400
        await fresh.for_symbol("KR", "005930", CUTOFF)
        self.assertEqual(len(calls), 3)

    async def test_failed_transport_consumes_budget_and_permanent_denial_persists(self) -> None:
        calls = 0

        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError(url)
            return 200, {"Information": f"This is a premium endpoint: {url}"}

        config = dict(
            alpha_vantage_api_key=ALPHA_KEY, alpha_vantage_news_entitled=True,
            alpha_vantage_daily_limit=1,
        )
        result = await self.sources(fetch, **config).for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(result.provider_status[ALPHA_VANTAGE], {
            "state": "error", "code": "transport_error",
        })
        restarted = self.sources(fetch, **config)
        limited = await restarted.for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(limited.provider_status[ALPHA_VANTAGE]["code"], "quota_exhausted")
        self.now += 86_400
        denied = await restarted.for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(denied.provider_status[ALPHA_VANTAGE]["code"], "not_entitled")
        self.now += 86_400
        blocked = await self.sources(fetch, **config).for_symbol("US", "MSFT", CUTOFF)
        self.assertEqual(
            denied.provider_status[ALPHA_VANTAGE], blocked.provider_status[ALPHA_VANTAGE],
        )
        self.assertEqual(calls, 2)

    async def test_unavailable_budget_fails_closed(self) -> None:
        async def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
            self.fail("The budget was not persisted")

        self.budget.mkdir()
        sources = self.sources(fetch, sec_user_agent=UA, sec_ciks={"AAPL": 320193})
        result = await sources.for_symbol("US", "AAPL", CUTOFF)
        self.assertEqual(result.provider_status[SEC_EDGAR]["code"], "budget_unavailable")


if __name__ == "__main__":
    unittest.main()
