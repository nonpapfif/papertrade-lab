"""Optional research inputs from Alpha Vantage, OpenDART and SEC EDGAR."""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import closing
from copy import deepcopy
from datetime import UTC, date, datetime, timedelta
from datetime import time as day_time
from pathlib import Path
from typing import Any, Literal, NotRequired, TypedDict
from urllib.error import HTTPError
from urllib.parse import unquote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from zoneinfo import ZoneInfo

ALPHA_VANTAGE = "alpha_vantage"
OPENDART = "opendart"
SEC_EDGAR = "sec_edgar"
_DAY = 86_400
_KOREA = ZoneInfo("Asia/Seoul")
_EASTERN = ZoneInfo("America/New_York")
_SYMBOL = re.compile(r"[A-Z0-9][A-Z0-9.\-]{0,31}")

type Fetch = Callable[[str, Mapping[str, str]], Awaitable[tuple[int, object]]]
type StatusCode = Literal[
    "missing_credentials", "missing_user_agent", "unmapped_symbol", "not_entitled",
    "quota_exhausted", "rate_limited", "access_denied", "invalid_request", "http_error",
    "provider_error", "invalid_response", "transport_error", "budget_unavailable",
]


class ProviderStatus(TypedDict):
    state: Literal["ok", "skipped", "error"]
    code: NotRequired[StatusCode]
    http_status: NotRequired[int]
    vendor_code: NotRequired[str]
    budget_persisted: NotRequired[bool]


class EvidenceItem(TypedDict):
    source: str
    published_at: str
    received_at: str
    data: dict[str, str]


class EvidenceResult(dict[str, list[EvidenceItem]]):
    """Role groups accepted by ResearchService, with audit status on provider_status."""

    def __init__(self) -> None:
        super().__init__()
        self.provider_status: dict[str, ProviderStatus] = {}


class _ProviderFailure(Exception):
    def __init__(
        self,
        code: StatusCode,
        *,
        http_status: int | None = None,
        vendor_code: str | None = None,
        block_seconds: int | None = 0,
    ) -> None:
        super().__init__(code)
        self.status: ProviderStatus = {"state": "error", "code": code}
        if http_status is not None:
            self.status["http_status"] = http_status
        if vendor_code is not None:
            self.status["vendor_code"] = vendor_code
        self.block_seconds = block_seconds


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(
        self, req: Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


def _https_get(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    try:
        with opener.open(Request(url, headers=dict(headers)), timeout=10) as response:
            limit = 8 * 1024 * 1024
            body = response.read(limit + 1)
            if len(body) > limit:
                raise ValueError("Evidence response is too large")
            return response.status, json.loads(body)
    except HTTPError as error:
        with error:
            return error.code, None


async def _fetch_https(url: str, headers: Mapping[str, str]) -> tuple[int, object]:
    return await asyncio.to_thread(_https_get, url, headers)


def _mapping(values: Mapping[str, str | int] | None, provider: str) -> dict[str, str]:
    result: dict[str, str] = {}
    pattern = r"[0-9]{8}" if provider == OPENDART else r"[0-9]{1,10}"
    for symbol, value in (values or {}).items():
        ticker = symbol.strip().upper()
        code = str(value)
        if (
            not _SYMBOL.fullmatch(ticker) or not re.fullmatch(pattern, code)
            or int(code) == 0 or ticker in result
        ):
            raise ValueError(f"Invalid {provider} symbol mapping")
        result[ticker] = code.zfill(10) if provider == SEC_EDGAR else code
    return result


def _record(
    source: str, published_at: datetime, received_at: datetime, data: dict[str, str]
) -> EvidenceItem:
    return {
        "source": source,
        "published_at": published_at.astimezone(UTC).isoformat(),
        "received_at": received_at.isoformat(),
        "data": data,
    }


class EvidenceSources:
    """Use one instance per event loop and share its SQLite path across local processes.

    Positive daily limits are rolling 24-hour budgets. Alpha Vantage's default is 25;
    configure a higher limit only for a confirmed entitlement. NEWS_SENTIMENT also
    requires explicit endpoint entitlement. OpenDART defaults to 20,000 requests.
    SEC EDGAR uses a rolling one-second limit with at most ten requests.

    Coverage is the latest 50 Alpha Vantage articles within 30 days, the first 100
    OpenDART disclosures within 365 days, and the SEC submissions recent segment.
    Permanent provider blocks persist in the budget database. After correcting provider
    configuration, remove that provider's row in `provider_blocks` before trying again.
    NAVER and social sources are unimplemented.
    """

    def __init__(
        self,
        budget_path: str | Path,
        *,
        alpha_vantage_api_key: str = "",
        alpha_vantage_news_entitled: bool = False,
        alpha_vantage_daily_limit: int = 25,
        opendart_api_key: str = "",
        opendart_corp_codes: Mapping[str, str] | None = None,
        opendart_daily_limit: int = 20_000,
        sec_user_agent: str = "",
        sec_ciks: Mapping[str, str | int] | None = None,
        fetch: Fetch | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        for limit in (alpha_vantage_daily_limit, opendart_daily_limit):
            if type(limit) is not int or limit <= 0:
                raise ValueError("Daily request limits must be positive integers")
        if type(alpha_vantage_news_entitled) is not bool:
            raise ValueError("Alpha Vantage news entitlement must be a boolean")
        if alpha_vantage_daily_limit > 25 and not alpha_vantage_news_entitled:
            raise ValueError("Alpha Vantage limits above 25 require explicit entitlement")
        self._budget_path = Path(budget_path).absolute()
        self._alpha_key = alpha_vantage_api_key.strip()
        self._alpha_entitled = alpha_vantage_news_entitled
        self._dart_key = opendart_api_key.strip()
        self._dart_codes = _mapping(opendart_corp_codes, OPENDART)
        self._sec_ciks = _mapping(sec_ciks, SEC_EDGAR)
        self._sec_user_agent = sec_user_agent.strip()
        if self._sec_user_agent and not re.fullmatch(r"[ -~]+", self._sec_user_agent):
            raise ValueError("SEC User-Agent must be printable ASCII")
        self._budgets = {
            ALPHA_VANTAGE: (alpha_vantage_daily_limit, _DAY),
            OPENDART: (opendart_daily_limit, _DAY),
            SEC_EDGAR: (10, 1),
        }
        self._fetch = fetch if fetch is not None else _fetch_https
        self._clock = clock
        self._locks = {provider: asyncio.Lock() for provider in self._budgets}
        self._unsaved_blocks: dict[str, ProviderStatus] = {}
        self._inflight: dict[tuple[str, str, datetime], asyncio.Task[EvidenceResult]] = {}

    @classmethod
    def from_env(
        cls,
        budget_path: str | Path,
        *,
        environ: Mapping[str, str] | None = None,
        fetch: Fetch | None = None,
        clock: Callable[[], float] = time.time,
    ) -> EvidenceSources:
        """Read TOSSLAB_* settings from an explicit mapping or the process environment.

        OPENDART_CORP_CODES and SEC_CIKS are JSON symbol maps. Supply a name and contact
        address in SEC_USER_AGENT. The two DAILY_LIMIT settings are integers and
        ALPHA_VANTAGE_NEWS_ENTITLED is true or false.
        """
        env = os.environ if environ is None else environ
        entitled = env.get("TOSSLAB_ALPHA_VANTAGE_NEWS_ENTITLED", "false").strip().lower()
        if entitled not in {"true", "false", "1", "0"}:
            raise ValueError("Invalid Alpha Vantage news entitlement")
        try:
            alpha_limit = int(env.get("TOSSLAB_ALPHA_VANTAGE_DAILY_LIMIT", "25"))
            dart_limit = int(env.get("TOSSLAB_OPENDART_DAILY_LIMIT", "20000"))
            dart_codes = json.loads(env.get("TOSSLAB_OPENDART_CORP_CODES", "{}"))
            sec_ciks = json.loads(env.get("TOSSLAB_SEC_CIKS", "{}"))
        except ValueError:
            raise ValueError("Invalid evidence environment settings") from None
        if not isinstance(dart_codes, dict) or not isinstance(sec_ciks, dict):
            raise ValueError("Evidence symbol maps must be JSON objects")
        return cls(
            budget_path,
            alpha_vantage_api_key=env.get("TOSSLAB_ALPHA_VANTAGE_API_KEY", ""),
            alpha_vantage_news_entitled=entitled in {"true", "1"},
            alpha_vantage_daily_limit=alpha_limit,
            opendart_api_key=env.get("TOSSLAB_OPENDART_API_KEY", ""),
            opendart_corp_codes=dart_codes,
            opendart_daily_limit=dart_limit,
            sec_user_agent=env.get("TOSSLAB_SEC_USER_AGENT", ""),
            sec_ciks=sec_ciks,
            fetch=fetch,
            clock=clock,
        )

    async def for_symbol(self, market: str, symbol: str, as_of: datetime) -> EvidenceResult:
        """Fetch eligible role groups and expose per-provider audit status on the result."""
        market, symbol = market.strip().upper(), symbol.strip().upper()
        if market not in {"KR", "US"} or not _SYMBOL.fullmatch(symbol):
            raise ValueError("Evidence requires a supported market and a symbol")
        if not isinstance(as_of, datetime) or as_of.utcoffset() is None:
            raise ValueError("Evidence cutoff must be timezone-aware")
        key = (market, symbol, as_of.astimezone(UTC))
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(self._collect(key))
            self._inflight[key] = task
        return deepcopy(await asyncio.shield(task))

    async def _collect(self, key: tuple[str, str, datetime]) -> EvidenceResult:
        market, symbol, cutoff = key
        result = EvidenceResult()
        try:
            if market == "US":
                await asyncio.gather(
                    self._run(result, ALPHA_VANTAGE, "news", self._alpha, symbol, cutoff),
                    self._run(result, SEC_EDGAR, "fundamentals", self._sec, symbol, cutoff),
                )
            else:
                await self._run(result, OPENDART, "fundamentals", self._dart, symbol, cutoff)
            return result
        finally:
            self._inflight.pop(key)

    async def _run(
        self,
        result: EvidenceResult,
        provider: str,
        group: str,
        get_records: Callable[[str, datetime], Awaitable[list[EvidenceItem]]],
        symbol: str,
        cutoff: datetime,
    ) -> None:
        skip: StatusCode | None = None
        if provider == ALPHA_VANTAGE:
            if not self._alpha_key:
                skip = "missing_credentials"
            elif not self._alpha_entitled:
                skip = "not_entitled"
        elif provider == OPENDART:
            if not self._dart_key:
                skip = "missing_credentials"
            elif symbol not in self._dart_codes:
                skip = "unmapped_symbol"
        elif not self._sec_user_agent:
            skip = "missing_user_agent"
        elif symbol not in self._sec_ciks:
            skip = "unmapped_symbol"
        if skip is not None:
            result.provider_status[provider] = {"state": "skipped", "code": skip}
            return

        async with self._locks[provider]:
            try:
                records = await get_records(symbol, cutoff)
            except _ProviderFailure as failure:
                status = failure.status
                if failure.block_seconds != 0:
                    try:
                        await asyncio.to_thread(self._block, provider, failure)
                    except sqlite3.Error:
                        # Keep refusing requests in this instance if the block cannot be saved.
                        status["budget_persisted"] = False
                        self._unsaved_blocks[provider] = status
            except sqlite3.Error:
                status = {"state": "error", "code": "budget_unavailable"}
            except (KeyError, TypeError, ValueError):
                status = {"state": "error", "code": "invalid_response"}
            else:
                status = {"state": "ok"}
                if records:
                    records.sort(key=lambda item: item["published_at"], reverse=True)
                    result[group] = records
        result.provider_status[provider] = status

    def _reserve(self, provider: str) -> ProviderStatus | None:
        limit, window = self._budgets[provider]
        with closing(sqlite3.connect(self._budget_path, timeout=2)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS requests (
                provider TEXT NOT NULL, started REAL NOT NULL
            )""")
            db.execute("CREATE INDEX IF NOT EXISTS requests_window ON requests (provider, started)")
            db.execute("""CREATE TABLE IF NOT EXISTS provider_blocks (
                provider TEXT PRIMARY KEY, status TEXT NOT NULL, expires REAL
            )""")
            now = self._clock()
            blocked = db.execute(
                "SELECT status FROM provider_blocks "
                "WHERE provider = ? AND (expires IS NULL OR expires > ?)",
                (provider, now),
            ).fetchone()
            if blocked is not None:
                return json.loads(blocked[0])
            db.execute(
                "DELETE FROM requests WHERE provider = ? AND started <= ?", (provider, now - window)
            )
            used = db.execute(
                "SELECT count(*) FROM requests WHERE provider = ?", (provider,)
            ).fetchone()[0]
            if used >= limit:
                code: StatusCode = "rate_limited" if provider == SEC_EDGAR else "quota_exhausted"
                return {"state": "error", "code": code}
            db.execute("INSERT INTO requests VALUES (?, ?)", (provider, now))
        return None

    def _block(self, provider: str, failure: _ProviderFailure) -> None:
        seconds = failure.block_seconds
        expires = None if seconds is None else self._clock() + seconds
        with closing(sqlite3.connect(self._budget_path, timeout=2)) as db, db:
            db.execute(
                """INSERT INTO provider_blocks VALUES (?, ?, ?)
                ON CONFLICT(provider) DO UPDATE SET
                    status = excluded.status, expires = excluded.expires
                WHERE provider_blocks.expires IS NOT NULL
                    AND (excluded.expires IS NULL OR excluded.expires > provider_blocks.expires)""",
                (provider, json.dumps(failure.status), expires),
            )

    async def _request(
        self, provider: str, url: str, *, user_agent: str | None = None
    ) -> tuple[dict[str, Any], datetime]:
        blocked = self._unsaved_blocks.get(provider)
        if blocked is None:
            blocked = await asyncio.to_thread(self._reserve, provider)
        if blocked is not None:
            failure = _ProviderFailure("provider_error")
            failure.status = blocked
            raise failure
        headers = {"Accept": "application/json"}
        if user_agent is not None:
            headers["User-Agent"] = user_agent
        try:
            status, payload = await self._fetch(url, headers)
        except (UnicodeError, ValueError):
            raise _ProviderFailure("invalid_response") from None
        except Exception:
            # Transport exceptions can carry credential-bearing URLs.
            raise _ProviderFailure("transport_error") from None
        if type(status) is not int or not 100 <= status <= 599:
            raise _ProviderFailure("invalid_response")
        if status == 429:
            if provider == SEC_EDGAR:
                raise _ProviderFailure("rate_limited", http_status=status, block_seconds=600)
            raise _ProviderFailure("quota_exhausted", http_status=status, block_seconds=_DAY)
        if status in {401, 403}:
            raise _ProviderFailure("access_denied", http_status=status, block_seconds=None)
        if status != 200:
            raise _ProviderFailure("http_error", http_status=status)
        if not isinstance(payload, dict):
            raise _ProviderFailure("invalid_response")
        return payload, datetime.fromtimestamp(self._clock(), UTC)

    async def _alpha(self, symbol: str, cutoff: datetime) -> list[EvidenceItem]:
        start = cutoff - timedelta(days=30)
        params = urlencode({
            "function": "NEWS_SENTIMENT", "tickers": symbol,
            "time_from": start.strftime("%Y%m%dT%H%M"),
            "time_to": (cutoff + timedelta(minutes=1)).strftime("%Y%m%dT%H%M"),
            "sort": "LATEST", "limit": 50, "apikey": self._alpha_key,
        })
        payload, received = await self._request(
            ALPHA_VANTAGE, f"https://www.alphavantage.co/query?{params}"
        )
        for field in ("Note", "Information", "Error Message"):
            if field not in payload:
                continue
            message = str(payload[field]).lower()
            if field == "Note" or any(hint in message for hint in (
                "rate limit", "call frequency", "quota", "requests per day", "calls per day",
            )):
                raise _ProviderFailure("quota_exhausted", http_status=200, block_seconds=_DAY)
            if any(hint in message for hint in ("premium", "entitlement", "subscribe")):
                raise _ProviderFailure("not_entitled", http_status=200, block_seconds=None)
            if "api key" in message or "apikey" in message:
                raise _ProviderFailure("access_denied", http_status=200, block_seconds=None)
            code: StatusCode = "invalid_request" if field == "Error Message" else "provider_error"
            raise _ProviderFailure(code, http_status=200)
        feed = payload["feed"]
        if not isinstance(feed, list):
            raise ValueError("Invalid news feed")
        records = []
        for row in feed:
            published = datetime.strptime(row["time_published"], "%Y%m%dT%H%M%S")
            published = published.replace(tzinfo=UTC)
            if not start <= published <= cutoff:
                continue
            data = {
                field: row[field] for field in ("title", "summary", "source", "url")
                if isinstance(row.get(field), str) and row[field].strip()
                and self._alpha_key not in unquote(row[field])
            }
            if "url" in data:
                url = urlsplit(data["url"])
                if url.scheme not in {"https", "http"} or not url.hostname or url.username:
                    del data["url"]
            if data:
                records.append(_record(ALPHA_VANTAGE, published, received, data))
        return records

    async def _dart(self, symbol: str, cutoff: datetime) -> list[EvidenceItem]:
        today = cutoff.astimezone(_KOREA).date()
        start = today - timedelta(days=365)
        corp_code = self._dart_codes[symbol]
        params = urlencode({
            "crtfc_key": self._dart_key, "corp_code": corp_code,
            "bgn_de": start.strftime("%Y%m%d"),
            "end_de": (today - timedelta(days=1)).strftime("%Y%m%d"),
            "last_reprt_at": "N", "page_count": 100, "sort": "date", "sort_mth": "desc",
        })
        payload, received = await self._request(
            OPENDART, f"https://opendart.fss.or.kr/api/list.json?{params}"
        )
        status = payload["status"]
        if status == "013":
            return []
        if status == "020":
            raise _ProviderFailure(
                "quota_exhausted", http_status=200, vendor_code="020", block_seconds=_DAY
            )
        if status in {"010", "011", "012", "101", "901"}:
            raise _ProviderFailure(
                "access_denied", http_status=200, vendor_code=status, block_seconds=None
            )
        if status != "000":
            known_code = status if status in {"014", "021", "100", "800", "900"} else None
            raise _ProviderFailure("provider_error", http_status=200, vendor_code=known_code)
        disclosures = payload["list"]
        if not isinstance(disclosures, list):
            raise ValueError("Invalid disclosure list")
        records = []
        for row in disclosures:
            received_date = datetime.strptime(row["rcept_dt"], "%Y%m%d").date()
            if not start <= received_date < today or row.get("corp_code") != corp_code:
                continue
            receipt = row["rcept_no"]
            title = row["report_nm"]
            if not re.fullmatch(r"[0-9]{14}", receipt) or not isinstance(title, str):
                raise ValueError("Invalid disclosure metadata")
            published = datetime.combine(received_date + timedelta(days=1), day_time.min, _KOREA)
            data = {
                "corp_code": corp_code, "receipt_number": receipt,
                "receipt_date": received_date.isoformat(),
            }
            if self._dart_key not in unquote(title):
                data["title"] = title
            records.append(_record(OPENDART, published, received, data))
        return records

    async def _sec(self, symbol: str, cutoff: datetime) -> list[EvidenceItem]:
        cik = self._sec_ciks[symbol]
        payload, received = await self._request(
            SEC_EDGAR, f"https://data.sec.gov/submissions/CIK{cik}.json",
            user_agent=self._sec_user_agent,
        )
        if "cik" in payload and str(payload["cik"]).zfill(10) != cik:
            raise ValueError("SEC submissions CIK does not match the request")
        recent = payload["filings"]["recent"]
        columns = [recent[name] for name in ("accessionNumber", "form", "filingDate")]
        columns.append(recent.get("acceptanceDateTime", [None] * len(columns[-1])))
        if not all(isinstance(column, list) for column in columns):
            raise ValueError("Invalid SEC submissions columns")
        records = []
        for accession, form, filed_on, accepted in zip(*columns, strict=True):
            filing_date = date.fromisoformat(filed_on)
            data = {
                "cik": cik, "accession_number": accession, "form": form, "filing_date": filed_on,
            }
            if accepted in {None, ""}:
                next_date = filing_date + timedelta(days=1)
                published = datetime.combine(next_date, day_time.min, _EASTERN)
            else:
                accepted_at = datetime.fromisoformat(accepted)
                offset = accepted_at.utcoffset()
                if offset is None:
                    raise ValueError("SEC acceptance timestamp requires a timezone")
                data["acceptance_timestamp"] = accepted
                if offset == timedelta(0):
                    # Submissions has contained Eastern wall times labeled UTC. Use the
                    # later interpretation for eligibility and retain the provider value.
                    eastern = accepted_at.replace(tzinfo=_EASTERN)
                    accepted_at = max(
                        accepted_at, eastern.astimezone(UTC),
                        eastern.replace(fold=1).astimezone(UTC),
                    )
                else:
                    data["accepted_at"] = accepted_at.astimezone(UTC).isoformat()
                filed_at = datetime.combine(filing_date, day_time.min, _EASTERN)
                published = max(accepted_at, filed_at)
            if published > cutoff:
                continue
            if not re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", accession):
                raise ValueError("Invalid SEC accession number")
            if not isinstance(form, str):
                raise ValueError("Invalid SEC filing metadata")
            records.append(_record(SEC_EDGAR, published, received, data))
        return records
