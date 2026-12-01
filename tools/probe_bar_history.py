"""Plan or verify a bounded historical candle observation."""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
import shutil
import stat
import subprocess
import uuid
from collections.abc import Generator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
FILES = (
    "tools/probe_bar_history.py",
    "tools/download_client.py",
    "settings.toml",
    "papertrade/__init__.py",
    "papertrade/api.py",
    "papertrade/audit.py",
    "papertrade/core.py",
    "papertrade/clock.py",
    "papertrade/jsonio.py",
)
MARKETS = {
    "KR": ("005930", "KRW", "Asia/Seoul", "2022-11-23"),
    "US": ("AAPL", "USD", "America/New_York", "2021-12-01"),
}
MAX_BYTES = 8 * 1024 * 1024
MAX_SECONDS = 180
GAP = 2
CODES = {
    "sealed_complete": 0,
    "sealed_incomplete": 2,
    "unsealed_tail_unverifiable": 3,
    "invalid": 4,
}


class Refusal(Exception):
    pass


def require(ok: bool, code: str) -> None:
    if not ok:
        raise Refusal(code)


def canonical(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode("ascii")


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def plan(as_of: datetime) -> dict[str, Any]:
    return {
        "version": 1,
        "paths": {
            "identity": "/api/v1/stocks?symbols={symbol}",
            "calendar": "/api/v1/market-calendar/{market}?date={calendar_date}",
            "chart": "/api/v1/candles?symbol={symbol}&interval={interval}&before={before}&count=200&adjusted=false",
        },
        "latest_anchor": {
            "1m": "last calendar session end",
            "1d": "market-local midnight of that trading date",
        },
        "old_daily_anchor": "market-local midnight on fixed civil dates, irrespective of holidays",
        "minute_prestart_anchor": {
            "KR": "day before 23:59:59 Asia/Seoul",
            "US": "day before 19:59:59 America/New_York",
        },
        "identity_check": "current symbol, currency and exchange; no historical identity or activity claim",
        "as_of": as_of.astimezone(UTC).isoformat(),
        "markets": [
            {
                "market": market,
                "symbol": symbol,
                "currency": currency,
                "zone": zone,
                "exchange": EXCHANGE[market],
                "calendar_dates": [as_of.astimezone(ZoneInfo(zone)).date().isoformat(), start],
                "minute_history_start": start,
            }
            for market, (symbol, currency, zone, start) in MARKETS.items()
        ],
        "order_per_market": [
            "identity",
            "calendar_latest",
            "calendar_start",
            "latest_1m",
            "continue_1m",
            "latest_1d",
            "continue_1d",
            "before_start_1m",
            "first_session_1m",
            "old_daily_2000",
            "old_daily_1990",
        ],
        "old_daily_civil_dates": ["2000-01-01", "1990-01-01"],
        "latest": "latest completed of previousBusinessDay and today at as_of",
        "first_session": "today if open, otherwise nextBusinessDay",
        "before_start": "one second before the start of the documented local trading date",
        "continuation": "unchanged nextBefore from the preceding page, missing means incomplete",
        "count": 200,
        "adjusted": False,
        "workers": 1,
        "gap_seconds": GAP,
        "limits": {
            "chart": 16,
            "other": 8,
            "total": 24,
            "seconds": MAX_SECONDS,
            "output_bytes": MAX_BYTES,
        },
    }


def git(*args: str) -> bytes:
    return subprocess.run(
        ["git", "--no-replace-objects", "-c", "core.fsmonitor=false", "-C", str(ROOT), *args],
        check=True,
        capture_output=True,
        env={**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_OPTIONAL_LOCKS": "0"},
    ).stdout


def source(commit: str, live: bool) -> dict[str, Any]:
    import re

    require(bool(re.fullmatch("[0-9a-f]{40}", commit)), "source_commit")
    if live:
        require(
            git("rev-parse", "HEAD").decode().strip() == commit
            and not git("status", "--porcelain", "--untracked-files=all"),
            "source_mismatch",
        )
    files = {}
    for name in FILES:
        blob = git("show", f"{commit}:{name}")
        if live:
            path = ROOT / name
            require(path.resolve() == path and path.read_bytes() == blob, "source_mismatch")
        files[name] = digest(blob)
    if live:
        import importlib

        for name in FILES:
            if name.endswith(".py") and name != FILES[0]:
                module = name[:-3].replace("/", ".").removesuffix(".__init__")
                loaded = importlib.import_module(module)
                require(Path(loaded.__file__ or "").resolve() == ROOT / name, "source_origin")
        require(Path(__file__).resolve() == ROOT / FILES[0], "source_origin")
    return {"commit": commit, "files": files}


def stamp(value: Any) -> datetime:
    require(isinstance(value, str), "timestamp")
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        raise Refusal("timestamp") from None
    require(dt.tzinfo is not None, "timestamp")
    return dt


def validate_page(
    page: Any, market: str, interval: str, before: datetime, lower: datetime | None, as_of: datetime
) -> dict[str, Any]:
    require(isinstance(page, dict) and isinstance(page.get("candles"), list), "page_shape")
    symbol, currency, zone, _ = MARKETS[market]
    require(page.get("symbol", symbol) == symbol and len(page["candles"]) <= 200, "page_identity")
    previous = None
    times = []
    outside = 0
    zero_volume = negative_values = 0
    for row in page["candles"]:
        require(
            isinstance(row, dict)
            and row.get("currency") == currency
            and row.get("symbol", symbol) == symbol,
            "bar_identity",
        )
        t = stamp(row.get("timestamp"))
        require(t <= before and t <= as_of and (previous is None or t < previous), "bar_order")
        require(t.second == t.microsecond == 0, "bar_alignment")
        if interval == "1d":
            local = t.astimezone(ZoneInfo(zone))
            require(
                local.hour == local.minute == 0 and t.utcoffset() == timedelta(hours=9),
                "daily_alignment",
            )
        values = []
        for key in ("openPrice", "highPrice", "lowPrice", "closePrice", "volume"):
            raw = row.get(key)
            require(isinstance(raw, str) and 0 < len(raw) <= 30, "bar_decimal")
            try:
                number = Decimal(raw)
            except InvalidOperation:
                raise Refusal("bar_decimal") from None
            require(number.is_finite(), "bar_decimal")
            values.append(number)
        o, h, low, c, volume = values
        zero_volume += int(volume == 0)
        negative_values += int(any(n < 0 for n in values))
        require(low <= min(o, c) <= max(o, c) <= h, "ohlc")
        times.append(t)
        previous = t
        outside += int(lower is not None and t < lower)
    cursor = page.get("nextBefore")
    if cursor is not None:
        require(stamp(cursor) < before and (not times or stamp(cursor) <= times[-1]), "cursor")
    return {
        "bars": len(times),
        "earliest": times[-1].isoformat() if times else None,
        "latest": times[0].isoformat() if times else None,
        "outside_window": outside,
        "zero_volume": zero_volume,
        "negative_numeric_rows": negative_values,
        "short_page": len(times) < 200,
    }


def safe_path(path: Path) -> None:
    require(path.is_absolute() and path == path.resolve() and ".." not in path.parts, "unsafe_path")


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_seal(temp: Path, final: Path) -> None:
    # macOS renamex_np with RENAME_EXCL atomically refuses an existing destination.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.renamex_np(os.fsencode(temp), os.fsencode(final), 4):
        raise OSError(ctypes.get_errno(), "seal_publish")
    sync_dir(final.parent)


class Evidence:
    def __init__(self, directory: Path, identity: dict[str, Any]) -> None:
        safe_path(directory)
        require(directory.parent.is_dir() and not directory.exists(), "output_exists")
        parent = directory.parent.stat()
        require(parent.st_uid == os.getuid() and not parent.st_mode & 0o022, "unsafe_path")
        directory.mkdir(mode=0o700)
        self.directory = directory
        self.records: list[str] = []
        self.writing = False
        self.saved_counts = {"admitted": 0, "responses": 0, "chart": 0, "other": 0}
        self.size = 0
        self.anchor = self.write("identity.json", identity)
        sync_dir(directory.parent)

    def write(self, name: str, obj: dict[str, Any]) -> str:
        raw = canonical(obj)
        require(
            self.size + len(raw) <= MAX_BYTES
            and shutil.disk_usage(self.directory).free >= MAX_BYTES + len(raw),
            "disk_budget",
        )
        fd = os.open(
            self.directory / name, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600
        )
        with os.fdopen(fd, "wb") as output:
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
        sync_dir(self.directory)
        self.size += len(raw)
        return digest(raw)

    def append(self, **fields: Any) -> None:
        seq = len(self.records) + 1
        item = {
            "sequence": seq,
            "previous": self.records[-1] if self.records else self.anchor,
            **fields,
        }
        self.writing = True
        self.records.append(self.write(f"{seq:03d}.json", item))
        if item["kind"] == "admitted_outcome_unknown":
            tally(self.saved_counts, item["path"] == "/api/v1/candles")
        if "status" in item.get("metadata", {}):
            self.saved_counts["responses"] += 1
        self.writing = False

    def seal(self, outcome: str, reason: str, counts: dict[str, int]) -> str:
        require(not self.writing, "unfinished_record")
        counts.update(self.saved_counts)
        obj = {
            "identity": self.anchor,
            "ordered_records": self.records,
            "count": len(self.records),
            "outcome": outcome,
            "reason": reason,
            "counts": counts,
        }
        checksum = self.write("seal.tmp", obj)
        publish_seal(self.directory / "seal.tmp", self.directory / "seal.json")
        return checksum


EXCHANGE = {"KR": "KOSPI", "US": "NASDAQ"}
PRICES = ("openPrice", "highPrice", "lowPrice", "closePrice", "volume")
PUBLIC_HEADERS = ("X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset", "Retry-After")


def shape(value: Any, required: str, optional: str = "") -> None:
    keys = required.split()
    require(
        isinstance(value, dict)
        and len(value) <= len(keys) + len(optional.split())
        and set(keys) <= value.keys() <= set(keys + optional.split()),
        "withheld",
    )


def fmt(value: Any, pattern: str, limit: int) -> None:
    import re

    require(
        isinstance(value, str)
        and 0 < len(value) <= limit
        and re.fullmatch(pattern, value, re.ASCII) is not None,
        "withheld",
    )


def safe_date(value: Any) -> None:
    fmt(value, r"\d{4}-\d{2}-\d{2}", 10)
    try:
        date.fromisoformat(value)
    except ValueError:
        raise Refusal("withheld") from None


def safe_time(value: Any) -> None:
    fmt(value, r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})", 32)
    try:
        stamp(value)
    except Refusal:
        raise Refusal("withheld") from None


def number_text(value: Any) -> None:
    fmt(value, r"[+-]?\d+(?:\.\d+)?", 30)


def project_identity(result: Any, market: str) -> dict[str, str]:
    require(isinstance(result, list) and len(result) == 1, "withheld")
    row = result[0]
    shape(
        row,
        "symbol name englishName isinCode market securityType isCommonShare status currency sharesOutstanding",
        "listDate delistDate leverageFactor koreanMarketDetail",
    )
    for field in ("name", "englishName", "isinCode"):
        require(isinstance(row[field], str) and 0 < len(row[field]) <= 256, "withheld")
    require(
        row["securityType"]
        in (
            "STOCK",
            "FOREIGN_STOCK",
            "DEPOSITARY_RECEIPT",
            "INFRASTRUCTURE_FUND",
            "REIT",
            "ETF",
            "FOREIGN_ETF",
            "ETN",
            "STOCK_WARRANTS",
        )
        and type(row["isCommonShare"]) is bool
        and row["status"] in ("SCHEDULED", "ACTIVE", "DELISTED"),
        "withheld",
    )
    number_text(row["sharesOutstanding"])
    if row.get("leverageFactor") is not None:
        number_text(row["leverageFactor"])
    for field in ("listDate", "delistDate"):
        if row.get(field) is not None:
            safe_date(row[field])
    detail = row.get("koreanMarketDetail")
    if detail is not None:
        shape(detail, "liquidationTrading nxtSupported krxTradingSuspended", "nxtTradingSuspended")
        require(
            market == "KR"
            and all(
                type(v) is bool or (k == "nxtTradingSuspended" and v is None)
                for k, v in detail.items()
            ),
            "withheld",
        )
    expected = {
        "symbol": MARKETS[market][0],
        "market": EXCHANGE[market],
        "currency": MARKETS[market][1],
    }
    require(all(row[key] == val for key, val in expected.items()), "identity_mismatch")
    return expected


def retain(result: Any, market: str, chart: bool) -> None:
    if chart:
        shape(result, "candles", "nextBefore")
        rows = result["candles"]
        require(isinstance(rows, list) and len(rows) <= 200, "withheld")
        for row in rows:
            shape(row, "timestamp currency " + " ".join(PRICES))
            safe_time(row["timestamp"])
            require(row["currency"] in ("KRW", "USD"), "withheld")
            for key in PRICES:
                number_text(row[key])
        if result.get("nextBefore") is not None:
            safe_time(result["nextBefore"])
    else:
        shape(result, "previousBusinessDay today nextBusinessDay")
        for day in result.values():
            if market == "KR":
                shape(day, "date", "integrated")
                sessions = day.get("integrated")
                if sessions is not None:
                    shape(sessions, "", "preMarket regularMarket afterMarket")
            else:
                shape(day, "date", "dayMarket preMarket regularMarket afterMarket")
                sessions = {k: v for k, v in day.items() if k != "date"}
            safe_date(day["date"])
            for name, session in (sessions or {}).items():
                if session is None:
                    continue
                auction = ""
                if market == "KR":
                    auction = (
                        "singlePriceAuctionEndTime"
                        if name == "afterMarket"
                        else "singlePriceAuctionStartTime"
                    )
                shape(session, "startTime endTime", auction)
                for key, value in session.items():
                    if key != auction or value is not None:
                        safe_time(value)
    require(len(canonical(result)) <= 128 * 1024, "withheld")


def span(day: dict[str, Any], market: str) -> tuple[datetime, datetime] | None:
    sessions = day.get("integrated") if market == "KR" else day
    windows = [
        (stamp(x["startTime"]), stamp(x["endTime"]))
        for x in (sessions or {}).values()
        if isinstance(x, dict)
    ]
    require(all(a < b for a, b in windows), "calendar_window")
    require(
        all(t.utcoffset() == timedelta(hours=9) for window in windows for t in window),
        "calendar_zone",
    )
    return (min(a for a, _ in windows), max(b for _, b in windows)) if windows else None


def requests_for(p: dict[str, Any]) -> Generator[tuple, Any, None]:
    as_of = stamp(p["as_of"])
    for entry in p["markets"]:
        m, sym = entry["market"], entry["symbol"]
        zone = ZoneInfo(entry["zone"])
        yield m, "identity", "/api/v1/stocks", {"symbols": sym}, None
        calendars = []
        for label, when in zip(
            ("calendar_latest", "calendar_start"), entry["calendar_dates"], strict=True
        ):
            cal = yield m, label, f"/api/v1/market-calendar/{m}", {"date": when}, None
            require(
                cal["today"]["date"] == when
                and cal["previousBusinessDay"]["date"] < when < cal["nextBusinessDay"]["date"],
                "calendar_dates",
            )
            calendars.append(cal)
        current, first = calendars
        latest = None
        for key in ("today", "previousBusinessDay"):
            day = current[key]
            window = span(day, m)
            if window and window[1] <= as_of:
                latest = (day["date"], window)
                break
        if latest is None:
            raise Refusal("unresolved_latest")
        trading_date, (start, end) = latest

        def chart(interval: str, before: str, sym: str = sym) -> dict[str, Any]:
            return {
                "symbol": sym,
                "interval": interval,
                "count": 200,
                "adjusted": "false",
                "before": before,
            }

        for interval in ("1m", "1d"):
            anchor = (
                end
                if interval == "1m"
                else datetime.fromisoformat(trading_date).replace(tzinfo=zone)
            )
            page = yield (
                m,
                "latest_" + interval,
                "/api/v1/candles",
                chart(interval, anchor.isoformat()),
                start + timedelta(minutes=1) if interval == "1m" else anchor,
            )
            require(page.get("nextBefore") is not None, "unresolved_continuation")
            yield (
                m,
                "continue_" + interval,
                "/api/v1/candles",
                chart(interval, page["nextBefore"]),
                None,
            )
        midnight = datetime.fromisoformat(entry["minute_history_start"]).replace(tzinfo=zone)
        boundary = midnight - timedelta(hours=4 if m == "US" else 0, seconds=1)
        yield m, "before_start_1m", "/api/v1/candles", chart("1m", boundary.isoformat()), None
        window = span(first["today"], m) or span(first["nextBusinessDay"], m)
        if window is None:
            raise Refusal("unresolved_first_session")
        yield (
            m,
            "first_session_1m",
            "/api/v1/candles",
            chart("1m", window[1].isoformat()),
            window[0] + timedelta(minutes=1),
        )
        for when in p["old_daily_civil_dates"]:
            anchor = datetime.fromisoformat(when).replace(tzinfo=zone)
            yield (
                m,
                "old_daily_" + when[:4],
                "/api/v1/candles",
                chart("1d", anchor.isoformat()),
                None,
            )


def headers(raw: Any) -> dict[str, str]:
    import re
    from email.utils import parsedate_to_datetime

    kept = {}
    for key in PUBLIC_HEADERS:
        value = raw.get(key)
        if value is None:
            continue
        if isinstance(value, str) and re.fullmatch(r"[0-9]{1,9}", value):
            kept[key] = value
        elif (
            key == "Retry-After"
            and isinstance(value, str)
            and re.fullmatch(
                r"(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT",
                value,
            )
        ):
            try:
                parsedate_to_datetime(value)
                kept[key] = value
            except ValueError:
                kept[key] = "withheld"
        else:
            kept[key] = "withheld"
    return kept


def parsed(result: Any, request: tuple, as_of: datetime) -> tuple[dict[str, Any], Any]:
    market, label, _, query, lower = request
    if label == "identity":
        return {
            "kind": "verified_identity_projection",
            "projection": project_identity(result, market),
            "source_payload": "intentionally_not_kept",
        }, None
    chart = "interval" in query
    retain(result, market, chart)
    record = {
        "kind": "returned_result",
        "payload": result,
        "parsed_result_sha256": digest(canonical(result)),
    }
    try:
        if chart:
            record["checks"] = validate_page(
                result, market, query["interval"], stamp(query["before"]), lower, as_of
            )
        else:
            for day in result.values():
                span(day, market)
            require(
                result["today"]["date"] == query["date"]
                and result["previousBusinessDay"]["date"]
                < query["date"]
                < result["nextBusinessDay"]["date"],
                "calendar_dates",
            )
    except Refusal as error:
        record.update(kind="failed_market_check", reason=str(error))
    return record, result


def spacing(meta: dict[str, Any]) -> float:
    h = meta["headers"]
    require("withheld" not in h.values(), "rate_metadata")
    require("Retry-After" not in h and int(h.get("X-RateLimit-Remaining", "1")) > 0, "server_wait")
    limit = int(h.get("X-RateLimit-Limit", "1"))
    require(limit > 0, "rate_metadata")
    return max(GAP, 2 / limit)


def tally(counts: dict[str, int], chart: bool) -> None:
    group = "chart" if chart else "other"
    require(counts[group] < (16 if chart else 8) and counts["admitted"] < 24, "request_limit")
    counts[group] += 1
    counts["admitted"] += 1


def run(p: dict[str, Any], identity: dict[str, Any], directory: Path) -> tuple[int, dict[str, Any]]:
    import signal

    def interrupt(*_: Any) -> None:
        raise Refusal("interrupted")

    prior = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGINT)}
    previous_alarm = signal.signal(
        signal.SIGALRM, lambda *_: (_ for _ in ()).throw(Refusal("time_limit"))
    )
    signal.setitimer(signal.ITIMER_REAL, MAX_SECONDS)
    try:
        return collect(p, identity, directory)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_alarm)
        for sig, handler in prior.items():
            signal.signal(sig, handler)


def collect(
    p: dict[str, Any], identity: dict[str, Any], directory: Path
) -> tuple[int, dict[str, Any]]:
    import time
    import urllib.error

    from papertrade.api import ApiError
    from papertrade.core import Settings
    from tools.download_client import DownloadAuthError, DownloadClient

    safe_path(directory)
    require(not directory.exists() and directory.parent.is_dir(), "output_exists")
    require(shutil.disk_usage(directory.parent).free >= 2 * MAX_BYTES, "disk_budget")
    parent = directory.parent.stat()
    require(parent.st_uid == os.getuid() and not parent.st_mode & 0o022, "unsafe_path")
    client = DownloadClient(Settings.load(ROOT))

    start = time.monotonic()
    wall = time.time()
    last_wall, last_elapsed = wall, 0.0

    def now() -> datetime:
        nonlocal last_wall, last_elapsed
        seconds = time.time()
        elapsed = time.monotonic() - start
        require(0 <= elapsed < MAX_SECONDS, "time_limit")
        require(
            seconds >= last_wall and elapsed >= last_elapsed and abs(seconds - wall - elapsed) <= 2,
            "clock",
        )
        last_wall, last_elapsed = seconds, elapsed
        return datetime.fromtimestamp(seconds, UTC)

    counts = {"admitted": 0, "responses": 0, "chart": 0, "other": 0}
    log = None
    reason = "passed"
    seal_hash = None
    try:
        as_of = stamp(p["as_of"])
        require(timedelta(0) <= now() - as_of < timedelta(days=1), "clock")
        client.access_token()
        log = Evidence(directory, {**identity, "run_id": uuid.uuid4().hex})
        schedule = requests_for(p)
        request = next(schedule)
        next_slot = time.monotonic()
        while True:
            market, label, path, query, lower = request
            now()
            delay = next_slot - time.monotonic()
            if delay > 0:
                require(time.monotonic() + delay < start + MAX_SECONDS, "time_limit")
                time.sleep(delay)
            now()
            meta: dict[str, Any] = {}

            def audit(item: dict[str, Any], meta: dict = meta) -> None:
                meta.update(
                    status=item["status"],
                    headers=headers(item["rate_limit"]),
                    observed=now().isoformat(),
                )

            client.audit = audit
            delegate = client._open
            attempt = counts["admitted"] + 1

            def admit(
                req: Any,
                timeout: float,
                market: str = market,
                label: str = label,
                path: str = path,
                query: dict = query,
                lower: datetime | None = lower,
                meta: dict = meta,
                attempt: int = attempt,
                delegate: Any = delegate,
            ) -> Any:
                now()
                next_counts = counts.copy()
                tally(next_counts, path == "/api/v1/candles")
                assert log is not None
                try:
                    log.append(
                        kind="admitted_outcome_unknown",
                        attempt=attempt,
                        market=market,
                        label=label,
                        path=path,
                        query=query,
                        observed=now().isoformat(),
                        window_start=lower.isoformat() if lower else None,
                    )
                except OSError:
                    raise Refusal("storage_failure") from None
                counts.update(next_counts)
                now()
                try:
                    response = delegate(req, timeout)
                except urllib.error.HTTPError as http:
                    meta.update(
                        status=http.code, headers=headers(http.headers), observed=now().isoformat()
                    )
                    raise
                meta.update(
                    status=response.status,
                    headers=headers(response.headers),
                    observed=now().isoformat(),
                )
                return response

            client.opener.open = admit  # type: ignore[method-assign,assignment]
            try:
                result = client.get(path, **query)
            except (ApiError, DownloadAuthError) as error:
                if "status" in meta:
                    counts["responses"] += 1
                if 200 <= meta.get("status", 0) < 300:
                    reason = "withheld"
                    log.append(kind="withheld", reason=reason, attempt=attempt, metadata=meta)
                    break
                reason = (
                    "authentication" if isinstance(error, DownloadAuthError) else "request_failed"
                )
                log.append(
                    kind=(
                        "failed"
                        if meta or isinstance(error, ApiError) and error.code != "cooldown"
                        else "not_admitted"
                    ),
                    label=label,
                    attempt=attempt,
                    reason=reason,
                    metadata=meta,
                )
                break
            counts["responses"] += 1
            now()
            try:
                record, value = parsed(result, request, as_of)
            except Refusal as error:
                reason = str(error)
                log.append(kind="withheld", reason=reason, attempt=attempt, metadata=meta)
                break
            log.append(attempt=attempt, metadata=meta, **record)
            if record["kind"] == "failed_market_check":
                reason = record["reason"]
                break
            delay = spacing(meta)
            try:
                request = schedule.send(value)
            except StopIteration:
                now()
                break
            next_slot = time.monotonic() + delay
    except (Refusal, DownloadAuthError, OSError) as error:
        reason = (
            str(error)
            if isinstance(error, Refusal)
            else ("authentication" if isinstance(error, DownloadAuthError) else "storage_failure")
        )
    outcome = (
        "sealed_complete"
        if reason == "passed" and counts["responses"] == 22
        else "sealed_incomplete"
    )
    if reason == "storage_failure":
        return 3, {"outcome": "storage_failure", "counts": counts}
    if log is not None:
        try:
            seal_hash = log.seal(outcome, reason, counts)
            if outcome == "sealed_complete":
                now()
        except (OSError, Refusal):
            return 3, {"outcome": "seal_write_failed", "counts": counts}
    return CODES[outcome], {
        "outcome": outcome if log else "preflight_refused",
        "reason": reason,
        "counts": counts,
        "seal_sha256": seal_hash,
    }


def verify(directory: Path, expected: str | None) -> tuple[int, dict[str, Any]]:
    safe_path(directory)
    info = directory.lstat()
    require(
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.getuid()
        and stat.S_IMODE(info.st_mode) == 0o700,
        "invalid",
    )
    import re

    files: dict[str, Path] = {}
    size = 0
    for path in directory.iterdir():
        require(
            bool(re.fullmatch(r"(?:identity\.json|seal\.(?:json|tmp)|[0-9]{3}\.json)", path.name)),
            "invalid",
        )
        info = path.lstat()
        require(
            stat.S_ISREG(info.st_mode)
            and info.st_uid == os.getuid()
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_nlink == 1,
            "invalid",
        )
        size += info.st_size
        require(size <= MAX_BYTES and len(files) <= 52, "invalid")
        files[path.name] = path

    def read(name: str) -> tuple[dict[str, Any], bytes]:
        fd = os.open(files.pop(name), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            current = os.fstat(fd)
            require(
                stat.S_ISREG(current.st_mode)
                and stat.S_IMODE(current.st_mode) == 0o600
                and current.st_uid == os.getuid()
                and current.st_nlink == 1,
                "invalid",
            )
            raw = stream.read(MAX_BYTES + 1)
            require(len(raw) <= MAX_BYTES, "invalid")
        obj = json.loads(raw)
        require(isinstance(obj, dict) and canonical(obj) == raw, "invalid")
        return obj, raw

    identity, raw = read("identity.json")
    shape(identity, "plan plan_sha256 source run_id")
    fmt(identity["run_id"], r"[0-9a-f]{32}", 32)
    p = identity["plan"]
    as_of = stamp(p["as_of"])
    require(p == plan(as_of) and identity["plan_sha256"] == digest(canonical(p)), "invalid")
    require(identity["source"] == source(identity["source"]["commit"], False), "invalid")
    anchor = digest(raw)
    previous = anchor
    records: list[str] = []
    counts = {"admitted": 0, "responses": 0, "chart": 0, "other": 0}
    schedule = requests_for(p)
    request = next(schedule)
    pending = False
    terminal = None
    while f"{len(records) + 1:03d}.json" in files:
        item, raw = read(f"{len(records) + 1:03d}.json")
        require(
            terminal is None
            and item.pop("sequence") == len(records) + 1
            and item.pop("previous") == previous,
            "invalid",
        )
        market, label, path, query, lower = request
        kind = item.get("kind")
        if kind == "admitted_outcome_unknown":
            require(not pending, "invalid")
            tally(counts, path == "/api/v1/candles")
            observed = item.get("observed")
            safe_time(observed)
            require(
                item
                == {
                    "kind": kind,
                    "attempt": counts["admitted"],
                    "market": market,
                    "label": label,
                    "path": path,
                    "query": query,
                    "observed": observed,
                    "window_start": lower.isoformat() if lower else None,
                },
                "invalid",
            )
            pending = True
        else:
            meta = item.pop("metadata")
            require(isinstance(meta, dict), "invalid")
            if meta:
                shape(meta, "status headers observed")
                safe_time(meta["observed"])
                require(
                    type(meta["status"]) is int
                    and 100 <= meta["status"] <= 599
                    and meta["headers"] == headers(meta["headers"]),
                    "invalid",
                )
                counts["responses"] += 1
            off = int(not pending)
            attempt = item.pop("attempt")
            require(type(attempt) is int and attempt == counts["admitted"] + off, "invalid")
            if kind in ("failed", "not_admitted"):
                require(
                    item == {"kind": kind, "label": label, "reason": item.get("reason")}
                    and item["reason"] in ("request_failed", "authentication"),
                    "invalid",
                )
                require(
                    (kind != "not_admitted" or not meta) and (kind != "failed" or pending),
                    "invalid",
                )
                terminal = item["reason"]
            elif kind == "withheld":
                require(
                    pending
                    and meta
                    and 200 <= meta["status"] < 300
                    and item
                    in (
                        {"kind": kind, "reason": "withheld"},
                        {"kind": kind, "reason": "identity_mismatch"},
                    ),
                    "invalid",
                )
                terminal = item["reason"]
            else:
                require(pending and meta and 200 <= meta["status"] < 300, "invalid")
                if label == "identity":
                    expected_projection = {
                        "symbol": MARKETS[market][0],
                        "currency": MARKETS[market][1],
                        "market": EXCHANGE[market],
                    }
                    require(
                        item
                        == {
                            "kind": "verified_identity_projection",
                            "projection": expected_projection,
                            "source_payload": "intentionally_not_kept",
                        },
                        "invalid",
                    )
                    value = None
                else:
                    check, value = parsed(item["payload"], request, as_of)
                    require(check == item, "invalid")
                    terminal = check.get("reason")
                if terminal is None:
                    try:
                        spacing(meta)
                        request = schedule.send(value)
                    except StopIteration:
                        terminal = "passed"
                    except Refusal as error:
                        terminal = str(error)
            pending = False
        previous = digest(raw)
        records.append(previous)
    published = "seal.json" in files
    if not published and "seal.tmp" not in files:
        require(expected is None and not files, "invalid")
        return 3, {"outcome": "unsealed_tail_unverifiable", "remaining_records": len(records)}
    require(published or expected is None, "invalid")
    seal, raw = read("seal.json" if published else "seal.tmp")
    require(not files and (expected is None or expected == digest(raw)), "invalid")
    reason = seal.get("reason")
    allowed = {
        "passed",
        "interrupted",
        "clock",
        "authentication",
        "time_limit",
        "disk_budget",
        "storage_failure",
        "request_limit",
        "rate_metadata",
        "server_wait",
    }
    require(
        type(reason) is str and (reason == terminal or reason in allowed - {"passed"}), "invalid"
    )
    complete = terminal == reason == "passed" and not pending and counts["responses"] == 22
    outcome = "sealed_complete" if complete else "sealed_incomplete"
    require(
        type(seal.get("count")) is int
        and isinstance(seal.get("counts"), dict)
        and all(type(v) is int for v in seal["counts"].values()),
        "invalid",
    )
    require(
        seal
        == {
            "identity": anchor,
            "ordered_records": records,
            "count": len(records),
            "outcome": outcome,
            "reason": reason,
            "counts": counts,
        },
        "invalid",
    )
    if not published:
        return 3, {"outcome": "unsealed_tail_unverifiable", "remaining_records": len(records)}
    return CODES[outcome], {"outcome": outcome, "counts": counts, "seal_sha256": digest(raw)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--verify", type=Path)
    parser.add_argument("--as-of")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--expected-plan")
    parser.add_argument("--expected-source")
    parser.add_argument("--expected-seal")
    args = parser.parse_args(argv)
    try:
        if args.verify is not None:
            code, result = verify(args.verify, args.expected_seal)
        else:
            as_of = (
                stamp(args.as_of)
                if args.as_of
                else datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
            )
            p = plan(as_of)
            checksum = digest(canonical(p))
            if args.execute:
                require(args.output is not None and args.expected_plan == checksum, "plan_mismatch")
                identity = source(args.expected_source or "", True)
                code, result = run(
                    p, {"plan": p, "plan_sha256": checksum, "source": identity}, args.output
                )
            else:
                code, result = 0, {"plan": p, "plan_sha256": checksum}
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 -- never expose provider exception text
        code, result = 4, {"outcome": "invalid"}
    print(canonical(result).decode("ascii"))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
