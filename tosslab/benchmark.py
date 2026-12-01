"""Replay a Finance market-data archive through the paper ledger and error audit."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import tempfile
from collections import deque
from collections.abc import Sequence
from contextlib import ExitStack, closing
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from decimal import ROUND_CEILING, Decimal, localcontext
from pathlib import Path
from threading import Condition, Event, Thread
from time import perf_counter_ns

from .audit import ErrorAudit
from .contracts import Quote
from .market_data import MarketDataError, _parse_orderbook
from .paper import Intent, PaperAccount

_BOOK_SOURCES = ("toss-websocket", "toss-ws", "toss-rest")
_BOOKS = "kind = 'book' AND source_identity IN (?, ?, ?)"
_MAX_QUOTE_AGE = timedelta(seconds=5)
_AUDIT_CAPACITY = 8
_DEFAULT_LIMIT = 20_000
_DEFAULT_SPEED = 60.0


class _StalledAudit(ErrorAudit):
    def __init__(self, path: Path) -> None:
        self.writing = Event()
        self.release = Event()
        super().__init__(path, capacity=_AUDIT_CAPACITY)

    def _append(self, batch: object) -> None:
        self.writing.set()
        self.release.wait()
        raise OSError("Injected audit append failure")


def _timestamp(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("Expected an ISO 8601 timestamp with a timezone")
    return result


def _archive_quote(row: sqlite3.Row) -> Quote:
    book = json.loads(row["payload"], parse_float=Decimal)
    if not isinstance(book, dict) or book.get("symbol", row["symbol"]) != row["symbol"]:
        raise ValueError("Book does not match the archived symbol")
    # Finance also accepted JSON numbers where Toss normally supplies decimal strings.
    for side in ("bids", "asks"):
        if isinstance(book.get(side), list):
            for level in book[side]:
                if isinstance(level, dict):
                    for field in ("price", "volume"):
                        value = level.get(field)
                        if isinstance(value, Decimal):
                            level[field] = format(value, "f")
                        elif type(value) is int:
                            level[field] = str(value)
    quote = _parse_orderbook(row["market"], row["symbol"], book, _timestamp(row["received_time"]))
    if quote.source_at != _timestamp(row["source_time"]):
        raise ValueError("Book does not match the archived source time")
    return quote


def _read_workload(
    archive: Path, lower: float, upper: float, limit: int,
) -> tuple[list[Quote], dict[str, object]]:
    path = archive.resolve()
    uri = f"{path.as_uri()}?mode=ro"
    # Checkpointed WAL archives can otherwise require new sidecars even in read-only mode.
    if not path.with_name(path.name + "-wal").exists():
        uri += "&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only = ON")
        db.execute("BEGIN")
        # Use whole UTC minute bins, counting only rows that overlap the requested range.
        selected = db.execute(
            f"""
            WITH candidates AS (
                SELECT sequence, received_epoch, CAST(received_epoch / 60 AS INTEGER) AS bucket
                FROM market_data_history
                WHERE {_BOOKS} AND received_epoch >= ? AND received_epoch < ?
            )
            SELECT 60 * (bucket - (received_epoch < 60 * bucket)) AS minute_start,
                   count(*) AS records, min(sequence) AS first_seq, max(sequence) AS last_seq
            FROM candidates GROUP BY minute_start ORDER BY records DESC, minute_start ASC LIMIT 1
            """,
            (*_BOOK_SOURCES, lower, upper),
        ).fetchone()
        if selected is None:
            raise ValueError("No Toss book records in the requested archive range")
        minute = selected["minute_start"]
        start, end = max(lower, minute), min(upper, minute + 60)
        rows = db.execute(
            f"""
            SELECT sequence, market, symbol, source_time, received_time, source_identity, payload
            FROM market_data_history
            WHERE {_BOOKS} AND sequence BETWEEN ? AND ?
                AND received_epoch >= ? AND received_epoch < ?
            ORDER BY received_epoch, sequence LIMIT ?
            """,
            (*_BOOK_SOURCES, selected["first_seq"], selected["last_seq"], start, end, limit),
        )
        quotes: list[Quote] = []
        digest = hashlib.sha256()
        source_counts = dict.fromkeys(_BOOK_SOURCES, 0)
        for row in rows:
            digest.update(json.dumps(tuple(row), separators=(",", ":")).encode() + b"\n")
            source_counts[row["source_identity"]] += 1
            try:
                quotes.append(_archive_quote(row))
            except (ValueError, MarketDataError):
                continue

    if not quotes:
        raise ValueError("No books in the selected sample passed the Toss parser")
    read = sum(source_counts.values())
    return quotes, {
        "minute_start": datetime.fromtimestamp(minute, UTC).isoformat(),
        "range_start": datetime.fromtimestamp(start, UTC).isoformat(),
        "range_end_exclusive": datetime.fromtimestamp(end, UTC).isoformat(),
        "matching_records": selected["records"],
        "read_by_source": source_counts,
        "records_truncated": selected["records"] - read,
        "parse_rejections": read - len(quotes),
        "replayed_quotes": len(quotes),
        "sample_sha256": digest.hexdigest(),
    }


def _fixture_orders(quotes: Sequence[Quote]) -> tuple[list[Intent | None], dict[str, Decimal]]:
    last_source: dict[tuple[str, str], datetime] = {}
    orders: list[Intent | None] = []
    cash = dict.fromkeys(sorted({quote.market for quote in quotes}), Decimal(0))
    with localcontext() as ctx:
        ctx.prec = 50
        for index, quote in enumerate(quotes):
            key = quote.market, quote.symbol
            age = quote.received_at - quote.source_at
            previous = last_source.get(key)
            if (
                not quote.bids or not quote.asks or quote.bids[0][0] >= quote.asks[0][0]
                or not timedelta() <= age <= _MAX_QUOTE_AGE
                or (previous is not None and quote.source_at <= previous)
            ):
                orders.append(None)
                continue
            last_source[key] = quote.source_at
            limit = quote.asks[0][0]
            if quote.market == "KR":
                limit = limit.to_integral_value(rounding=ROUND_CEILING)
            orders.append(Intent(
                str(index), quote.market, quote.symbol, "BUY", 1, limit,
                quote.source_at - timedelta(microseconds=1), "benchmark",
            ))
            cash[quote.market] += limit
    return orders, cash


def _percentiles(samples: list[int]) -> dict[str, float] | None:
    if not samples:
        return None
    ordered = sorted(samples)
    return {
        f"p{percentile}": round(ordered[(len(ordered) * percentile - 1) // 100] / 1e6, 6)
        for percentile in (50, 95, 99)
    }


def _replay(
    directory: Path,
    quotes: Sequence[Quote],
    offsets: Sequence[int],
    orders: Sequence[Intent | None],
    cash: dict[str, Decimal],
    *,
    fault: bool,
) -> dict[str, object]:
    process_ns: list[int] = []
    quote_ns: list[int] = []
    wait_ns: list[int] = []
    receipt_ns: list[int] = []
    fill_ns: list[int] = []
    pending: deque[tuple[int, int]] = deque()
    ready = Condition()
    stop = Event()
    backlog_max = returned_fills = 0
    audit = audit_status = None

    def publish() -> None:
        nonlocal backlog_max
        for index, offset in enumerate(offsets):
            if stop.wait(max(0.0, (start + offset - perf_counter_ns()) / 1e9)):
                return
            with ready:
                pending.append((index, perf_counter_ns()))
                backlog_max = max(backlog_max, len(pending))
                ready.notify()

    with ExitStack() as stack:
        accounts = {
            market: stack.enter_context(PaperAccount(
                directory / f"{market}.sqlite", market, cash[market], max_quote_age=_MAX_QUOTE_AGE,
            ))
            for market in cash
        }
        audit = _StalledAudit(directory / "errors.jsonl") if fault else None
        producer = Thread(target=publish, name="benchmark-archive-producer")
        try:
            if audit is not None:
                audit.record("ALL", "benchmark_start", RuntimeError())
                if not audit.writing.wait(2):
                    raise RuntimeError("The injected audit append did not start")
            start = finished = perf_counter_ns()
            producer.start()
            for _ in quotes:
                with ready:
                    ready.wait_for(lambda: bool(pending))
                    index, enqueued = pending.popleft()
                quote, order = quotes[index], orders[index]
                account = accounts[quote.market]
                started = perf_counter_ns()
                if audit is not None:
                    operation = f"benchmark_{index % (2 * _AUDIT_CAPACITY)}"
                    audit.record(quote.market, operation, "error")
                if order is not None:
                    account.submit(order)
                quote_started = perf_counter_ns()
                fills = account.apply_quote(quote)
                finished = perf_counter_ns()
                process_ns.append(finished - started)
                quote_ns.append(finished - quote_started)
                wait_ns.append(started - enqueued)
                receipt_ns.append(finished - enqueued)
                if fills:
                    returned_fills += len(fills)
                    fill_ns.append(finished - quote_started)
            elapsed_ns = finished - start
        finally:
            stop.set()
            if producer.ident is not None:
                producer.join()
            if audit is not None:
                audit.release.set()
                audit_status = audit.close(timeout=2.0)

        actual = sum(account.summary().fill_count for account in accounts.values())

    expected = sum(order is not None for order in orders)
    audit_ok = audit_status is None or (
        audit_status.failed > 0 and not audit_status.worker_alive and audit_status.pending == 0
        and audit_status.dropped + audit_status.failed == len(quotes) + 1
        and audit_status.recorded == 0
    )
    return {
        "case": "stalled_audit" if fault else "baseline",
        "elapsed_ms": round(elapsed_ns / 1e6, 6),
        "backlog_max": backlog_max,
        "queue_wait_ms": _percentiles(wait_ns),
        "receipt_to_processed_ms": _percentiles(receipt_ns),
        "process_ms": _percentiles(process_ns),
        "apply_quote_ms": _percentiles(quote_ns),
        "fill_apply_quote_ms": _percentiles(fill_ns),
        "expected_fills": expected,
        "actual_fills": actual,
        "returned_fills": returned_fills,
        "audit_events": len(quotes) + 1 if fault else 0,
        "audit": asdict(audit_status) if audit_status is not None else None,
        "checks_passed": actual == returned_fills == expected and audit_ok,
    }


def run_benchmark(
    archive: Path,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    limit: int = _DEFAULT_LIMIT,
    speed: float = _DEFAULT_SPEED,
) -> dict[str, object]:
    """Measure durable SQLite ledger calls using recorded receipt gaps and a synthetic fill plan."""
    if any(value is not None and value.utcoffset() is None for value in (start, end)):
        raise ValueError("Range bounds must include a timezone")
    lower = start.timestamp() if start is not None else -math.inf
    upper = end.timestamp() if end is not None else math.inf
    if lower >= upper or not 1 <= limit < 2**63 or not math.isfinite(speed) or speed < 1:
        raise ValueError("Expected start < end, a positive SQLite row limit, and finite speed >= 1")

    quotes, window = _read_workload(archive, lower, upper, limit)
    orders, cash = _fixture_orders(quotes)
    first = quotes[0].received_at
    offsets = [round((quote.received_at - first).total_seconds() * 1e9 / speed) for quote in quotes]
    with tempfile.TemporaryDirectory(prefix="tosslab-benchmark-") as temporary:
        cases = []
        for name, fault in (("baseline", False), ("stalled-audit", True)):
            case_dir = Path(temporary) / name
            case_dir.mkdir()
            cases.append(_replay(case_dir, quotes, offsets, orders, cash, fault=fault))

    return {
        "scope": "paper_ledger_microbenchmark",
        "window": window,
        "replay_speed": speed,
        "row_limit": limit,
        "max_quote_age_seconds": _MAX_QUOTE_AGE.total_seconds(),
        "fill_workload": "One synthetic one-share buy per fresh, newer, uncrossed book",
        "process_timing": "Audit enqueue and intent submission when used, then apply_quote",
        "audit_workload": "Append stalls during replay and fails on release, one error per quote",
        "audit_capacity": _AUDIT_CAPACITY,
        "cases": cases,
        "checks_passed": all(case["checks_passed"] for case in cases),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--archive", type=Path, required=True, help="Finance SQLite archive of Toss WS or REST books",
    )
    parser.add_argument("--start", type=_timestamp, help="Inclusive receipt time (ISO 8601)")
    parser.add_argument("--end", type=_timestamp, help="Exclusive receipt time (ISO 8601)")
    parser.add_argument("--limit", type=int, default=_DEFAULT_LIMIT, help="Maximum sampled rows")
    parser.add_argument(
        "--speed", type=float, default=_DEFAULT_SPEED, help="Receipt clock multiplier",
    )
    parser.add_argument("--output", type=Path, help="Write aggregate JSON to a new file")
    args = parser.parse_args(argv)
    try:
        evidence = run_benchmark(
            args.archive, start=args.start, end=args.end, limit=args.limit, speed=args.speed,
        )
        encoded = json.dumps(evidence, indent=2, sort_keys=True) + "\n"
        if args.output is not None:
            with args.output.open("x", encoding="utf-8") as output:
                output.write(encoded)
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        parser.error(str(error))
    print(encoded, end="")
    return 0 if evidence["checks_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
