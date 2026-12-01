"""Command-line entry points for a read-only Toss session and local book replay."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import sys
from dataclasses import fields, is_dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TextIO

from .audit import ErrorAudit
from .contracts import Quote
from .paper import AccountSummary, FeePolicy, Intent, PaperAccount
from .session import AccountBinding, Evidence, SessionSettings, run_session


def _json_default(value: object) -> object:
    if isinstance(value, (Decimal, Path)):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: getattr(value, field.name) for field in fields(value)}
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def _emit(value: object) -> None:
    print(json.dumps(value, default=_json_default, ensure_ascii=False, sort_keys=True))


def _decimal(raw: object) -> Decimal:
    if not isinstance(raw, (str, int, Decimal)) or isinstance(raw, bool):
        raise TypeError("Expected an exact decimal value")
    try:
        value = Decimal(raw)
    except InvalidOperation:
        raise ValueError("Expected an exact decimal value") from None
    if not value.is_finite():
        raise ValueError("Expected a finite decimal value")
    return value


def _aware(raw: object) -> datetime:
    if not isinstance(raw, str):
        raise TypeError("Expected an ISO 8601 timestamp")
    value = datetime.fromisoformat(raw)
    if value.utcoffset() is None:
        raise ValueError("Expected a timezone-aware timestamp")
    return value


def replay(account: PaperAccount, tape: TextIO) -> AccountSummary:
    """Replay timestamped intent, quote, and cancellation events in file order."""
    previous_at: datetime | None = None
    for line_number, line in enumerate(tape, 1):
        if not line.strip():
            continue
        try:
            row = json.loads(line, parse_float=Decimal)
            if not isinstance(row, dict) or row.get("market") != account.market:
                raise ValueError("Replay event market must match the ledger")
            kind = row["type"]
            event: Intent | Quote | str
            if kind == "intent":
                at = _aware(row["decided_at"])
                event = Intent(
                    row["intent_id"], row["market"], row["symbol"], row["side"],
                    row["quantity"], _decimal(row["limit_price"]), at, row["owner"],
                )
            elif kind == "quote":
                received = _aware(row["received_at"])
                at = _aware(row["now"]) if "now" in row else received
                event = Quote(
                    row["market"], row["symbol"], _aware(row["source_at"]), received,
                    tuple((_decimal(price), quantity) for price, quantity in row["bids"]),
                    tuple((_decimal(price), quantity) for price, quantity in row["asks"]),
                )
            elif kind == "cancel":
                at = _aware(row["at"])
                event = row["intent_id"]
                if not isinstance(event, str):
                    raise ValueError("Replay cancellation requires a string intent ID")
            else:
                raise ValueError("Unknown replay event")
            if previous_at is not None and at < previous_at:
                raise ValueError("Replay events must be in nondecreasing processing order")
            if isinstance(event, Intent):
                account.submit(event)
            elif isinstance(event, Quote):
                account.apply_quote(event, now=at)
            else:
                account.cancel(event)
            previous_at = at
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(f"Invalid replay event on line {line_number}: {error}") from error
    return account.summary()


def _fee_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--buy-bps", default="0")
    parser.add_argument("--sell-bps", default="0")
    parser.add_argument("--fee-label")
    parser.add_argument("--max-quote-age", type=float, default=5.0, metavar="SECONDS")


def _fees(args: argparse.Namespace) -> FeePolicy:
    buy, sell = _decimal(args.buy_bps), _decimal(args.sell_bps)
    default_label = "zero-cost fixture" if buy == sell == 0 else "configured fee estimate"
    label = args.fee_label or default_label
    return FeePolicy(buy, sell, label)


def _candle_evidence(page: dict, evidence: Evidence) -> dict:
    currency = "KRW" if evidence.market == "KR" else "USD"
    fields = ("openPrice", "highPrice", "lowPrice", "closePrice", "volume")
    by_time: dict[datetime, tuple[Decimal, ...]] = {}
    conflicted: set[datetime] = set()
    for row in page.get("candles", ()):
        if not isinstance(row, dict) or row.get("currency") != currency:
            continue
        try:
            at = _aware(row.get("timestamp")).astimezone(UTC)
            prices = tuple(_decimal(row.get(field)) for field in fields)
        except (TypeError, ValueError):
            continue
        opened, high, low, closed, volume = prices
        if (
            at > evidence.current.at or low <= 0 or volume < 0
            or not low <= opened <= high or not low <= closed <= high
        ):
            continue
        if at in by_time and by_time[at] != prices:
            conflicted.add(at)
        by_time[at] = prices

    ordered = sorted((at, values) for at, values in by_time.items() if at not in conflicted)
    snapshot: dict = {
        "candles": [
            {"timestamp": at.isoformat(), "currency": currency,
             **dict(zip(fields, map(str, values), strict=True))}
            for at, values in ordered
        ],
        "candle_provenance": {
            "source": "Toss Securities", "interval": "1m", "adjusted": False,
            "timestamp": "completed interval end", "included": len(ordered),
            "conflicting_timestamps_excluded": len(conflicted),
        },
    }
    window = ordered[-15:]
    if len(window) == 15 and all(
        at - previous == timedelta(minutes=1)
        for (previous, _), (at, _) in zip(window[:-1], window[1:], strict=True)
    ):
        ranges = [
            max(high - low, abs(high - previous[3]), abs(low - previous[3]))
            for (_, previous), (_, (_, high, low, _, _)) in zip(
                window[:-1], window[1:], strict=True,
            )
        ]
        snapshot["atr"] = {
            "value": str(sum(ranges) / 14), "period": 14,
            "method": "simple mean of true range", "timeframe": "1m",
            "currency": currency, "source": "Toss Securities",
            "window_start": window[1][0].isoformat(), "as_of": window[-1][0].isoformat(),
        }
    return snapshot


async def _session(args: argparse.Namespace) -> int:
    from .evidence import EvidenceSources
    from .market_data import TossMarketData
    from .research import CodexSettings, ResearchService

    fees = _fees(args)
    by_market: dict[str, FeePolicy] = {}
    for market, buy, sell in args.market_fees:
        if market not in {"KR", "US"} or market in by_market:
            raise ValueError("Specify market fees once for each selected market")
        by_market[market] = FeePolicy(
            _decimal(buy), _decimal(sell), args.fee_label or f"{market} configured fee estimate",
        )
    quote_age = timedelta(seconds=args.max_quote_age)
    bindings = [
        AccountBinding(market, Path(path), _decimal(cash), by_market.get(market, fees), quote_age)
        for market, path, cash in args.account
    ]
    markets = {binding.market for binding in bindings}
    if markets - {"KR", "US"}:
        raise ValueError("Every account must specify KR or US")
    if by_market.keys() - markets:
        raise ValueError("Market fees require an account in that market")
    ledgers = {binding.path.resolve() for binding in bindings}
    audit_path = args.audit.resolve()
    if audit_path in ledgers or len(ledgers) != len(bindings):
        raise ValueError("Every ledger and the audit log require distinct paths")
    if audit_path.exists():
        if any(path.exists() and audit_path.samefile(path) for path in ledgers):
            raise ValueError("Every ledger and the audit log require distinct files")
        with audit_path.open("rb") as existing:
            if existing.read(16) == b"SQLite format 3\x00":
                raise ValueError("The audit log requires a JSONL path")
    settings = SessionSettings(
        scan_interval=args.scan_interval,
        held_interval=args.held_interval,
        request_timeout=args.request_timeout,
        max_runtime=args.max_runtime,
        max_evidence_age=timedelta(seconds=args.max_evidence_age),
        max_research_age=timedelta(seconds=args.max_research_age),
    )
    service = None
    sources = None
    research = None
    if args.research_inputs is not None and args.research_dir is None:
        raise ValueError("--research-inputs requires --research-dir")
    if args.research_dir is not None:
        budget = (args.research_inputs or args.research_dir / "provider-budget.sqlite").resolve()
        if budget in ledgers or budget == audit_path:
            raise ValueError("The evidence database requires a separate path")
        if budget.exists() and any(
            path.exists() and budget.samefile(path) for path in ledgers | {audit_path}
        ):
            raise ValueError("The evidence database requires a separate file")
        if args.research_dir.resolve() in ledgers | {audit_path, budget}:
            raise ValueError("The research directory requires a separate path")
        budget.parent.mkdir(parents=True, exist_ok=True)
        sources = EvidenceSources.from_env(budget)
        home_config = Path.home() / ".config"
        xdg_config = Path(os.environ.get("XDG_CONFIG_HOME") or home_config)
        sqlite_paths = tuple(sorted(ledgers | {budget}))
        sidecars = tuple(
            path.with_name(path.name + suffix)
            for path in sqlite_paths for suffix in ("-journal", "-wal", "-shm")
        )
        service = ResearchService(args.research_dir, CodexSettings(
            protected_paths=(
                *sqlite_paths, *sidecars, audit_path, home_config / "secrets",
                xdg_config / "secrets",
            ),
        ))

    provider = TossMarketData()
    audit = ErrorAudit(audit_path)
    provider_blocks: set[tuple[str, str]] = set()
    if service is not None and sources is not None:
        active_service, active_sources = service, sources

        async def candles(evidence: Evidence) -> dict:
            try:
                async with asyncio.timeout(settings.request_timeout):
                    return await provider.candles(
                        evidence.market, evidence.symbol, interval="1m", count=30,
                        before=evidence.current.at.isoformat(), adjusted=False,
                    )
            except Exception as error:  # noqa: BLE001 - Optional input failures are audited.
                audit.record(evidence.market, "research_candles", error)
                return {}

        async def analyze(evidence: Evidence) -> object:
            page, inputs = await asyncio.gather(
                candles(evidence),
                active_sources.for_symbol(evidence.market, evidence.symbol, evidence.current.at),
            )
            for name, status in inputs.provider_status.items():
                code = status.get("code", "")
                if status["state"] != "error" or code == "budget_unavailable":
                    continue
                key = (name, code)
                if code in {"access_denied", "not_entitled", "quota_exhausted", "rate_limited"}:
                    if "http_status" not in status or key in provider_blocks:
                        continue
                    provider_blocks.add(key)
                audit.record(evidence.market, f"{name}_{code}", "ProviderError")
            return await active_service.analyze({
                "market": evidence.market,
                "symbol": evidence.symbol,
                "as_of": evidence.current.at.isoformat(),
                "evidence_id": evidence.evidence_id,
                **evidence.snapshot(),
                **_candle_evidence(page, evidence),
                "provider_status": inputs.provider_status,
            }, inputs)

        research = analyze

    shutdown = {"market_data": "closed", "research": "disabled" if service is None else "closed"}
    try:
        outcomes = await run_session(
            provider, bindings, audit, settings=settings, day=args.day, research=research,
        )
    finally:
        if service is not None:
            try:
                await service.aclose()
            except Exception as error:  # noqa: BLE001 - Preserve and report shutdown failures.
                audit.record("ALL", "research_close", error)
                shutdown["research"] = "failed"
        try:
            await provider.aclose()
        except Exception as error:  # noqa: BLE001 - Preserve and report shutdown failures.
            audit.record("ALL", "market_data_close", error)
            shutdown["market_data"] = "failed"
        finally:
            audit_status = await asyncio.to_thread(audit.close)
    _emit({
        "markets": outcomes, "audit": audit_status, "toss_usage": provider.usage(),
        "shutdown": shutdown,
        "research_dir": args.research_dir.resolve() if args.research_dir is not None else None,
    })
    return int(
        "failed" in shutdown.values() or audit_status.recorded > 0
        or any(outcome.state == "failed" or outcome.errors for outcome in outcomes)
        or audit_status.failed > 0 or audit_status.dropped > 0 or audit_status.pending > 0
    )


def _replay(args: argparse.Namespace) -> int:
    if args.tape.resolve() == args.ledger.resolve():
        raise ValueError("The replay tape requires a separate path from the ledger")
    with args.tape.open(encoding="utf-8") as tape, PaperAccount(
        args.ledger, args.market, _decimal(args.cash), _fees(args),
        max_quote_age=timedelta(seconds=args.max_quote_age),
    ) as account:
        summary = replay(account, tape)
        _emit({"account": summary, "fills": account.fills()})
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="tosslab")
    commands = parser.add_subparsers(dest="command", required=True)
    session = commands.add_parser("session", help="Run a calendar-gated paper session")
    session.add_argument(
        "--account", nargs=3, action="append", required=True, metavar=("MARKET", "LEDGER", "CASH"),
        help="A distinct ledger and initial balance in the market's native currency",
    )
    session.add_argument("--day", type=date.fromisoformat, help="Exchange-local YYYY-MM-DD")
    session.add_argument("--audit", "--audit-db", type=Path, required=True, help="Error-only JSONL")
    session.add_argument("--research-dir", type=Path, help="Enable research and rating-gated entries")
    session.add_argument(
        "--research-inputs", type=Path, metavar="BUDGET_DB",
        help="Shared usage database for optional evidence providers",
    )
    session.add_argument("--scan-interval", type=float, default=15.0, metavar="SECONDS")
    session.add_argument("--held-interval", type=float, default=1.0, metavar="SECONDS")
    session.add_argument("--request-timeout", type=float, default=8.0, metavar="SECONDS")
    session.add_argument("--max-runtime", type=float, default=86400.0, metavar="SECONDS")
    session.add_argument("--max-evidence-age", type=float, default=60.0, metavar="SECONDS")
    session.add_argument("--max-research-age", type=float, default=600.0, metavar="SECONDS")
    session.add_argument(
        "--market-fees", nargs=3, action="append", default=[],
        metavar=("MARKET", "BUY_BPS", "SELL_BPS"), help="Override assumed fees for one market",
    )
    _fee_arguments(session)
    offline = commands.add_parser("replay", help="Replay a local JSONL tape into a paper ledger")
    offline.add_argument("tape", type=Path)
    offline.add_argument("--market", choices=("KR", "US"), required=True)
    offline.add_argument("--ledger", type=Path, required=True)
    offline.add_argument("--cash", required=True)
    _fee_arguments(offline)
    args = parser.parse_args(argv)
    try:
        if args.command == "session":
            return asyncio.run(_session(args))
        return _replay(args)
    except (OSError, TypeError, ValueError, OverflowError, sqlite3.Error) as error:
        print(f"tosslab: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
