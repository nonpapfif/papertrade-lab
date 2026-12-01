"""Offline orchestration tests using real local paper ledgers."""

import asyncio
import io
import json
import sqlite3
import tempfile
import time
import unittest
from collections import Counter
from contextlib import redirect_stdout
from dataclasses import FrozenInstanceError
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from zoneinfo import ZoneInfo

from tosslab.audit import ErrorAudit
from tosslab.cli import main, replay
from tosslab.contracts import Quote
from tosslab.evidence import EvidenceResult
from tosslab.paper import FeePolicy, Intent, PaperAccount
from tosslab.reporting import ResearchResult
from tosslab.session import (
    AccountBinding,
    Evidence,
    MarketResult,
    PriceSample,
    SessionSettings,
    regular_session,
    run_session,
)

_DAY = date(2026, 3, 25)
_ANCHOR = datetime(2026, 3, 25, 14, tzinfo=UTC)
_D = Decimal
_CURRENCY = {"KR": "KRW", "US": "USD"}
_ZERO_FEES = FeePolicy()


def calendar(market, opens, closes, day=_DAY):
    regular = {"startTime": opens.isoformat(), "endTime": closes.isoformat()}
    hours = {"regularMarket": regular}
    if market == "KR":
        hours = {"integrated": hours}
    return {
        "today": {"date": day.isoformat(), **hours},
        "previousBusinessDay": {"date": "2026-03-24"},
        "nextBusinessDay": {"date": "2026-03-26"},
    }


def listing(market, symbol, **overrides):
    return {
        "symbol": symbol, "name": f"{market} fixture {symbol}", "isinCode": None,
        "securityType": "STOCK", "isCommonShare": True,
        **overrides,
    }


def book(market, symbol, at, *, bid="99", ask="100", depth=20):
    return Quote(market, symbol, at, at, ((_D(bid), depth),), ((_D(ask), depth),))


class Fixture:
    def __init__(self, *, opens_in=-0.1, closes_in=0.2):
        self.started = time.monotonic()
        self.opens = self.now() + timedelta(seconds=opens_in)
        self.closes = self.now() + timedelta(seconds=closes_in)
        self.calls: Counter = Counter()
        self.observations = {}
        self.events = []
        self.closed = False

    def now(self):
        return _ANCHOR + timedelta(seconds=time.monotonic() - self.started)

    async def calendar(self, market, day):
        self.calls[market, "calendar"] += 1
        return calendar(market, self.opens, self.closes, day)

    async def listings(self, market):
        self.calls[market, "listings"] += 1
        self.events.append(("listings", market, self.now()))
        return [
            listing(market, "A"), listing(market, "B"),
            listing(market, "FUND", securityType="ETF"),
            {"symbol": "NO-COVERAGE"},
        ]

    async def prices(self, market, symbols):
        self.calls[market, "prices"] += 1
        scan = min(self.calls[market, "prices"], 2)
        stamp = self.observations.setdefault((market, scan), self.now())
        return [
            {"symbol": symbol, "lastPrice": value, "timestamp": stamp.isoformat(),
             "currency": _CURRENCY[market]}
            for symbol, value in (("A", "90" if scan == 1 else "99.00"),
                                  ("B", "95" if scan == 1 else "99"))
            if symbol in symbols
        ]

    async def quote(self, market, symbol, *, held=False):
        self.calls[market, symbol, held] += 1
        self.events.append(("held" if held else "candidate", market, self.now()))
        return book(market, symbol, self.now())

    async def aclose(self):
        self.closed = True


class ContractTests(unittest.TestCase):
    def test_quote_rejects_malformed_depth_and_accepts_off_grid_prices(self):
        quote = book("KR", "005930", _ANCHOR, bid="99.25")
        self.assertEqual(quote.bids[0], (_D("99.25"), 20))
        with self.assertRaises(FrozenInstanceError):
            quote.symbol = "changed"
        invalid_bids = (
            ((_D("99"), True),), ((_D("99"), 0),), ((_D("NaN"), 1),),
            ((_D("98"), 1), (_D("99"), 1)), [(_D("99"), 1)],
        )
        for bids in invalid_bids:
            with self.subTest(bids=bids), self.assertRaises(ValueError):
                Quote("KR", "005930", _ANCHOR, _ANCHOR, bids, quote.asks)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            Quote("KR", "005930", _ANCHOR.replace(tzinfo=None), _ANCHOR, (), ())

    def test_calendar_time_units_holiday_and_exchange_dates(self):
        seoul = ZoneInfo("Asia/Seoul")
        window = regular_session("US", _DAY, calendar(
            "US", datetime(2026, 3, 25, 22, 30, tzinfo=seoul),
            datetime(2026, 3, 26, 5, tzinfo=seoul),
        ))
        assert window is not None
        self.assertEqual(window.opens_at, datetime(2026, 3, 25, 13, 30, tzinfo=UTC))
        self.assertEqual(window.closes_at, datetime(2026, 3, 25, 20, tzinfo=UTC))
        self.assertFalse(window.contains(window.closes_at))
        self.assertIsNone(regular_session(
            "KR", _DAY, {"today": {"date": _DAY.isoformat(), "integrated": None}},
        ))
        korea_open = datetime(2026, 3, 25, 9, tzinfo=seoul)
        kr = calendar("KR", korea_open, korea_open + timedelta(hours=6, minutes=30))
        cutoff = korea_open + timedelta(hours=6, minutes=20)
        kr["today"]["integrated"]["regularMarket"]["singlePriceAuctionStartTime"] = (
            cutoff.isoformat()
        )
        kr_window = regular_session("KR", _DAY, kr)
        assert kr_window is not None
        self.assertEqual(kr_window.closes_at, cutoff)
        malformed = (
            {"date": _DAY.isoformat(), "open": 123, "close": 456},
            {"today": {"date": _DAY.isoformat(), "regularMarket": {
                "startTime": 1_774_444_200, "endTime": 1_774_467_600,
            }}},
            {"today": {"date": _DAY.isoformat(), "regularMarket": {
                "startTime": "2026-03-25T09:30:00", "endTime": "2026-03-25T16:00:00",
            }}},
            calendar("US", _ANCHOR, _ANCHOR - timedelta(hours=1)),
            calendar("US", _ANCHOR, _ANCHOR + timedelta(days=1)),
        )
        for payload in malformed:
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                regular_session("US", _DAY, payload)


class SessionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.audit_path = self.root / "audit.jsonl"
        self.audit = ErrorAudit(self.audit_path)
        self.addCleanup(self.audit.close)

    def binding(self, market, name=None, cash="1000", fees=_ZERO_FEES):
        return AccountBinding(market, self.root / f"{name or market}.sqlite", _D(cash), fees)

    async def run_fixture(self, fixture, bindings, research=None, **overrides):
        settings = {
            "scan_interval": 0.015, "held_interval": 0.006,
            "request_timeout": 0.15, "max_runtime": 0.4, **overrides,
        }
        return await run_session(
            fixture, bindings, self.audit, day=_DAY, clock=fixture.now,
            settings=SessionSettings(**settings), research=research,
        )

    async def test_multimarket_shared_data_fees_and_restart(self):
        fixture = Fixture(opens_in=0.025, closes_in=0.24)
        fees = FeePolicy(_D("100"), _D("50"), "test proportional fees")
        kr, second_kr, us = (
            self.binding("KR", fees=fees), self.binding("KR", "kr-other", fees=fees),
            self.binding("US", cash="350"),
        )
        research_calls = []

        async def research(evidence):
            research_calls.append((evidence.market, evidence.evidence_id))
            return SimpleNamespace(rating="Overweight")

        outcomes = await self.run_fixture(fixture, [kr, second_kr, us], research)
        self.assertEqual([outcome.state for outcome in outcomes], ["closed", "closed"])
        self.assertEqual([outcome.errors for outcome in outcomes], [0, 0])
        self.assertEqual([outcome.research_accepted for outcome in outcomes], [1, 1])
        self.assertEqual(len(set(research_calls)), 2)
        for market in ("KR", "US"):
            self.assertEqual(fixture.calls[market, "calendar"], 1)
            self.assertEqual(fixture.calls[market, "listings"], 1)
            self.assertEqual(fixture.calls[market, "A", False], 1)
            self.assertEqual(fixture.calls[market, "B", False], 0)
        self.assertTrue(all(fixture.opens <= at < fixture.closes for _, _, at in fixture.events))
        for outcome, bindings, shares, cash in (
            (outcomes[0], [kr, second_kr], 9, "91"), (outcomes[1], [us], 3, "50"),
        ):
            self.assertEqual(outcome.exclusions["missing_listing_evidence"], 1)
            self.assertEqual(outcome.exclusions["ineligible_listing"], 1)
            for binding in bindings:
                summary = outcome.accounts[str(binding.path)]
                self.assertEqual(summary.fill_count, 1)
                self.assertEqual(summary.positions[0].quantity, shares)
                self.assertEqual(summary.cash, _D(cash))
                self.assertEqual(len(summary.orders), 1)
                with PaperAccount(
                    binding.path, binding.market, binding.initial_cash, binding.fees,
                ) as reopened:
                    self.assertEqual(reopened.summary(), summary)
                    fill = reopened.fills()[0]
                    self.assertGreater(fill.source_at, summary.orders[0].intent.decided_at)
        self.assertFalse(self.audit_path.exists())

    async def test_no_model_and_non_entry_ratings_never_create_a_buy(self):
        for rating in (None, "Hold", "Underweight", "Sell", "REVIEW", "unsupported", "missing",
                       "exception"):
            with self.subTest(rating=rating):
                fixture = Fixture(closes_in=0.09)
                binding = self.binding("US", name=f"rating-{rating}")

                async def research(evidence):
                    if rating == "exception":
                        raise RuntimeError("Fixture research failure")
                    if rating == "missing":
                        return SimpleNamespace()
                    return SimpleNamespace(rating=rating)

                outcome, = await self.run_fixture(
                    fixture, [binding], research if rating is not None else None,
                )
                self.assertEqual(outcome.accounts[str(binding.path)].orders, ())
                self.assertFalse(any(event[0] == "candidate" for event in fixture.events))
                if rating is None:
                    self.assertEqual(fixture.calls["US", "listings"], 0)
                if rating == "exception":
                    self.assertGreater(outcome.errors, 0)

    async def test_slow_valid_buy_survives_newer_ticks_but_expired_buy_cannot_enter(self):
        class AdvancingPrice(Fixture):
            async def listings(self, market):
                return [listing(market, "A")]

            async def prices(self, market, symbols):
                self.calls["scans"] += 1
                if self.calls["scans"] >= 5:
                    advanced.set()
                return [{
                    "symbol": "A", "lastPrice": str(90 + self.calls["scans"] / 100),
                    "timestamp": self.now().isoformat(), "currency": _CURRENCY[market],
                }]

        for permitted in (True, False):
            with self.subTest(permitted=permitted):
                fixture = AdvancingPrice(closes_in=0.23)
                binding = self.binding("US", name=f"age-{permitted}")
                advanced = asyncio.Event()
                rated_at = []

                async def research(evidence):
                    await advanced.wait()
                    rated_at.append(fixture.now())
                    return SimpleNamespace(rating="Buy")

                outcome, = await self.run_fixture(
                    fixture, [binding], research,
                    max_research_age=timedelta(seconds=1 if permitted else 0.025),
                )
                self.assertEqual(len(rated_at), 1)
                summary = outcome.accounts[str(binding.path)]
                self.assertEqual(summary.fill_count, int(permitted))
                if permitted:
                    self.assertGreater(summary.orders[0].intent.decided_at, rated_at[0])
                    with PaperAccount(binding.path, "US", binding.initial_cash) as account:
                        self.assertGreater(
                            account.fills()[0].source_at, summary.orders[0].intent.decided_at,
                        )
                else:
                    self.assertEqual(outcome.research_discarded, 1)
                    self.assertEqual(summary.orders, ())

    async def test_stalled_candidates_and_research_do_not_block_restored_fill(self):
        research_started = asyncio.Event()

        class StalledFixture(Fixture):
            async def prices(self, market, symbols):
                self.calls[market, "prices"] += 1
                scan = self.calls[market, "prices"]
                return [
                    {"symbol": symbol, "lastPrice": str(80 + scan),
                     "timestamp": self.now().isoformat(), "currency": _CURRENCY[market]}
                    for symbol in symbols
                ]

            async def quote(self, market, symbol, *, held=False):
                if not held:
                    self.calls[market, symbol, held] += 1
                    await asyncio.Future()
                if not research_started.is_set():
                    self.calls[market, symbol, held] += 1
                    return book(market, symbol, self.now(), ask="101")
                return await super().quote(market, symbol, held=held)

        audit_started, release_audit = Event(), Event()
        append = self.audit._append

        def slow_append(batch):
            audit_started.set()
            if not release_audit.wait(2):
                raise OSError("Test did not release the worker")
            append(batch)

        async def research(evidence):
            research_started.set()
            await asyncio.Future()

        with patch.object(self.audit, "_append", side_effect=slow_append):
            try:
                self.audit.record("US", "fixture", ValueError())
                self.assertTrue(await asyncio.to_thread(audit_started.wait, 1))
                fixture = StalledFixture(opens_in=-2, closes_in=0.22)
                binding = self.binding("US")
                with PaperAccount(binding.path, "US", binding.initial_cash) as account:
                    account.submit(Intent(
                        "prior", "US", "HELD", "BUY", 1, _D("100"),
                        fixture.now() - timedelta(seconds=1), "restored/v1",
                    ))
                outcome, = await self.run_fixture(fixture, [binding], research, request_timeout=0.5)
                self.assertEqual(self.audit.status().pending, 1)
            finally:
                release_audit.set()
        self.assertTrue(research_started.is_set())
        self.assertEqual(outcome.state, "closed")
        self.assertEqual(outcome.errors, 0)
        self.assertGreaterEqual(fixture.calls["US", "HELD", True], 5)
        summary = outcome.accounts[str(binding.path)]
        self.assertEqual(summary.fill_count, 1)
        self.assertEqual(summary.positions[0].owner, "restored/v1")
        self.assertEqual(summary.available_cash, _D("900"))
        self.assertEqual(fixture.calls["US", "A", False], 0)
        self.assertGreaterEqual(fixture.calls["US", "prices"], 5)

    async def test_stale_research_is_discarded_without_repeating_evidence(self):
        research_started = asyncio.Event()
        superseded = asyncio.Event()

        class Revisions(Fixture):
            async def prices(self, market, symbols):
                if research_started.is_set():
                    stamp = self.observations.setdefault((market, 3), self.now())
                    superseded.set()
                    return [
                        {"symbol": symbol, "lastPrice": "80", "timestamp": stamp.isoformat(),
                         "currency": _CURRENCY[market]}
                        for symbol in symbols
                    ]
                return await super().prices(market, symbols)

            async def quote(self, market, symbol, *, held=False):
                at = self.now()
                return Quote(market, symbol, at, at, (), ())

        fixture = Revisions(closes_in=0.17)
        binding = self.binding("US")
        calls = []

        async def research(evidence):
            calls.append(evidence.evidence_id)
            research_started.set()
            await superseded.wait()
            return SimpleNamespace(rating="Buy")

        outcome, = await self.run_fixture(fixture, [binding], research)
        self.assertGreaterEqual(len(calls), 1)
        self.assertEqual(outcome.research_discarded, len(calls))
        self.assertEqual(outcome.research_accepted, 0)
        self.assertIsNone(outcome.latest_research)
        self.assertEqual(outcome.accounts[str(binding.path)].orders, ())

    async def test_invalid_calendar_isolated_and_errors_are_audited(self):
        class BadCalendar(Fixture):
            async def calendar(self, market, day):
                if market == "KR":
                    return {"today": {"date": day.isoformat(), "startTime": 900}}
                return await super().calendar(market, day)

        fixture = BadCalendar(closes_in=0.12)
        kr, us = await self.run_fixture(fixture, [self.binding("KR"), self.binding("US")])
        self.assertEqual((kr.state, us.state), ("failed", "closed"))
        self.assertEqual(fixture.calls["KR", "listings"], 0)
        self.assertEqual(kr.errors, 1)
        self.assertEqual(self.audit.close().recorded, 1)
        row = json.loads(self.audit_path.read_text(encoding="utf-8"))
        self.assertEqual((row["market"], row["operation"], row["kind"], row["occurrences"]),
                         ("KR", "calendar_schema", "ValueError", 1))

    async def test_provider_timeouts_do_not_end_the_session(self):
        class DropsQuotes(Fixture):
            async def quote(self, market, symbol, *, held=False):
                if held:
                    await asyncio.Future()
                return await super().quote(market, symbol, held=held)

        fixture = DropsQuotes(closes_in=0.17)
        binding = self.binding("US")
        async def research(evidence):
            return SimpleNamespace(rating="Buy")

        outcome, = await self.run_fixture(fixture, [binding], research, request_timeout=0.015)
        self.assertEqual(outcome.state, "closed")
        self.assertGreater(outcome.errors, 1)
        self.assertEqual(outcome.accounts[str(binding.path)].orders[0].status, "CANCELLED")
        self.assertEqual(self.audit.close().recorded, outcome.errors)
        rows = list(map(json.loads, self.audit_path.read_text(encoding="utf-8").splitlines()))
        self.assertEqual({(row["operation"], row["kind"]) for row in rows},
                         {("held_quote", "TimeoutError")})
        self.assertEqual(sum(row["occurrences"] for row in rows), outcome.errors)

    async def test_exit_requires_next_quote_and_uses_sell_fees(self):
        class FallingBook(Fixture):
            async def listings(self, market):
                return [listing(market, "A")]

            async def quote(self, market, symbol, *, held=False):
                quote = await super().quote(market, symbol, held=held)
                tick = self.calls[market, symbol, held]
                if held and tick >= 3:
                    return book(market, symbol, quote.source_at, bid="98")
                return quote

        fixture = FallingBook(closes_in=0.17)
        fees = FeePolicy(_D("0"), _D("100"), "sell fee estimate")
        binding = self.binding("US", cash="300", fees=fees)
        async def research(evidence):
            return SimpleNamespace(rating="Buy")

        outcome, = await self.run_fixture(fixture, [binding], research)
        summary = outcome.accounts[str(binding.path)]
        self.assertEqual(summary.fill_count, 2)
        self.assertEqual(summary.positions, ())
        self.assertEqual(summary.cash, _D("291.06"))
        self.assertEqual(summary.fees, _D("2.94"))
        with PaperAccount(binding.path, "US", binding.initial_cash, fees) as account:
            self.assertGreater(account.fills()[1].source_at, summary.orders[1].intent.decided_at)

    async def test_deadline_before_open_avoids_scans(self):
        fixture = Fixture(opens_in=0.3, closes_in=1)
        outcome, = await self.run_fixture(fixture, [self.binding("US")], max_runtime=0.02)
        self.assertEqual(outcome.state, "outside_runtime")
        self.assertEqual(fixture.events, [])

    async def test_slow_held_symbol_does_not_delay_faster_symbol_and_older_orders_expire(self):
        class SlowHeld(Fixture):
            async def quote(self, market, symbol, *, held=False):
                if symbol == "SLOW":
                    self.calls[market, symbol, held] += 1
                    await asyncio.Future()
                return await super().quote(market, symbol, held=held)

        fixture = SlowHeld(opens_in=-2, closes_in=0.13)
        binding = self.binding("US")
        with PaperAccount(binding.path, "US", binding.initial_cash) as account:
            for symbol in ("SLOW", "FAST", "YESTERDAY"):
                decided = fixture.now() - timedelta(
                    days=int(symbol == "YESTERDAY"), seconds=1,
                )
                account.submit(Intent(symbol, "US", symbol, "BUY", 1, _D("100"), decided, "seed"))

        outcome, = await self.run_fixture(fixture, [binding], request_timeout=0.3)
        summary = outcome.accounts[str(binding.path)]
        self.assertEqual(
            {order.symbol: order.status for order in summary.orders}, {
                "SLOW": "CANCELLED", "FAST": "FILLED", "YESTERDAY": "CANCELLED",
            },
        )
        self.assertEqual(summary.reserved_cash, _D("0"))
        self.assertEqual(summary.fill_count, 1)
        self.assertEqual(fixture.calls["US", "SLOW", True], 1)
        self.assertGreater(fixture.calls["US", "FAST", True], 2)
        self.assertEqual(fixture.calls["US", "YESTERDAY", True], 0)

    async def test_storage_failure_blocks_only_the_affected_ledger(self):
        fixture = Fixture(opens_in=-2, closes_in=0.12)
        broken = self.binding("US", "broken")
        healthy = self.binding("US", "healthy")
        for binding, symbol in ((broken, "BROKEN"), (healthy, "FAST")):
            with PaperAccount(binding.path, "US", binding.initial_cash) as account:
                account.submit(Intent(
                    symbol, "US", symbol, "BUY", 1, _D("100"),
                    fixture.now() - timedelta(seconds=1), "seed",
                ))

        apply = PaperAccount.apply_quote

        def storage_failure(account, quote, **kwargs):
            if quote.symbol == "BROKEN":
                raise sqlite3.OperationalError("Injected storage failure")
            return apply(account, quote, **kwargs)

        with patch.object(PaperAccount, "apply_quote", storage_failure):
            outcome, = await self.run_fixture(fixture, [broken, healthy])
        self.assertEqual(outcome.blocked_accounts, {str(broken.path): "OperationalError"})
        self.assertEqual(outcome.accounts[str(broken.path)].orders[0].status, "OPEN")
        self.assertEqual(outcome.accounts[str(healthy.path)].fill_count, 1)
        self.assertEqual(fixture.calls["US", "BROKEN", True], 1)
        self.assertEqual(self.audit.close().recorded, 1)


class AuditAndReplayTests(unittest.TestCase):
    def test_cli_feeds_point_in_time_candles_and_inputs_and_closes_research(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            directory, audit = root / "reports", root / "errors.jsonl"
            ledger, budget = root / "account.sqlite", root / "budget.sqlite"
            evidence = Evidence(
                "US", "AAPL", PriceSample(_ANCHOR - timedelta(seconds=2), _D("99")),
                PriceSample(_ANCHOR, _D("100")),
            )
            bars = [
                {
                    "timestamp": (_ANCHOR + timedelta(minutes=m)).isoformat(),
                    "currency": "USD", "openPrice": "100", "highPrice": "101",
                    "lowPrice": "99", "closePrice": "100", "volume": "10",
                }
                for m in range(1, -15, -1)
            ]
            provider = Mock(
                candles=AsyncMock(return_value={"candles": bars, "nextBefore": None}),
                aclose=AsyncMock(),
            )
            provider.usage.return_value = {"MARKET_DATA_CHART": {"/api/v1/candles": 1}}
            inputs = EvidenceResult()
            inputs.provider_status["alpha_vantage"] = {
                "state": "skipped", "code": "missing_credentials",
            }
            sources = Mock(for_symbol=AsyncMock(return_value=inputs))
            report = ResearchResult("one", directory / "one", "Hold", (), {})
            service = Mock(analyze=AsyncMock(return_value=report), aclose=AsyncMock())

            async def run(provider_arg, bindings, error_audit, *, settings, day, research):
                self.assertIs(provider_arg, provider)
                self.assertEqual(bindings[0].fees.buy_bps, _D("3"))
                self.assertIs(await research(evidence), report)
                return (MarketResult("US", state="closed", research_reports=[report.directory]),)

            stdout = io.StringIO()
            with (
                patch("tosslab.market_data.TossMarketData", return_value=provider),
                patch("tosslab.research.ResearchService", return_value=service) as create_service,
                patch("tosslab.evidence.EvidenceSources.from_env", return_value=sources) as env,
                patch("tosslab.cli.run_session", side_effect=run),
                redirect_stdout(stdout),
            ):
                result = main([
                    "session", "--account", "US", str(ledger), "300", "--audit", str(audit),
                    "--research-dir", str(directory), "--research-inputs", str(budget),
                    "--market-fees", "US", "3", "4",
                ])
            self.assertEqual(result, 0)
            snapshot, supplied_inputs = service.analyze.await_args.args
            self.assertIs(supplied_inputs, inputs)
            self.assertEqual(snapshot["provider_status"], inputs.provider_status)
            self.assertEqual(len(snapshot["candles"]), 15)
            self.assertEqual(snapshot["candles"][-1]["timestamp"], _ANCHOR.isoformat())
            self.assertEqual(snapshot["atr"]["value"], "2")
            self.assertEqual(snapshot["atr"]["method"], "simple mean of true range")
            service.aclose.assert_awaited_once()
            provider.aclose.assert_awaited_once()
            provider.candles.assert_awaited_once_with(
                "US", "AAPL", interval="1m", count=30, before=_ANCHOR.isoformat(), adjusted=False,
            )
            sources.for_symbol.assert_awaited_once_with("US", "AAPL", _ANCHOR)
            env.assert_called_once_with(budget.resolve())
            self.assertIn(Path.home() / ".config/secrets",
                          create_service.call_args.args[1].protected_paths)
            self.assertFalse(audit.exists())
            output = json.loads(stdout.getvalue())
            self.assertEqual(output["shutdown"], {"market_data": "closed", "research": "closed"})
            self.assertEqual(output["markets"][0]["research_reports"], [str(report.directory)])
            self.assertEqual(output["toss_usage"], provider.usage.return_value)

    def test_cli_replay_reopens_without_duplicate_fills(self):
        intent = {
            "type": "intent", "market": "US", "symbol": "A", "intent_id": "one",
            "side": "BUY", "quantity": 2, "limit_price": "100.01", "owner": "fixture/v1",
            "decided_at": _ANCHOR.isoformat(),
        }
        at = (_ANCHOR + timedelta(seconds=1)).isoformat()
        quote = {
            "type": "quote", "market": "US", "symbol": "A", "source_at": at,
            "received_at": at, "bids": [["99.95", 2]], "asks": [["100.01", 2]],
        }
        with tempfile.TemporaryDirectory() as scratch:
            tape = Path(scratch) / "books.jsonl"
            ledger = Path(scratch) / "account.sqlite"
            tape.write_text("\n".join(map(json.dumps, (intent, quote, quote))), encoding="utf-8")
            command = (
                "replay", str(tape), "--market", "US", "--cash", "300", "--ledger", str(ledger),
            )
            for _ in range(2):
                stdout = io.StringIO()
                with redirect_stdout(stdout):
                    self.assertEqual(main(list(command)), 0)
                report = json.loads(stdout.getvalue())
                self.assertEqual(report["account"]["cash"], "99.98")
                self.assertEqual(len(report["fills"]), 1)
            with (
                PaperAccount(ledger, "US", _D("300")) as account,
                self.assertRaisesRegex(ValueError, "line 1"),
            ):
                replay(account, io.StringIO('{"type":"quote","market":"KR"}'))
