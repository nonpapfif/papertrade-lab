"""Finite market-data-only integration campaign for the asynchronous paper engine."""

from __future__ import annotations

import argparse
import asyncio
import copy
import gzip
import hashlib
import json
import math
import os
import signal
import sqlite3
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from contextlib import ExitStack, nullcontext
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, TextIO
from urllib.error import HTTPError

from papertrade.api import ApiError, MarketClient, retryable_feed_failure
from papertrade.clock import utc_iso as now
from papertrade.core import SafetyError, Settings
from papertrade.jsonio import journal_json as encode
from papertrade.jsonio import private_json
from tools.account_executor import AccountAction, AccountExecutor, AccountResult
from tools.adaptive_journal import AdaptiveJournal, JournalError, digest
from tools.async_layered_paper import (
    NET_TARGET_BLOCKED,
    AsyncLayeredPaper,
    ProcessingClock,
    seconds,
)
from tools.kr_broker_profile import eligible as eligible_kr_stock
from tools.layered_paper import (
    REBOUND_NET_TARGET,
    REBOUND_SPREAD_GUARDED,
    Feature,
    assign,
    eligible_stock,
    feature_from_bars,
    midpoint_changes,
)
from tools.live_execution import DEFAULT_FEES, EXECUTION_LIQUIDITY_VERSION, KR_FEES, classify_book
from tools.live_feed import MAX_AGE_SECONDS, LiveFeed
from tools.market_data_adapter import MarketDataAdapter
from tools.market_data_gateway import DataResult, MarketDataGateway
from tools.market_data_repository import DataRecord, DataRequest, MarketDataRepository
from tools.market_stream import receive_market_stream
from tools.paper_market import KR, US, PaperMarket
from tools.probe_toss_websocket import (
    KR_SYMBOL,
    ROOT,
    CachedTokenClient,
    TokenLifetimeError,
    error_details,
    read_spec,
)
from tools.runtime_audit import DISPATCH_BACKLOG_TIMEOUT, DISPATCH_TIMEOUT, RuntimeAudit
from tools.shared_feed_slots import SharedFeedSlots, recorded_slot_end, validate_session_seeds
from tools.slot_control import SlotControl
from tools.source_identity import file_digest
from tools.strategy_catalog import ENTRY_OPTIONS
from tools.us_adaptive_ai import ASTRA, SOL, propose

SOURCES = (
    "tools/run_async_live_validation.py",
    "papertrade/__init__.py",
    "papertrade/ai.py",
    "papertrade/api.py",
    "papertrade/audit.py",
    "papertrade/clock.py",
    "papertrade/core.py",
    "papertrade/jsonio.py",
    "tools/account_executor.py",
    "tools/adaptive_journal.py",
    "tools/autotest_jobs.py",
    "tools/async_layered_paper.py",
    "tools/kr_broker_profile.py",
    "tools/kr_comparison_ai.py",
    "tools/layered_paper.py",
    "tools/live_execution.py",
    "tools/live_feed.py",
    "tools/market_data_adapter.py",
    "tools/market_data_gateway.py",
    "tools/market_data_repository.py",
    "tools/market_stream.py",
    "tools/paper_market.py",
    "tools/probe_toss_websocket.py",
    "tools/runtime_audit.py",
    "tools/shared_feed_slots.py",
    "tools/slot_control.py",
    "tools/source_identity.py",
    "tools/strategy_catalog.py",
    "tools/toss_order_contract.py",
    "tools/us_adaptive_ai.py",
)
HELD_QUOTE_RETRY_SECONDS = 5.0
STALE_BOOK_RETRY_SECONDS = 2 * HELD_QUOTE_RETRY_SECONDS

MARKET_CAPABILITY_SNAPSHOT = {
    "source": "https://openapi.tossinvest.com/openapi-docs/latest/openapi.json",
    "retrieved": "2026-11-04",
    "version": "1.2.28",
    "sha256": "18fdc96fdf632e4869c765ed0cb169049c5310a1c48e10b40e47a71f52aa7a45",
}
KR_COST_EVIDENCE = {
    "as_of": "2026-11-04",
    "status": "unverified_toss_api_fee_scenario",
    "commission": "0.015% commission assumed on each side, unrounded",
    "sale_tax": "0.20% ordinary KOSPI/KOSDAQ stock sale tax, unrounded",
    "settlement": "Simulated sale proceeds available immediately; broker buying power unverified",
}
MARKETS = {"US": US, "KR": KR}
US_COST_EVIDENCE = {
    "as_of": "2026-11-04",
    "status": "unverified_toss_api_fee_scenario",
    "commission": "0.1% app-disclosed rate assumed for API, no exemption applied",
    "sec": "Regulatory rate assumed passed through with modeled cent rounding and minimum",
    "taf": "Zero-rate regulatory scenario for October through December 2026",
    "settlement": "Simulated sale proceeds available immediately; broker buying power unverified",
    "fx": "Market-data conversion for reporting only; USD-funded, no simulated currency exchange",
}


def us_date(at: str) -> str:
    return US.trading_date(datetime.fromisoformat(at))


def us_regular_window(
    calendar: dict, day: str, market: PaperMarket = US
) -> tuple[float, float] | None:
    try:
        start, end = market.session(calendar, day)
        return start.timestamp(), end.timestamp()
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def rank_candidates(
    rows: list[dict], previous: dict[str, float], at: str, capital: float, currency: str = "USD"
) -> tuple[list[str], dict[str, float]]:
    fresh = {}
    for row in rows:
        try:
            price = float(row["lastPrice"])
            age = seconds(at) - seconds(row["timestamp"])
            if (
                row["currency"] == currency
                and math.isfinite(price)
                and price > 0
                and 0 <= age <= 90
            ):
                fresh[row["symbol"]] = price
        except (KeyError, ValueError, TypeError):
            continue
    scored = [
        (abs(price / previous[s] - 1), s)
        for s, price in fresh.items()
        if s in previous and price <= capital and price != previous[s]
    ]
    return [s for _, s in sorted(scored, key=lambda r: (-r[0], r[1]))], fresh


def subscription_set(candidates: list[str], protected: set[str]) -> list[str]:
    return (sorted(protected) + [s for s in candidates if s not in protected])[:50]


def latency_summary(values: list[float]) -> dict[str, float | int]:
    ordered = sorted(values)
    if not ordered:
        return {"count": 0}
    return {
        "count": len(ordered),
        "p50": ordered[int((len(ordered) - 1) * 0.5)],
        "p95": ordered[int((len(ordered) - 1) * 0.95)],
        "max": ordered[-1],
    }


class AuctionCutoffError(ValueError):
    pass


class CampaignCutoff(Exception):
    """The absolute adaptive deadline prevented another REST request."""


class DeadlineMarketClient(CachedTokenClient):
    def __init__(self, settings: Settings, end_epoch: float) -> None:
        super().__init__(settings)
        self.end_epoch = end_epoch

    def _reserve(self, group: str) -> None:
        if time.time() >= self.end_epoch:
            raise CampaignCutoff
        super()._reserve(group)
        if time.time() >= self.end_epoch:
            raise CampaignCutoff


class Runtime:
    def __init__(
        self,
        capital: float,
        record: Any,
        *,
        candidate_policy: str | None = None,
        profile: str = "legacy",
        adaptive: bool = False,
        end_epoch: float | None = None,
        market: PaperMarket = US,
        concurrent_accounts: bool = False,
        audit: RuntimeAudit | None = None,
    ) -> None:
        if profile not in ("legacy", "broker-constrained"):
            raise ValueError("Unknown validation profile")
        self.constrained = profile == "broker-constrained"
        if market is KR and not self.constrained:
            raise ValueError("KR requires the broker-constrained profile")
        self.market = market
        self.concurrent_accounts = concurrent_accounts
        self.audit = audit
        self.account_prefix = ""
        self.account_executor: AccountExecutor | None = None
        self.last_account_results: dict[str, AccountResult] = {}
        self._delivery_backup: tuple[dict[str, int], dict[str, int], dict[str, Any]] | None = None
        self._account_records: list[tuple[str, dict[str, Any]]] = []
        self._failed_cut = False
        self._feed_incidents: dict[str | None, set[str]] = {}
        self.adaptive = adaptive
        if adaptive and (not self.constrained or candidate_policy is not None or end_epoch is None):
            raise ValueError("Adaptive experiment requires a constrained profile and fixed end")
        self.end_epoch = end_epoch
        self.journal: AdaptiveJournal | None = None
        self.review_settings: Settings | None = None
        self.shared_watch: set[str] | None = None
        self.shared_review_call: Callable[[str, int], None] | None = None
        self.shared_review_publish: Callable[[Any], None] | None = None
        self.review_payload: dict[str, Any] | None = None
        self.review_task: asyncio.Task | None = None
        self.review_calls: Counter = Counter()
        self.reviewed_families: set[str] = set()
        self.allocation_blocked = False
        self.reviewed_fills = dict.fromkeys(("incumbent", "candidate"), 0)
        self.policy_history: list[dict[str, Any]] = []
        self.regular_window: tuple[float, float] | None = None
        if self.constrained and candidate_policy is not None:
            raise ValueError("The broker-constrained profile runs a single trend baseline")
        constrained_fees = {"commission_exemption_usd": 0.0} if market is US else None
        self.account = (
            AsyncLayeredPaper(capital, policy="trend", fees=constrained_fees, market=market)
            if self.constrained
            else AsyncLayeredPaper(capital)
        )
        self.accounts = {"incumbent": self.account}
        if adaptive:
            self.accounts["candidate"] = AsyncLayeredPaper(
                capital, policy="trend", fees=constrained_fees, market=market
            )
        elif candidate_policy is not None:
            self.accounts["candidate"] = AsyncLayeredPaper(capital, policy=candidate_policy)
        self.configurations = {
            name: {
                "capital": capital,
                "policy": account.policy,
                "selection": account.selection,
                "allocation": account.allocation,
                "delay_seconds": account.delay,
                "fee_schedule": copy.deepcopy(account.context.schedule),
            }
            for name, account in self.accounts.items()
        }
        self.delivered = dict.fromkeys(self.accounts, 0)
        self.book_delivered = dict.fromkeys(self.accounts, 0)
        self.delivery_hashes = {name: hashlib.sha256() for name in self.accounts}
        self.sequence = 0
        self.processing_clock = ProcessingClock()
        self.record = record
        self.ids: dict[str, int] = {}
        self.features: dict[str, Feature | None] = {}
        self.candidates: list[str] = []
        self.desired: list[str] = []
        self.books: dict[str, dict] = {}
        self.unactionable_books: set[str] = set()
        self.exit_only_books: set[str] = set()
        self.fx: tuple[float, str, str | None, str | None] = (0, now(), None, None)
        self.queue: asyncio.Queue = asyncio.Queue()
        self.counts: Counter = Counter()
        self.queue_delays: list[float] = []
        self.processing_times: list[float] = []
        self.max_queue = 0
        self.symbol_delays: dict[str, list[float]] = {}

    def identifier(self, symbol: str) -> int:
        if symbol not in self.ids:
            self.ids[symbol] = len(self.ids)
        return self.ids[symbol]

    def protected(self) -> set[str]:
        ids = {
            symbol
            for account in self.accounts.values()
            for symbol in set(account.pending) | set(account.book.positions)
        }
        return {s for s, i in self.ids.items() if i in ids}

    def stale_held_symbols(self, at: str) -> set[str]:
        excluded = {
            row["symbol"]
            for account in self.accounts.values()
            for row in account.quote_health(at, source_only=True)["comparison_exclusions"]
        }
        return {symbol for symbol, identifier in self.ids.items() if identifier in excluded}

    def inherit_accounts(self, source: Runtime, account_names: dict[str, str]) -> None:
        """Initialize an empty runtime from a committed observation cut."""
        for field in (
            "ids",
            "features",
            "candidates",
            "desired",
            "books",
            "unactionable_books",
            "exit_only_books",
            "fx",
            "counts",
            "processing_clock",
            "regular_window",
        ):
            setattr(self, field, copy.deepcopy(getattr(source, field)))
        with (
            self.audit.operation(
                "forking", "account_copy_failed", {"account_id": self.account_prefix or "runtime"},
                timeout=30,
            )
            if self.audit is not None else nullcontext()
        ):
            self.accounts = {
                name: source.accounts[prior].fork() for name, prior in account_names.items()
            }
        self.account = self.accounts["incumbent"]
        self.configurations = {
            name: copy.deepcopy(source.configurations[prior])
            for name, prior in account_names.items()
        }
        self.delivered = {name: source.delivered[prior] for name, prior in account_names.items()}
        self.book_delivered = {
            name: source.book_delivered[prior] for name, prior in account_names.items()
        }
        self.delivery_hashes = {
            name: source.delivery_hashes[prior].copy() for name, prior in account_names.items()
        }

    def publish(self, kind: str, payload: Any, *, received: str | None = None) -> None:
        if kind == "book":
            if received is None:
                raise ValueError("Book publication requires its observation receipt")
            seconds(received)
        self.sequence += 1
        self.queue.put_nowait(
            (self.sequence, kind, copy.deepcopy(payload), received or now(), time.monotonic())
        )
        self.max_queue = max(self.max_queue, self.queue.qsize())

    def _feature_at(self, symbol: str, at: str) -> Feature | None:
        feature, book = self.features.get(symbol), self.books.get(symbol)
        tick = seconds(at)
        if (
            feature is None
            or book is None
            or book.get("currency") != self.market.currency
            or symbol in self.unactionable_books
            or seconds(feature.available_at) > tick
            or not 0 <= tick - seconds(feature.bar_end) <= 90
            or not 0 <= tick - seconds(book["timestamp"]) <= 60
        ):
            return None
        if self.constrained:
            return feature
        return replace(feature, **midpoint_changes(feature, book))

    def _record_delivery(self, name: str, observation: bytes) -> None:
        self.delivered[name] += 1
        self.delivery_hashes[name].update(observation)

    async def _apply_accounts(self, sequence: int, actions: dict[str, AccountAction]) -> None:
        if self.concurrent_accounts:
            self._delivery_backup = (
                self.delivered.copy(),
                self.book_delivered.copy(),
                {name: state.copy() for name, state in self.delivery_hashes.items()},
            )
            if self.account_executor is None:
                self.account_executor = AccountExecutor(
                    self.accounts, account_prefix=self.account_prefix, audit=self.audit,
                )
            self.last_account_results = await self.account_executor.apply(sequence, actions)
            return
        for name, action in actions.items():
            account = self.accounts[name]
            payload = action.payload
            if action.kind == "book":
                assert isinstance(payload, dict)
                await account.submit(payload)
            elif action.kind == "advance":
                assert isinstance(payload, str)
                await account.advance(payload)
            else:
                assert isinstance(payload, str)
                await account.cancel_pending(payload)

    def account_time(self, at: str) -> str:
        if self.end_epoch is not None and seconds(at) > self.end_epoch:
            return datetime.fromtimestamp(self.end_epoch, UTC).isoformat()
        return at

    async def prepare_shared_stop(self, sequence: int, at: str, *, cancel_pending: bool) -> None:
        self.last_account_results = {}
        if cancel_pending:
            at = self.account_time(at)
            await self._apply_accounts(
                sequence, {name: AccountAction("cancel", at) for name in self.accounts},
            )

    def assert_accounts_committable(self) -> None:
        if self._failed_cut:
            raise JournalError("Account state requires a fresh journal replay")
        if self.account_executor is not None:
            self.account_executor.assert_committable()
        elif self.audit is not None and not self.audit.healthy:
            raise JournalError("Account audit storage is unhealthy")

    def acknowledge_accounts(self) -> None:
        self._delivery_backup = None
        if self.account_executor is not None:
            self.account_executor.commit()
        records, self._account_records = self._account_records, []
        for kind, fields in records:
            self.record(kind, **fields)

    def _acknowledge_cut(self, sequence: int, *, durable: bool) -> None:
        try:
            with self.audit.publication_guard() if self.audit is not None else nullcontext():
                self.acknowledge_accounts()
        except BaseException as error:
            if durable:
                self._failed_cut = True
                error.add_note(f"Journal cut {sequence} is durable and requires replay.")
            else:
                self.abort_accounts()
            raise

    def abort_accounts(self) -> None:
        if self.account_executor is not None:
            self.account_executor.abort()
        if self._delivery_backup is not None:
            self.delivered, self.book_delivered, self.delivery_hashes = self._delivery_backup
            self._delivery_backup = None
        self.last_account_results.clear()
        self._account_records.clear()
        self._failed_cut = True

    def _feed_incident(
        self, code: str, sequence: int, symbol: str | None = None, *,
        error: BaseException | None = None,
    ) -> None:
        if self.audit is None:
            return
        self.audit.record(
            "ordered_dispatch", code,
            {"account_id": self.account_prefix or "runtime", "symbol": symbol, "sequence": sequence},
            severity="warning", error=error,
        )
        self._feed_incidents.setdefault(symbol, set()).add(code)

    def _resolve_feed_incidents(self, sequence: int, symbol: str | None = None) -> None:
        if self.audit is None:
            return
        context = {
            "account_id": self.account_prefix or "runtime", "symbol": symbol, "sequence": sequence,
        }
        for code in self._feed_incidents.pop(symbol, ()):
            self.audit.record("ordered_dispatch", code, context, state="resolved")

    def _record_account(self, kind: str, **fields: Any) -> None:
        if self.concurrent_accounts:
            self._account_records.append((kind, fields))
        else:
            self.record(kind, **fields)

    def account_evidence(self) -> dict[str, Any]:
        return {
            name: {
                "account_id": result.account_id,
                "sequence": result.sequence,
                "command_sequence": result.command_sequence,
                "accepted_mark": result.accepted_mark,
                "outcomes": result.outcomes,
                "trades": result.trades,
                "protected_symbols": sorted(result.protected_symbols),
            }
            for name, result in self.last_account_results.items()
        }

    def account_process_results(self, sequence: int) -> tuple[AccountResult, ...]:
        return tuple(
            result for result in self.last_account_results.values() if result.sequence == sequence
        )

    async def close(self) -> None:
        if self.account_executor is not None:
            self.account_executor.close()
        if self.review_task is not None:
            self.review_task.cancel()
            results = await asyncio.gather(self.review_task, return_exceptions=True)
            if self.audit is not None:
                self.audit.report_task_failures("strategic_review", "task_cleanup_failed", results)
            self.review_task = None
        for account in self.accounts.values():
            await account.close()

    def _entry_configuration(self) -> dict[str, str]:
        account = self.accounts["candidate"]
        return {key: getattr(account, key) for key in ENTRY_OPTIONS}

    def _consider_review(self, sequence: int, at: str, prepared: dict[str, Feature | None]) -> None:
        if (
            self.review_settings is None
            or self.end_epoch is None
            or seconds(at) >= self.end_epoch
            or self.review_task is not None
            or self.review_payload is not None
        ):
            return
        candidate = self.accounts["candidate"]
        excluded = set(candidate.pending) | set(candidate.book.positions)
        observed = {
            symbol: feature
            for symbol, feature in prepared.items()
            if feature is not None and symbol in self.entry_watch and symbol not in self.exit_only_books
        }
        eligible = {
            symbol: feature
            for symbol, feature in observed.items()
            if feature.symbol not in excluded
            and (
                candidate.selection != "active"
                or abs(feature.r5) >= 0.001
                or abs(feature.r15) >= 0.003
            )
        }
        one_share_costs = {}
        for symbol in eligible:
            asks = [
                float(row["price"])
                for row in self.books[symbol]["asks"]
                if float(row["volume"]) >= 1
            ]
            if asks:
                limit = self.market.limit_price(min(asks), "BUY")
                if limit > 0:
                    one_share_costs[symbol] = candidate.book.entry_cost(1, limit)

        opportunities: list[dict[str, Any]] = []
        allocation_became_blocked = False
        cash = candidate.available_cash
        signal_policy = (
            "rebound"
            if candidate.policy in (REBOUND_NET_TARGET, REBOUND_SPREAD_GUARDED)
            else candidate.policy
        )
        for family in ("trend", "rebound"):
            signals = {
                symbol: feature
                for symbol, feature in eligible.items()
                if assign(feature, family) is not None
            }
            if not signals:
                continue
            budget = cash / len(signals) if candidate.allocation == "equal" else cash
            affordable = [
                symbol for symbol in signals if one_share_costs.get(symbol, math.inf) <= budget
            ]
            if family == signal_policy and candidate.allocation == "equal":
                if affordable:
                    self.allocation_blocked = False
                elif any(one_share_costs.get(symbol, math.inf) <= cash for symbol in signals):
                    allocation_became_blocked = not self.allocation_blocked
                    self.allocation_blocked = True
            if affordable and family not in self.reviewed_families:
                self.reviewed_families.add(family)
                opportunities.extend(
                    {
                        "symbol": symbol,
                        "family": family,
                        "observed_at": at,
                        "feature": asdict(signals[symbol]),
                    }
                    for symbol in affordable
                )
        if not opportunities and not allocation_became_blocked:
            return
        trades = {
            name: copy.deepcopy(account.book.trades[self.reviewed_fills[name] :])
            for name, account in self.accounts.items()
        }
        for name, fills in trades.items():
            self.reviewed_fills[name] += len(fills)
        currency = self.market.currency.lower()
        payload = {
            "market": self.market.code,
            "currency": self.market.currency,
            "evidence_sequence": sequence,
            "evidence_at": at,
            "base_version": candidate.entry_policy_version,
            "current": self._entry_configuration(),
            "new_rule_opportunities": opportunities,
            "allocation_became_blocked": allocation_became_blocked,
            "completed_bar_features": {
                symbol: {
                    **asdict(feature),
                    "unowned_and_unreserved": feature.symbol not in excluded,
                }
                for symbol, feature in observed.items()
            },
            "orderbooks": {symbol: self.books[symbol] for symbol in observed},
            "accounts": {
                name: {
                    f"cash_{currency}": account.book.cash,
                    f"reserved_cash_{currency}": account.reserved_cash,
                    f"realized_{currency}": account.book.realized,
                    "new_fills": trades[name],
                    "positions": {
                        symbol: {
                            "quantity": position.quantity,
                            f"entry_price_{currency}": position.entry,
                            f"last_mark_{currency}": account.prices[symbol],
                            "mark_at": account.times[symbol],
                            f"entry_fee_{currency}": account.book.entry_fees[symbol],
                            "strategy": account.owners[symbol][0],
                            "policy_version": account.owner_policy_versions[symbol],
                        }
                        for symbol, position in account.book.positions.items()
                    },
                    "pending": [
                        {
                            "symbol_id": intent.symbol,
                            "side": intent.side,
                            "quantity": intent.quantity,
                            f"limit_{currency}": intent.limit,
                            "decision_at": intent.decision_at,
                            "policy_version": intent.policy_version,
                        }
                        for intent in account.pending.values()
                    ],
                }
                for name, account in self.accounts.items()
            },
            "symbol_ids": self.ids.copy(),
            "cost_scenario": candidate.context.schedule.copy(),
        }
        self.review_payload = payload

    @property
    def entry_watch(self) -> list[str] | set[str]:
        return self.desired if self.shared_watch is None else self.shared_watch

    def launch_review(self) -> None:
        payload, self.review_payload = self.review_payload, None
        if payload is not None:
            assert self.review_settings is not None
            self.review_task = asyncio.create_task(self._review(self.review_settings, payload))

    def _publish_review(self, payload: Any) -> None:
        if self.shared_review_publish is None:
            self.publish("policy_review", payload)
        else:
            self.shared_review_publish(payload)

    async def _review(self, settings: Settings, payload: dict[str, Any]) -> None:
        model = SOL
        try:
            while True:
                if (
                    self.shared_review_call is not None
                    and self.end_epoch is not None
                    and time.time() >= self.end_epoch
                ):
                    break
                if self.journal is not None:
                    self.journal.append({"kind": "review_call", "model": model})
                if self.shared_review_call is not None:
                    self.shared_review_call(model, payload["evidence_sequence"])
                self.review_calls[model] += 1
                review_id = sum(self.review_calls.values())
                self.record(
                    "ai_review", review_id=review_id, model=model, effort="medium", **payload
                )
                response = await propose(settings, payload, model)
                if self.audit is not None:
                    self.audit.record(
                        "strategic_review", "model_review_failed",
                        {"account_id": self.account_prefix or "runtime", "request_id": model},
                        state="resolved",
                    )
                after_cutoff = self.end_epoch is None or time.time() >= self.end_epoch
                self.record(
                    "ai_decision",
                    review_id=review_id,
                    model=model,
                    response=response,
                    after_cutoff=after_cutoff,
                )
                if after_cutoff:
                    break
                if response["action"] != "defer":
                    self._publish_review((review_id, payload["base_version"], response))
                    return
                payload = {**payload, "sol_question": response["reason"]}
                model = ASTRA
        except (SafetyError, OSError) as error:
            if self.audit is not None:
                self.audit.report_exception(
                    "strategic_review", "model_review_failed", error,
                    {"account_id": self.account_prefix or "runtime", "request_id": model},
                )
            self.record(
                "ai_review_failed",
                model=model,
                error=type(error).__name__,
                **({"reason": str(error)} if isinstance(error, SafetyError) else {}),
            )
        except asyncio.CancelledError:
            self.record("ai_review_cancelled", model=model)
            raise
        self._publish_review(None)

    def _apply_review(
        self, sequence: int, received: str, result: Any, at: str | None = None
    ) -> None:
        self.review_task = None
        if result is None:
            return
        review_id, base_version, response = result
        candidate = self.accounts["candidate"]
        at = now() if at is None else at
        if (
            self.end_epoch is None
            or seconds(at) >= self.end_epoch
            or self.regular_window is None
            or not self.regular_window[0] <= seconds(at) < self.regular_window[1]
            or candidate.entry_policy_version != base_version
        ):
            self.record("ai_application_skipped", review_id=review_id, reason="cutoff_or_stale")
            return
        if response["action"] != "change":
            return
        with (
            self.audit.operation(
                "strategy_registry",
                "policy_version_failed",
                {"account_id": self.account_prefix or "runtime", "sequence": sequence},
                timeout=5,
            )
            if self.audit is not None else nullcontext()
        ):
            config = {key: response[key] for key in ENTRY_OPTIONS}
            for key, value in config.items():
                setattr(candidate, key, value)
            candidate.entry_policy_version += 1
        self.reviewed_families.clear()
        self.allocation_blocked = False
        applied = {
            "sequence": sequence,
            "published_at": received,
            "applied_at": at,
            "review_id": review_id,
            "version": candidate.entry_policy_version,
            "configuration": config,
            "reason": response["reason"],
        }
        self.policy_history.append(applied)
        self.record("ai_policy_applied", **applied)

    async def consume(self) -> None:
        while True:
            sequence, kind, payload, received, queued = await self.queue.get()
            started = time.monotonic()
            self.queue_delays.append(started - queued)
            try:
                if self.audit is not None:
                    self.audit.heartbeat(
                        "ordered_dispatch", status="active", timeout=DISPATCH_TIMEOUT,
                        progress=sequence - 1, oldest_pending_at=time.time() - (started - queued),
                        backlog_timeout=DISPATCH_BACKLOG_TIMEOUT, pid=os.getpid(),
                        durable=False,
                    )
                entry = {
                    "sequence": sequence,
                    "kind": kind,
                    "payload": payload,
                    "received": received,
                }
                await self._consume_event(entry, started - queued)
                self.assert_accounts_committable()
                if self.journal is not None:
                    self._commit(entry)
            except BaseException as error:
                self.abort_accounts()
                if self.audit is not None and not isinstance(error, asyncio.CancelledError):
                    self.audit.report_exception(
                        "ordered_dispatch", "runtime_event_failed", error,
                        {"sequence": sequence, "account_id": self.account_prefix or "runtime"},
                    )
                if isinstance(error, (ValueError, TypeError, KeyError, RuntimeError, OverflowError)):
                    self.record(
                        "runtime_event_failed",
                        sequence=sequence,
                        event_kind=kind,
                        published_at=received,
                        symbol=payload[0] if kind == "book" else None,
                        **error_details(error, ""),
                    )
                raise
            else:
                self._acknowledge_cut(sequence, durable=self.journal is not None)
                if self.audit is not None:
                    self.audit.heartbeat(
                        "ordered_dispatch", progress=sequence, pid=os.getpid(), durable=False,
                    )
                    if self.journal is not None:
                        self.audit.heartbeat(
                            "journal", progress=sequence, pid=os.getpid(), durable=False,
                        )
                self.launch_review()
            finally:
                self.processing_times.append(time.monotonic() - started)
                self.queue.task_done()

    async def seed_shared_inputs(self, events: list[dict[str, Any]]) -> None:
        for event in events:
            await self._consume_event(copy.deepcopy(event), 0)

    async def apply_shared_cut(
        self,
        entry: dict[str, Any],
        delay: float,
        *,
        watch: set[str],
        recorded: dict[str, Any] | None,
        feature_cut: dict[tuple[Any, ...], Feature | None],
        include_book_acceptance: bool,
    ) -> dict[str, Any]:
        self.shared_watch = watch
        self.sequence = entry["sequence"]
        book_count = self.book_delivered["incumbent"]
        outcome_count = sum(len(account.outcomes) for account in self.accounts.values())
        await self._consume_event(
            entry,
            delay,
            replaying=recorded is not None,
            feature_cut=feature_cut if self.concurrent_accounts else None,
        )
        if recorded is not None:
            self._restore_review_progress(recorded)
        book_delivered = self.book_delivered["incumbent"] > book_count
        output: dict[str, Any] = {
            "progress": (
                book_delivered
                or sum(len(account.outcomes) for account in self.accounts.values()) > outcome_count
                or bool(entry.get("applied"))
            ),
            "reviewed_fills": self.reviewed_fills,
            "reviewed_families": sorted(self.reviewed_families),
            "allocation_blocked": self.allocation_blocked,
        }
        if include_book_acceptance and entry["kind"] == "book":
            result = self.last_account_results.get("incumbent")
            output["accepted_book"] = (
                result is not None and result.accepted_book
                if self.concurrent_accounts
                else book_delivered
            )
        if self.concurrent_accounts:
            output["account_results"] = self.account_evidence()
        return output

    async def _consume_event(
        self,
        entry: dict[str, Any],
        queue_delay: float,
        *,
        saved: dict[str, Any] | None = None,
        replaying: bool = False,
        feature_cut: dict[tuple[Any, ...], Feature | None] | None = None,
    ) -> None:
        self.assert_accounts_committable()
        self.last_account_results = {}
        sequence, kind, payload, received = (
            entry["sequence"],
            entry["kind"],
            entry["payload"],
            entry["received"],
        )
        if kind == "selection":
            self.candidates = payload
        elif kind == "calendar":
            day, calendar = payload
            self.regular_window = us_regular_window(calendar, day, self.market)
            if self.regular_window is None and self.audit is not None:
                self.audit.record(
                    "provider_adapter", "calendar_window_unavailable",
                    {"market": self.market.code, "event_id": day}, severity="warning",
                )
        elif kind == "feature":
            symbol, rows = payload
            if self.constrained:
                window = self.regular_window
                rows = [
                    row
                    for row in rows
                    if window is not None and window[0] < seconds(row["timestamp"]) <= window[1]
                ]
            identifier = self.identifier(symbol)
            feature_key = (self.market.code, self.constrained, self.regular_window, symbol)
            if feature_cut is None or feature_key not in feature_cut:
                with (
                    self.audit.operation(
                        "features", "computation_failed", {"symbol": symbol, "sequence": sequence},
                        timeout=5,
                        local_recovery=True,
                    )
                    if self.audit is not None else nullcontext()
                ):
                    feature = feature_from_bars(
                        identifier,
                        [{**r, "available_at": received} for r in rows],
                        received,
                        timestamp_is_end=self.constrained,
                    )
                if feature_cut is not None:
                    feature_cut[feature_key] = feature
            else:
                feature = feature_cut[feature_key]
                if feature is not None and feature.symbol != identifier:
                    feature = replace(feature, symbol=identifier)
            self.features[symbol] = feature
            self.counts["features_valid" if self.features[symbol] else "features_missing"] += 1
        elif kind == "fx":
            rate, conversion_error = fx_rate(payload)
            if not rate:
                self.counts["invalid_fx"] += 1
                self._feed_incident("invalid_fx", sequence, error=conversion_error)
                rate = 0
            else:
                self._resolve_feed_incidents(sequence)
            self.fx = (
                rate,
                received,
                payload.get("validFrom"),
                payload.get("validUntil"),
            )
        elif kind == "policy_review":
            if self.adaptive:
                at = self.processing_clock.stamp(entry, entry.get("at") or now(), self.record)
                if "wall_at" in entry:
                    return
                prior_version_count = len(self.policy_history)
                self._apply_review(sequence, received, payload, at)
                entry["applied"] = self.policy_history[prior_version_count:]
            else:
                self._apply_review(sequence, received, payload)
        elif kind == "unchanged_book_mark":
            symbol, book, window = payload
            at = entry["at"] = entry.get("at") or now()
            if window[0] <= seconds(received) <= seconds(at) < window[1] and "wall_at" not in entry:
                held_id = self.ids.get(symbol)
                if held_id is not None:
                    for name, account in self.accounts.items():
                        if account.record_rest_mark(held_id, book, received, at):
                            self.counts["unchanged_book_mark"] += 1
                            self.record(
                                "unchanged_book_mark", account=name, symbol=symbol,
                                provider_time=book["timestamp"], receipt_time=received, marked_at=at,
                                provider_age_seconds=seconds(at) - seconds(book["timestamp"]),
                                receipt_age_seconds=seconds(at) - seconds(received),
                            )
            return
        elif kind == "book":
            symbol, book = payload
            if saved is None and not replaying:
                self.symbol_delays.setdefault(symbol, []).append(queue_delay)
            self.counts["book_events"] += 1
            if not isinstance(book, dict) or not isinstance(book.get("timestamp"), str):
                self.counts["book_unavailable"] += 1
                self._feed_incident("book_unavailable", sequence, symbol)
                self.record(
                    "book_rejected",
                    reason="unavailable_timestamp",
                    sequence=sequence,
                    symbol=symbol,
                )
                return
            try:
                source_age = seconds(received) - seconds(book["timestamp"])
            except (ValueError, OverflowError) as error:
                self.counts["invalid_source_age"] += 1
                self._feed_incident("invalid_source_age", sequence, symbol, error=error)
                return
            if not 0 <= source_age <= 60:
                self.counts["invalid_source_age"] += 1
                self._feed_incident("invalid_source_age", sequence, symbol)
                return
            at = self.processing_clock.stamp(entry, entry.get("at") or now(), self.record)
            if "wall_at" in entry:
                self.counts["books_skipped_clock_regression"] += 1
                self._feed_incident("books_skipped_clock_regression", sequence, symbol)
                return
            if self.end_epoch is not None and seconds(at) >= self.end_epoch:
                self.counts["after_experiment_cutoff"] += 1
                return
            currency_mismatch = book.get("currency") != self.market.currency
            if currency_mismatch:
                self._feed_incident("book_currency_mismatch", sequence, symbol)
            if self.constrained:
                window = self.regular_window
                if window is None or not all(
                    window[0] <= seconds(stamp) < window[1]
                    for stamp in (book["timestamp"], received, at)
                ):
                    self.counts["outside_regular_session"] += 1
                    return
            old = self.books.get(symbol)
            if old and seconds(old["timestamp"]) > seconds(book["timestamp"]):
                self.counts["old_snapshot_ignored"] += 1
                return
            paired = len(self.accounts) > 1
            classified = classify_book(self.market, book)
            kind = classified[0]
            self.exit_only_books.discard(symbol)
            if self.market == KR and kind == "quote_bids_only":
                self.exit_only_books.add(symbol)
            self.unactionable_books.discard(symbol)
            if kind != "two_sided" and not (self.market == KR and kind == "quote_bids_only"):
                self.unactionable_books.add(symbol)
                reason = {
                    "quote_currency": "book_currency_mismatch",
                    "quote_invalid": "invalid_book_depth",
                    "quote_empty_depth": "missing_book_depth",
                    "quote_crossed": ("integrated_cross_uncertain" if self.market == KR
                                      else "crossed_orderbook_rejected"),
                }.get(kind, kind)
                self.counts[reason] += 1
                self._feed_incident(reason, sequence, symbol)
                self.record("book_unactionable", reason=reason, sequence=sequence,
                            symbol=symbol, source_at=book["timestamp"])
            if not currency_mismatch and symbol not in self.unactionable_books:
                self._resolve_feed_incidents(sequence, symbol)
            self.books[symbol] = book
            f = self.features.get(symbol)
            if f is not None and not self.constrained and kind == "two_sided":
                f = replace(f, **midpoint_changes(f, book))
            use_prepared = paired or self.constrained
            prepared = {s: self._feature_at(s, at) for s in self.candidates} if use_prepared else {}
            if use_prepared:
                f = prepared[symbol] if symbol in prepared else self._feature_at(symbol, at)
            fresh = f is not None and 0 <= seconds(at) - seconds(f.bar_end) <= 90
            self.counts["fresh_features" if fresh else "unusable_features"] += 1
            if fresh and f is not None and assign(f, self.account.policy):
                self.counts["signal_observations"] += 1
            shared = {
                "id": f"live:{self.counts['book_events']}",
                "symbol": self.identifier(symbol),
                "received_at": at,
                "source_received_at": received,
                "book": book,
                "feature": f,
                "eligible": symbol in self.candidates
                and (not self.adaptive or symbol in self.entry_watch),
                "fx": self.fx[0],
                "fx_at": self.fx[1],
                "fx_valid_from": self.fx[2],
                "fx_valid_until": self.fx[3],
                "fx_provider_validity_required": self.constrained,
            }
            if self.constrained:
                shared["provider_symbol"] = symbol
            observation = (
                json.dumps(
                    {
                        "sequence": sequence,
                        "published_at": received,
                        **shared,
                        "feature": asdict(f) if f is not None else None,
                    },
                    sort_keys=True,
                    allow_nan=False,
                ).encode()
                + b"\n"
            )
            if self.adaptive and saved is None and not replaying and kind == "two_sided":
                self._consider_review(sequence, at, prepared)
            actions: dict[str, AccountAction] = {}
            offsets = {
                name: (len(account.intents), len(account.outcomes), len(account.decisions))
                for name, account in self.accounts.items()
            }
            for name, account in self.accounts.items():
                excluded = set(account.pending) | set(account.book.positions)
                candidate_count = max(
                    1,
                    sum(
                        self.ids.get(x) not in excluded
                        and x not in self.exit_only_books and x not in self.unactionable_books
                        and (
                            candidate_feature := (
                                prepared.get(x) if use_prepared else self.features.get(x)
                            )
                        )
                        is not None
                        and 0 <= seconds(at) - seconds(candidate_feature.bar_end) <= 90
                        and assign(candidate_feature, account.policy) is not None
                        and (
                            not self.adaptive
                            or (
                                x in self.entry_watch
                                and (
                                    account.selection != "active"
                                    or abs(candidate_feature.r5) >= 0.001
                                    or abs(candidate_feature.r15) >= 0.003
                                )
                            )
                        )
                        for x in self.candidates
                    ),
                )
                submission = {**shared, "candidate_count": candidate_count}
                if self.journal is not None or saved is not None:
                    encoded = {**submission, "feature": asdict(f) if f is not None else None}
                    entry.setdefault("submissions", {})[name] = encoded
                    if saved is not None:
                        recorded = saved["submissions"][name]
                        if encode(encoded) != encode(recorded):
                            raise JournalError("Journal submission does not match observations")
                        feature = recorded["feature"]
                        submission = {
                            **recorded,
                            "feature": Feature(**feature) if feature else None,
                        }
                actions[name] = AccountAction("book", submission, received)
            if self.concurrent_accounts:
                await self._apply_accounts(sequence, actions)
            for name, account in self.accounts.items():
                if not self.concurrent_accounts:
                    await self._apply_accounts(sequence, {name: actions[name]})
                intents_before, outcomes_before, decisions_before = offsets[name]
                self._record_delivery(name, observation)
                self.book_delivered[name] += 1
                identity = {"account": name} if paired else {}
                if len(account.decisions) > decisions_before:
                    decision = account.decisions[-1]
                    if decision.get("blocked_reason") == NET_TARGET_BLOCKED:
                        self._record_account("entry_blocked", result=decision, sequence=sequence, **identity)
                for i in account.intents[intents_before:]:
                    self._record_account(
                        "intent",
                        symbol=symbol,
                        quantity=i.quantity,
                        side=i.side,
                        decision_at=i.decision_at,
                        reserved=i.reserved,
                        **({"order_request": i.order_request} if i.order_request else {}),
                        **(
                            {
                                "intent_id": i.id,
                                "policy_version": i.policy_version,
                                "strategy": i.strategy,
                                "sequence": sequence,
                            }
                            if self.adaptive
                            else {}
                        ),
                        **identity,
                    )
                for result in account.outcomes[outcomes_before:]:
                    self._record_account("outcome", result=result, **identity)
            if self.adaptive:
                entry["observation"] = observation.decode()
            if paired:
                self.record(
                    "comparison_observation",
                    sequence=sequence,
                    symbol=symbol,
                    received_at=received,
                    decision_at=at,
                    input_sha256=hashlib.sha256(observation).hexdigest(),
                )
        elif kind == "clock":
            at = self.processing_clock.stamp(entry, entry.get("at") or now(), self.record)
            observation = json.dumps([sequence, "clock", received, at]).encode() + b"\n"
            expired = await self._advance(sequence, at, observation)
            if self.journal is not None or saved is not None:
                entry["observation"] = observation.decode()
                entry["expired"] = expired
        else:
            raise ValueError("Unknown runtime event")
        self.desired = subscription_set(self.candidates, self.protected())

    async def _advance(
        self, sequence: int, at: str, observation: bytes, *, marker: bool = False,
    ) -> dict[str, list[dict[str, Any]]]:
        at = self.account_time(at)
        offsets = {name: len(account.outcomes) for name, account in self.accounts.items()}
        actions = {name: AccountAction("advance", at, marker=marker) for name in self.accounts}
        if self.concurrent_accounts:
            await self._apply_accounts(sequence, actions)
        expired = {}
        for name, account in self.accounts.items():
            if not self.concurrent_accounts:
                await self._apply_accounts(sequence, {name: actions[name]})
            if len(account.outcomes) > offsets[name]:
                expired[name] = account.outcomes[offsets[name]:]
            self._record_delivery(name, observation)
        return expired

    def checkpoint(self) -> str:
        return digest(
            encode(
                {
                    name: {
                        "cash": account.book.cash,
                        "realized": account.book.realized,
                        "fees": account.book.fee_totals,
                        "entry_fees": account.book.entry_fees,
                        "position_marks": {
                            s: (account.prices[s], account.times[s]) for s in account.book.positions
                        },
                        "positions": {s: asdict(p) for s, p in account.book.positions.items()},
                        "owners": account.owners,
                        "owner_versions": account.owner_policy_versions,
                        "pending": {s: asdict(i) for s, i in account.pending.items()},
                        "intent_count": len(account.intents),
                        "outcome_count": len(account.outcomes),
                        "trade_count": len(account.book.trades),
                        "last_intent": asdict(account.intents[-1]) if account.intents else None,
                        "last_outcome": account.outcomes[-1] if account.outcomes else None,
                        "last_trade": account.book.trades[-1] if account.book.trades else None,
                        **(
                            {"last_net_target_block": account.decisions[-1]}
                            if account.decisions
                            and account.decisions[-1].get("blocked_reason") == NET_TARGET_BLOCKED
                            else {}
                        ),
                        "last_at": account.last_at,
                        "policy_version": account.entry_policy_version,
                        "input_hash": self.delivery_hashes[name].hexdigest(),
                    }
                    for name, account in self.accounts.items()
                }
            )
        )

    def _commit(self, entry: dict[str, Any]) -> None:
        assert self.journal is not None
        if self.audit is not None:
            self.audit.heartbeat(
                "journal", status="active", timeout=10, progress=entry["sequence"], pid=os.getpid(),
                durable=False,
            )
            self.assert_accounts_committable()
        record = {
            **entry,
            **({"account_results": self.account_evidence()} if self.concurrent_accounts else {}),
            "checkpoint": self.checkpoint(),
            "reviewed_fills": self.reviewed_fills,
            "reviewed_families": sorted(self.reviewed_families),
            "allocation_blocked": self.allocation_blocked,
        }
        self.journal.append_account_cut(record, audit=self.audit)

    async def restore(self, journal: AdaptiveJournal) -> None:
        self.assert_accounts_committable()
        original_record = self.record
        self.record = lambda *_args, **_kwargs: None
        try:
            for saved in journal.events():
                kind = saved["kind"]
                if kind == "initial":
                    if saved["index"] != 1:
                        raise JournalError("Unexpected journal initialization record")
                    self.fx = (0, saved["fx_at"], None, None)
                    continue
                if saved["index"] == 1:
                    raise JournalError("Journal has no initialization record")
                if kind == "review_call":
                    self.review_calls[saved["model"]] += 1
                    continue
                entry = {key: saved[key] for key in ("sequence", "kind", "payload", "received")}
                for key in ("at", "wall_at"):
                    if key in saved:
                        entry[key] = saved[key]
                if kind in ("recovery_gap", "final_advance"):
                    await self._advance_marker(entry)
                else:
                    if entry["sequence"] != self.sequence + 1:
                        raise JournalError("Journal observation sequence mismatch")
                    self.sequence = entry["sequence"]
                    await self._consume_event(entry, 0, saved=saved)
                if (
                    encode(entry) != encode({key: saved[key] for key in entry})
                    or saved["checkpoint"] != self.checkpoint()
                    or (
                        self.concurrent_accounts
                        and encode(saved["account_results"]) != encode(self.account_evidence())
                    )
                ):
                    raise JournalError("Journal replay diverged from committed account results")
                self._restore_review_progress(saved)
                self._acknowledge_cut(entry["sequence"], durable=True)
        except BaseException:
            self.abort_accounts()
            raise
        finally:
            self.record = original_record
        self.journal = journal

    def _restore_review_progress(self, saved: dict[str, Any]) -> None:
        self.reviewed_fills = saved["reviewed_fills"]
        self.reviewed_families = set(saved["reviewed_families"])
        self.allocation_blocked = saved["allocation_blocked"]

    async def _advance_marker(self, entry: dict[str, Any]) -> None:
        at = self.processing_clock.stamp(entry, entry["at"], self.record)
        expired = await self._advance(
            entry["sequence"], at, (encode(entry) + "\n").encode(), marker=True,
        )
        entry["gap_expired"] = expired
        self.desired = subscription_set(self.candidates, self.protected())

    async def mark_advance(self, kind: str, at: str) -> None:
        self.assert_accounts_committable()
        last = self.account.last_at
        entry = {
            "kind": kind,
            "sequence": self.sequence,
            "payload": {"last_at": last},
            "received": at,
            "at": at,
        }
        try:
            await self._advance_marker(entry)
            self.assert_accounts_committable()
            if self.journal is not None:
                self._commit(entry)
        except BaseException:
            self.abort_accounts()
            raise
        self._acknowledge_cut(self.sequence, durable=self.journal is not None)
        if self.audit is not None and self.journal is not None:
            self.audit.heartbeat(
                "journal", progress=self.sequence, pid=os.getpid(), durable=False,
            )
        self.record(kind, sequence=self.sequence, previous_at=last, at=at)

    def _configuration_matches(
        self, account: AsyncLayeredPaper, name: str, *, include_entry: bool = True,
    ) -> bool:
        frozen = self.configurations[name]
        entries_match = not include_entry or (
            account.policy == frozen["policy"]
            and account.selection == frozen["selection"]
            and account.allocation == frozen["allocation"]
        )
        return (
            entries_match
            and account.delay == frozen["delay_seconds"]
            and account.book.initial_equity == frozen["capital"]
            and account.context.schedule == frozen["fee_schedule"]
        )

    def status(self, at: str | None = None) -> dict[str, Any]:
        result = {
            "counts": {"unchanged_book_mark": 0, **self.counts},
            "desired": self.desired,
            "protected": sorted(self.protected()),
            "protected_rest_overflow": sorted(self.protected())[50:],
            "symbol_ids": self.ids,
            "queue_depth": self.queue.qsize(),
            "max_queue_depth": self.max_queue,
            "per_symbol_queue_delay_seconds": {
                s: latency_summary(v) for s, v in self.symbol_delays.items()
            },
            "queue_delay_seconds": latency_summary(self.queue_delays),
            "processing_seconds": latency_summary(self.processing_times),
            "paper": self.account.summary(at) if self.account.last_at else None,
        }
        if len(self.accounts) > 1:
            result["comparison"] = {
                "qualification": "not_assessed",
                "inputs_aligned": not self._failed_cut
                and len(set(self.delivered.values())) == 1
                and len({h.hexdigest() for h in self.delivery_hashes.values()}) == 1,
                "configuration_unchanged": all(
                    self._configuration_matches(account, name)
                    for name, account in self.accounts.items()
                ),
                "accounts": {
                    name: {
                        "configuration": copy.deepcopy(self.configurations[name]),
                        "observations": self.delivered[name],
                        "book_observations": self.book_delivered[name],
                        "input_sha256": self.delivery_hashes[name].hexdigest(),
                        "paper": account.summary(at) if account.last_at else None,
                    }
                    for name, account in self.accounts.items()
                },
            }
        if self.adaptive:
            candidate = self.accounts["candidate"]
            result["ai_calls"] = sum(self.review_calls.values())
            result["adaptive"] = {
                "model_calls": dict(self.review_calls),
                "policy_version": candidate.entry_policy_version,
                "current": self._entry_configuration(),
                "policy_history": self.policy_history,
                "position_policy_versions": candidate.owner_policy_versions.copy(),
                "execution_contract_preserved": all(
                    self._configuration_matches(account, name, include_entry=False)
                    for name, account in self.accounts.items()
                )
                and all(
                    getattr(self.account, key) == self.configurations["incumbent"][key]
                    for key in ENTRY_OPTIONS
                ),
            }
        return result


def fx_rate(payload: dict[str, Any]) -> tuple[float, Exception | None]:
    try:
        rate = float(payload["midRate"])
    except (KeyError, TypeError, ValueError) as error:
        return 0, error
    if (not math.isfinite(rate) or rate <= 0 or payload.get("baseCurrency", "USD") != "USD"
            or payload.get("quoteCurrency", "KRW") != "KRW"):
        return 0, None
    return rate, None


def stream_covered(stats: dict[str, Any]) -> bool:
    return (
        stats.get("stream_usable_ack_seen") is True and stats.get("market_messages", 0) > 0
        and stats.get("stream_coverage_problem") is None
    )


def write_comparison(
    output: Path, stats: dict[str, Any], runtime: Runtime
) -> dict[str, Any] | None:
    """Save descriptive comparison evidence after the shared recording files close."""
    if len(runtime.accounts) == 1 and not runtime.constrained:
        return None
    manifest_path = output / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    expected = manifest.get("source_sha256", {})
    expected_sources = set(SOURCES)
    source_unchanged = set(expected) == expected_sources and all(
        (ROOT / name).is_file()
        and file_digest(ROOT / name) == expected[name]
        for name in expected_sources
    )
    hashes = {}
    for name in ("manifest.json", "market.jsonl.gz", "events.jsonl"):
        path = output / name
        if path.is_file():
            hashes[name] = file_digest(path)
    runtime_status = runtime.status(stats.get("at") or stats.get("ended_at"))
    comparison = runtime_status.get("comparison", {})
    if len(runtime.accounts) == 1:
        configuration_unchanged = runtime._configuration_matches(runtime.account, "incumbent")
    else:
        configuration_unchanged = comparison.get("configuration_unchanged", False)
    freeze_matches = (
        manifest.get("comparison") == runtime.configurations
        if len(runtime.accounts) > 1
        else manifest.get("account") == runtime.configurations["incumbent"]
    )
    if runtime.market is KR:
        freeze_matches = (
            freeze_matches
            and manifest.get("market") == KR.code
            and manifest.get("currency") == KR.currency
        )
    policy_trace_valid = True
    if runtime.adaptive:
        adaptive_status = runtime_status["adaptive"]
        history = adaptive_status["policy_history"]
        baseline = {key: runtime.configurations["candidate"][key] for key in ENTRY_OPTIONS}
        policy_trace_valid = (
            adaptive_status["execution_contract_preserved"]
            and adaptive_status["policy_version"] == len(history)
            and runtime.configurations["incumbent"] == runtime.configurations["candidate"]
            and adaptive_status["current"]
            == (history[-1]["configuration"] if history else baseline)
            and all(
                row["version"] == index + 1
                and (index == 0 or row["sequence"] > history[index - 1]["sequence"])
                and (index == 0 or row["applied_at"] >= history[index - 1]["applied_at"])
                and all(
                    row["configuration"][key] in values for key, values in ENTRY_OPTIONS.items()
                )
                for index, row in enumerate(history)
            )
        )
    complete = (
        stats.get("state") == "complete"
        and source_unchanged
        and len(hashes) == 3
        and freeze_matches
        and comparison.get("inputs_aligned", True)
        and (policy_trace_valid if runtime.adaptive else configuration_unchanged)
    )
    state = stats.get("state")
    if state not in ("complete", "incomplete", "failed"):
        state = "interrupted"
    result = {
        **stats,
        **comparison,
        "state": state if complete or state != "complete" else "incomplete",
        "result": (
            "inconclusive"
            if state == "complete" and not complete and stats.get("result") == "passed"
            else stats.get("result")
        ),
        "complete": complete,
        "ended_at": now(),
        "source_unchanged": source_unchanged,
        "configuration_unchanged": configuration_unchanged,
        "freeze_matches": freeze_matches,
        **({"policy_trace_valid": policy_trace_valid} if runtime.adaptive else {}),
        "observation_status": "observed_short_sample"
        if all(runtime.book_delivered.values()) and stats.get("checks", {}).get(
            "price_sweep_coverage", True,
        ) and stats.get("checks", {}).get("stream_observed", stream_covered(stats)) else "inconclusive",
        "input_files_sha256": hashes,
        "freeze": manifest.get("comparison"),
        "symbol_ids": runtime.ids,
    }
    private_json(output / "comparison.json", result)
    return result


async def collect_price_batches(
    gateway: MarketDataGateway,
    market: str,
    universe: list[str],
    deadline: float,
    recover_held: Callable[[], Awaitable[None]],
    record: Callable[..., None],
    evidence: dict[str, Any],
) -> list[tuple[list[str], DataResult]] | None:
    evidence.update(last_sweep_outcome="running", replacement_pending=False)
    try:
        batches: dict[int, DataResult] = {}
        offsets = range(0, len(universe), 200)
        pending = list(reversed(offsets))
        while pending:
            offset = pending.pop()
            await recover_held()
            if time.monotonic() >= deadline:
                evidence["last_sweep_outcome"] = "cutoff"
                return None
            result = await gateway.prices(market, universe[offset : offset + 200])
            delays = []
            for failure in result.failures:
                if failure.code == "invalid_payload":
                    continue
                if retryable_feed_failure(failure.status, failure.code):
                    delays.append(failure)
                else:
                    raise failure.as_error()
            if not delays:
                if time.monotonic() >= deadline:
                    evidence["last_sweep_outcome"] = "cutoff"
                    return None
                batches[offset] = result
                continue
            wall = time.time()
            valid = [f for f in delays if f.retry_at is not None and math.isfinite(f.retry_at)
                     and f.retry_at > wall]
            failure = max(valid, key=lambda f: f.retry_at or 0) if valid else delays[0]
            delay = (failure.retry_at or wall) - wall if valid else 0.0
            if len(valid) < len(delays):
                delay = max(delay, HELD_QUOTE_RETRY_SECONDS)
            began = time.monotonic()
            until = min(deadline, began + delay)
            evidence["replacement_pending"] = True
            evidence["delays"] += 1
            record("price_sweep_delay", offset=offset, status=failure.status, code=failure.code,
                   retry_at=failure.retry_at if valid else None, delay_seconds=delay)
            try:
                while (remaining := until - time.monotonic()) > 0:
                    await asyncio.sleep(min(1.0, remaining))
                    if time.monotonic() < deadline:
                        await recover_held()
            finally:
                evidence["wait_seconds"] += time.monotonic() - began
            if time.monotonic() >= deadline:
                evidence["last_sweep_outcome"] = "cutoff"
                return None
            # Retry the failed batch first. Ranking needs fresh observations for all other batches.
            batches.clear()
            pending = [other for other in reversed(offsets) if other != offset]
            pending.append(offset)
    except CampaignCutoff:
        evidence["last_sweep_outcome"] = "cutoff"
        raise
    except asyncio.CancelledError:
        evidence["last_sweep_outcome"] = "cutoff" if time.monotonic() >= deadline else "cancelled"
        raise
    except Exception:
        evidence["last_sweep_outcome"] = "failed"
        raise
    evidence.update(last_sweep_outcome="finished", replacement_pending=False)
    if any(batch.records for batch in batches.values()):
        evidence["successful"] += 1
    return [(universe[offset : offset + 200], batches[offset]) for offset in offsets]


async def wait_for_rest_cooldown(
    error: ApiError,
    deadline: float,
    *,
    before_wait: Callable[[], Awaitable[None]] | None = None,
) -> None:
    if error.status in (401, 403):
        raise error
    if error.status != 429 and error.code != "cooldown":
        return
    if error.retry_at is None or not math.isfinite(error.retry_at):
        raise error
    delay = min(error.retry_at - time.time(), deadline - time.monotonic())
    if delay > 0 and before_wait is not None:
        await before_wait()
        delay = min(error.retry_at - time.time(), deadline - time.monotonic())
    if delay > 0:
        await asyncio.sleep(delay)


async def recover_held_quotes(
    runtime: Runtime | SharedFeedSlots,
    fetch_book: Callable[[str], Awaitable[None]],
    attempted_at: dict[str, float],
    deadline: float,
    *,
    gateway: MarketDataGateway | None = None,
    market: PaperMarket = US,
    stale_until: dict[str, float] | None = None,
) -> None:
    if gateway is None:
        stale = runtime.stale_held_symbols(now())
    else:
        protected = runtime.protected()
        schedule = KR_FEES if market is KR else DEFAULT_FEES
        cached = (
            gateway.cached(
                DataRequest(
                    market.code,
                    "book",
                    tuple(sorted(protected)),
                    max_age=schedule["max_quote_age_seconds"],
                )
            )
            if protected
            else {}
        )
        usable = {
            symbol for symbol, book in cached.items() if book_has_usable_depth(book, market)
        }
        stale = protected - usable
        if stale_until is not None:
            for symbol in usable:
                stale_until.pop(symbol, None)
    for symbol in sorted(stale):
        current = time.monotonic()
        if current >= deadline:
            break
        if current - attempted_at.get(symbol, -math.inf) >= HELD_QUOTE_RETRY_SECONDS and (
            stale_until is None or current >= stale_until.get(symbol, -math.inf)
        ):
            await fetch_book(symbol)
            attempted_at[symbol] = time.monotonic()


def book_has_usable_depth(record: DataRecord, market: PaperMarket) -> bool:
    kind, _, _ = classify_book(market, record.payload)
    return kind == "two_sided" or (market == KR and kind == "quote_bids_only")


def completed_candle_before(at: str, *, timestamp_is_end: bool) -> str:
    boundary = datetime.fromisoformat(at).replace(second=0, microsecond=0)
    if not timestamp_is_end:
        boundary -= timedelta(minutes=1)
    return boundary.isoformat()


def publish_rest_mark(
    row: DataRecord, runtime: Runtime | SharedFeedSlots, info: dict, window: tuple[float, float] | None,
) -> None:
    if row.symbol not in runtime.protected():
        return
    detail = info.get("koreanMarketDetail") or {}
    if (info.get("status", "ACTIVE") != "ACTIVE" or detail.get("krxTradingSuspended")
            or detail.get("nxtTradingSuspended")):
        return
    if window and window[0] <= seconds(row.received_time) < window[1]:
        runtime.publish("unchanged_book_mark", (row.symbol, row.payload, window),
                        received=row.received_time)


async def fetch_rest_book(
    client: MarketClient | MarketDataGateway,
    symbol: str,
    raw: TextIO,
    publish: Callable[..., None],
    symbol_failure: Callable[[str, ApiError], Awaitable[None]],
    *,
    repair: bool = False,
    valuation: Callable[[DataRecord], None] | None = None,
    market: PaperMarket = US,
    attempted_at: dict[str, float] | None = None,
    stale_until: dict[str, float] | None = None,
) -> None:
    current = time.monotonic()
    if attempted_at is not None and (
        current - attempted_at.get(symbol, -math.inf) < HELD_QUOTE_RETRY_SECONDS
    ):
        return
    if stale_until is not None and current < stale_until.get(symbol, -math.inf):
        return
    evidence = {}
    try:
        if isinstance(client, MarketDataGateway):
            schedule = KR_FEES if market is KR else DEFAULT_FEES
            result = await client.book(
                market.code, symbol, max_age=schedule["max_quote_age_seconds"],
                cache_usable=lambda row: book_has_usable_depth(row, market),
            )
            if valuation is not None:
                for rejected in result.stale_rest_books:
                    valuation(rejected)
            observation = result.require(symbol)
            if symbol in result.cache_hits:
                if stale_until is not None:
                    stale_until.pop(symbol, None)
                return
            book, received = observation.payload, observation.received_time
            evidence = {
                "source_identity": observation.source_identity,
                "published_sequence": observation.published_sequence,
            }
        else:
            def read_book() -> tuple[dict[str, Any], str]:
                return client.book(symbol), now()

            book, received = await asyncio.to_thread(read_book)
    except ApiError as error:
        await symbol_failure(symbol, error)
        current = time.monotonic()
        if attempted_at is not None:
            attempted_at[symbol] = current
        if stale_until is not None:
            if error.code == "stale_market_data":
                stale_until[symbol] = current + STALE_BOOK_RETRY_SECONDS
            else:
                stale_until.pop(symbol, None)
        return
    if attempted_at is not None:
        attempted_at[symbol] = time.monotonic()
    if stale_until is not None:
        stale_until.pop(symbol, None)
    raw.write(
        json.dumps(
            {
                "kind": "rest_book",
                "received_at": received,
                "symbol": symbol,
                "result": book,
                **evidence,
                **({"purpose": "held_quote_recovery"} if repair else {}),
            }
        )
        + "\n"
    )
    publish("book", (symbol, book), received=received)


def journal_identity(
    capital: float,
    end_epoch: float,
    market: PaperMarket = US,
    *,
    slot_control: Path | None = None,
    campaign_seeds: dict[str, Any] | None = None,
) -> dict[str, Any]:
    identity = {
        "execution_liquidity_version": EXECUTION_LIQUIDITY_VERSION,
        "profile": "broker-constrained",
        "experiment": "adaptive_exploration" if slot_control is None else "shared_feed_slots",
        **({"slot_control": str(slot_control.resolve())} if slot_control is not None else {}),
        **({"campaign_seeds": campaign_seeds} if campaign_seeds is not None else {}),
        "market": market.code,
        "currency": market.currency,
        "capital": float(capital),
        "end_epoch": end_epoch,
        "source_sha256": {
            path: file_digest(ROOT / path) for path in SOURCES
        },
        "settings_sha256": file_digest(ROOT / "settings.toml"),
    }
    if slot_control is not None:
        recorded_slot_end(identity)
    return identity


async def campaign(
    output: Path,
    duration: int,
    capital: float,
    *,
    candidate_policy: str | None = None,
    profile: str = "legacy",
    adaptive: bool = False,
    end_epoch: float | None = None,
    journal_path: Path | None = None,
    slot_control: Path | None = None,
    resume: bool = False,
    market: PaperMarket = US,
    campaign_seeds: dict[str, Any] | None = None,
) -> None:
    if market is KR and profile != "broker-constrained":
        raise ValueError("KR requires the broker-constrained profile")
    if slot_control is not None and journal_path is None:
        raise ValueError("Shared slots require a durable campaign journal")
    if campaign_seeds is not None:
        if slot_control is None:
            raise ValueError("Campaign seeds require a shared-slot journal")
        validate_session_seeds(campaign_seeds)
    if resume and journal_path is None:
        raise ValueError("Recovery requires an existing journal")

    with ExitStack() as contexts:
        journal = None
        if journal_path is not None:
            if not adaptive or profile != "broker-constrained" or end_epoch is None:
                raise ValueError("Recovery journals require the constrained adaptive profile")
            if not math.isfinite(end_epoch) or time.time() >= end_epoch:
                raise ValueError("Campaign cutoff reached before journal open")
            os.umask(0o077)
            journal_path.parent.mkdir(parents=True, exist_ok=True)
            identity = journal_identity(
                capital, end_epoch, market, slot_control=slot_control, campaign_seeds=campaign_seeds,
            )
            journal = contexts.enter_context(
                AdaptiveJournal.open(journal_path, identity, resume=resume)
            )
        control = contexts.enter_context(SlotControl.open(slot_control)) if slot_control else None
        await _campaign(
            output,
            duration,
            capital,
            candidate_policy=candidate_policy,
            profile=profile,
            adaptive=adaptive,
            end_epoch=end_epoch,
            journal=journal,
            control=control,
            resume=resume if journal is not None else False,
            market=market,
            campaign_seeds=campaign_seeds,
        )


async def _campaign(
    output: Path,
    duration: int,
    capital: float,
    *,
    candidate_policy: str | None = None,
    profile: str = "legacy",
    adaptive: bool = False,
    end_epoch: float | None = None,
    journal: AdaptiveJournal | None = None,
    control: SlotControl | None = None,
    resume: bool = False,
    market: PaperMarket = US,
    campaign_seeds: dict[str, Any] | None = None,
) -> None:
    if adaptive and (
        profile != "broker-constrained"
        or candidate_policy is not None
        or end_epoch is None
        or not math.isfinite(end_epoch)
        or time.time() >= end_epoch
    ):
        raise ValueError("Adaptive campaign requires a constrained profile and future cutoff")
    from websockets.exceptions import WebSocketException

    os.umask(0o077)
    output.mkdir(parents=True, exist_ok=False)
    run_id = "run-" + hashlib.sha256(os.fsencode(output.resolve())).hexdigest()[:16]
    audit = RuntimeAudit(output / "runtime-audit.sqlite3", run_id)
    files = ExitStack()
    gateway: MarketDataGateway | None = None
    log = files.enter_context((output / "events.jsonl").open("x", buffering=1))
    raw = files.enter_context(
        gzip.open(output / "market.jsonl.gz", "wt")  # noqa: SIM115 - ExitStack closes on all exits.
    )

    def record(kind: str, **payload: Any) -> None:
        if kind == "stream_symbol_failure" and payload.get("code") == "invalid_response":
            stats["malformed_books"]["stream_invalid_response"] += 1
        log.write(json.dumps({"at": now(), "kind": kind, **payload}) + "\n")
        if kind == "slot_command" and payload["disposition"] == "applied":
            resync.set()

    http_audit: list[dict[str, Any]] = []

    def record_feed(kind: str, payload: dict[str, Any]) -> None:
        if kind == "http":
            http_audit.append(payload)
        elif market is KR and kind in ("listings", "prices"):
            raw.write(json.dumps({"kind": kind, "received_at": now(), **payload}) + "\n")

    def make_runtime(
        slot_capital: float, slot_record: Any, slot_end_epoch: float | None = end_epoch
    ) -> Runtime:
        return Runtime(
            slot_capital,
            slot_record,
            candidate_policy=candidate_policy,
            profile=profile,
            adaptive=adaptive,
            end_epoch=slot_end_epoch,
            market=market,
            audit=audit,
            concurrent_accounts=True,
        )

    slots = None
    runtime: Runtime | SharedFeedSlots
    if control is not None:
        assert journal is not None
        slots = SharedFeedSlots(
            make_runtime, subscription_set, record, journal, control,
            session_seeds=campaign_seeds, audit=audit, concurrent_accounts=True,
        )
        runtime = slots
    else:
        runtime = make_runtime(capital, record)
    constrained = profile == "broker-constrained"

    stats: dict[str, Any] = {
        "state": "starting",
        "ai_calls": 0,
        "real_orders": False,
        **({"capital": capital} if slots is None else {"experiment": "shared_feed_slots"}),
        **({"market": market.code, "currency": market.currency} if constrained else {}),
        "duration_seconds": duration,
        "malformed_books": {"stream_invalid_response": 0, "rest_invalid_payload": 0},
        "rest_cycles": [],
        "rest_read_skips": Counter(universe=0, stocks=0, fx=0),
        "chart_gaps": {"selected": 0, "missing": 0, "fraction": None, "cycles": []},
        "price_sweeps": {
            "delays": 0, "wait_seconds": 0.0, "successful": 0,
            "last_sweep_outcome": "not_started", "replacement_pending": False,
        },
        "connections": 0,
        "stream_symbols": 0,
        "stream_usable_ack_seen": False,
        "stream_coverage_problem": None,
        "rejected_topics": 0,
        "subscription_rejection_codes": {},
        "ignored_market_frames": {},
        "acks": [],
        "faults": [],
    }
    tasks: list[asyncio.Task] = []
    token = ""
    resync = asyncio.Event()
    monitor = ExitStack()
    monitor.enter_context(audit.capture_runtime_failures("campaign_runner"))
    monitor.enter_context(audit.watching())
    try:
        if slots is not None:
            await slots.load_predecessors(make_runtime)
            if resume:
                await slots.restore()
        elif journal is not None:
            assert isinstance(runtime, Runtime)
            if resume:
                await runtime.restore(journal)
                if journal.evidence()["records"] == 0:
                    journal.append({"kind": "initial", "fx_at": runtime.fx[1]})
            else:
                runtime.journal = journal
                journal.append({"kind": "initial", "fx_at": runtime.fx[1]})
        if resume and journal is not None:
            stats["recovered_from"] = journal.evidence()
            recovered_at = now()
            if end_epoch is None or seconds(recovered_at) >= end_epoch:
                raise CampaignCutoff("Campaign cutoff reached during replay")
            if slots is not None:
                await slots.marker("recovery_gap", recovered_at)
            else:
                assert isinstance(runtime, Runtime)
                await runtime.mark_advance("recovery_gap", recovered_at)
        settings = Settings.load(ROOT)
        if journal is not None and (
            end_epoch is None
            or journal_identity(
                capital,
                end_epoch,
                market,
                slot_control=Path(journal.identity["slot_control"]) if slots is not None else None,
                campaign_seeds=campaign_seeds,
            )
            != journal.identity
        ):
            raise JournalError("Campaign source or settings changed during initialization")
        if slots is not None:
            slots.enable_reviews(settings)
        elif adaptive:
            assert isinstance(runtime, Runtime)
            runtime.review_settings = settings
        data = copy.deepcopy(settings.data)
        data["limits"]["minimum_request_interval"] = 0.08
        market_settings = Settings(ROOT, data)
        client = (
            DeadlineMarketClient(market_settings, end_epoch)
            if adaptive and end_epoch is not None
            else CachedTokenClient(market_settings)
        )
        feed = LiveFeed(
            client.settings,
            record_feed,
            client=client,
            market=market,
        )
        adapter = MarketDataAdapter(client, audit)
        repository = MarketDataRepository(output / "market-data.sqlite3")
        files.callback(repository.close)
        shared_gateway = MarketDataGateway(repository, adapter, audit, clock=now)
        gateway = shared_gateway
        cutoff = end_epoch if end_epoch is not None else time.time() + duration
        token = client.access_token(valid_until=cutoff + 300)
        started = time.monotonic()
        remaining = cutoff - time.time()
        deadline = started + remaining
        spec = await asyncio.to_thread(read_spec)
        (output / "asyncapi.json").write_bytes(spec)

        retry_after: dict[str, float] = {}

        async def optional_read(kind: str, operation: Callable[..., Any], *args: Any) -> Any:
            tick = time.monotonic()
            if tick >= deadline:
                return None
            retry_at: float | None
            if tick < retry_after.get(kind, 0):
                status, code, retry_at = None, "cooldown", time.time() + retry_after[kind] - tick
            else:
                try:
                    return await asyncio.to_thread(adapter.read, operation, *args)
                except ApiError as error:
                    if not retryable_feed_failure(error.status, error.code):
                        raise
                    status, code, retry_at = error.status, error.code, error.retry_at
                    if retry_at is not None and math.isfinite(retry_at):
                        retry_after[kind] = time.monotonic() + max(0, retry_at - time.time())
            stats["rest_read_skips"][kind] += 1
            record("rest_read_skipped", read=kind, status=status, code=code, retry_at=retry_at)
            return None

        initial = await optional_read("universe", feed.universe)
        universe = initial or []
        if time.monotonic() >= deadline:
            stats.update(state="incomplete", result="inconclusive", ended_at=now())
            return
        stats.update(
            state="running",
            duration_seconds=remaining,
            started_at=now(),
            expected_end_epoch=cutoff,
            universe_count=len(universe),
        )
        calendar_day = (
            market.trading_date(datetime.fromisoformat(now())) if constrained else now()[:10]
        )
        calendar = await asyncio.to_thread(adapter.read, client.calendar, market.code, calendar_day)
        capped_at_auction = False
        if market is KR:
            window = us_regular_window(calendar, calendar_day, KR)
            auction_cutoff = window[1] if window else None
            effective = min(cutoff, auction_cutoff) if auction_cutoff is not None else cutoff
            reason = "requested end"
            if auction_cutoff is None:
                reason = "auction time unknown"
            elif effective == auction_cutoff:
                reason = "closing auction"
            session_end = {"requested_end_epoch": cutoff, "effective_end_epoch": effective,
                           "reason": reason}
            stats["session_end"] = session_end
            record("session_end", **session_end)
            if adaptive and effective < cutoff:
                raise AuctionCutoffError("--end-at exceeds the KR closing auction start")
            capped_at_auction = not adaptive and effective == auction_cutoff
            if capped_at_auction:
                assert isinstance(runtime, Runtime)
                runtime.end_epoch = effective
                deadline -= cutoff - effective
                remaining = max(0.0, deadline - started)
                stats.update(duration_seconds=remaining, expected_end_epoch=effective)
                if time.monotonic() >= deadline:
                    stats.update(state="incomplete", result="inconclusive", ended_at=now())
                    return
        if constrained:
            runtime.publish("calendar", (calendar_day, calendar))
        private_json(
            output / "manifest.json",
            {
                **(
                    {"comparison": runtime.configurations}
                    if isinstance(runtime, Runtime) and len(runtime.accounts) > 1
                    else {}
                ),
                **(
                    {
                        "experiment": (
                            "shared_feed_slots" if slots is not None else "adaptive_exploration"
                        ),
                        "controlled_faults": False,
                        "end_epoch": end_epoch,
                        "entry_options": ENTRY_OPTIONS,
                        "ai_models": [SOL, ASTRA],
                        "ai_reasoning_effort": "medium",
                        "durable_journal": journal is not None,
                        "resumed": resume,
                    }
                    if adaptive
                    else {}
                ),
                "source_sha256": (
                    journal.identity["source_sha256"]
                    if journal is not None
                    else {p: file_digest(ROOT / p) for p in SOURCES}
                ),
                "selection": (
                    "Absolute change between consecutive fresh minute scans; "
                    f"{market.currency} common shares"
                ),
                "universe_count": len(universe),
                "connection_capacity_symbols": 50,
                "calendar": calendar,
                **(
                    {
                        "profile": profile,
                        **(
                            {"account": runtime.configurations["incumbent"]}
                            if isinstance(runtime, Runtime)
                            else {}
                        ),
                        "cost_evidence": KR_COST_EVIDENCE if market is KR else US_COST_EVIDENCE,
                        "session_policy": (
                            "Provider integrated KR regular session, open inclusive, "
                            "closing auction start exclusive"
                            if market is KR
                            else "Provider US regular session, open inclusive, close exclusive"
                        ),
                        "market": market.code,
                        "currency": market.currency,
                        "instrument": (
                            "Verified active ordinary KOSPI/KOSDAQ common shares"
                            if market is KR
                            else "Active ordinary common shares"
                        ),
                        "quantity_mode": "whole_shares",
                        "order_model": "Simulated limit with delayed depth confirmation",
                        "capability_snapshot": MARKET_CAPABILITY_SNAPSHOT,
                    }
                    if constrained
                    else {}
                ),
                "limitations": [
                    "One connection, market-data only; not all symbols continuously watched",
                    (
                        "Recovery replays committed inputs and skips missed market time"
                        if journal is not None
                        else "No recovery journal configured; finite isolated paper account"
                    ),
                    "Single live sample does not establish profitability",
                    *(
                        [
                            "Attempt artifacts cover current acquisition only; accounts include replay"
                        ]
                        if resume
                        else []
                    ),
                ],
            },
        )

        async def collect() -> None:
            nonlocal calendar, calendar_day, universe
            previous: dict[str, float] = {}
            metadata: dict[str, dict] = {}
            repairs: dict[str, float] = {}
            stale_books: dict[str, float] = {}
            progress = 0

            def collector_progress(*, waiting: bool = False) -> None:
                nonlocal progress
                if waiting:
                    audit.heartbeat(
                        "collector", status="waiting", progress=progress, pid=os.getpid(),
                        durable=False,
                    )
                else:
                    progress += 1
                    audit.heartbeat(
                        "collector", status="active", timeout=30, progress=progress, pid=os.getpid(),
                        durable=False,
                    )

            async def symbol_failure(
                symbol: str, error: ApiError, *, chart_request: bool = False,
            ) -> None:
                if not chart_request and error.code == "invalid_payload":
                    stats["malformed_books"]["rest_invalid_payload"] += 1

                async def before_chart_wait() -> None:
                    await recover_held()
                    collector_progress(waiting=True)

                audit.report_exception(
                    "collector", "rest_symbol_failure", error,
                    {"market": market.code, "symbol": symbol}, severity="warning",
                )
                record(
                    "rest_symbol_failure",
                    symbol=symbol,
                    status=error.status,
                    code=error.code,
                    retry_at=error.retry_at,
                )
                collector_progress(waiting=True)
                # Chart cooldown leaves the existing MARKET_DATA limiter available.
                await wait_for_rest_cooldown(
                    error, deadline, before_wait=before_chart_wait if chart_request else None,
                )
                collector_progress()

            def valuation(row: DataRecord) -> None:
                publish_rest_mark(row, runtime, metadata.get(row.symbol, {}),
                                  us_regular_window(calendar, calendar_day, market))

            async def repair_book(symbol: str) -> None:
                await fetch_rest_book(
                    shared_gateway, symbol, raw, runtime.publish, symbol_failure,
                    repair=True, market=market, stale_until=stale_books, valuation=valuation,
                )

            async def recover_held() -> None:
                collector_progress()
                await recover_held_quotes(
                    runtime, repair_book, repairs, deadline, gateway=shared_gateway, market=market,
                    stale_until=stale_books,
                )

            def active_pairs() -> list[Runtime]:
                if isinstance(runtime, Runtime):
                    return [runtime]
                return [slot.runtime for _, slot in runtime.active()]

            have_fx = any(pair.fx[0] > 0 for pair in active_pairs())
            retry_universe = initial is None
            cycle = -1
            begin = time.monotonic()
            while time.monotonic() < deadline:
                if cycle >= 0:
                    next_cycle = min(begin + 60, deadline)
                    while (remaining := next_cycle - time.monotonic()) > 0:
                        collector_progress(waiting=True)
                        try:
                            await asyncio.wait_for(resync.wait(), min(1, remaining))
                            resync.clear()
                            break
                        except TimeoutError:
                            await recover_held()
                if time.monotonic() >= deadline:
                    break
                cycle += 1
                gaps = stats["chart_gaps"]
                by_class: Counter[str] = Counter()
                cycle_gaps = {"cycle": cycle, "selected": 0, "missing_by_class": by_class}
                gaps["cycles"].append(cycle_gaps)
                begin = time.monotonic()
                await recover_held()
                if time.monotonic() >= deadline:
                    break
                day = market.trading_date(datetime.fromisoformat(now()))
                if constrained and day != calendar_day:
                    calendar = await asyncio.to_thread(adapter.read, client.calendar, market.code, day)
                    raw.write(
                        json.dumps({"kind": "calendar", "date": day, "result": calendar}) + "\n"
                    )
                    runtime.publish("calendar", (day, calendar))
                    calendar_day = day
                    if market is KR:
                        previous.clear()
                        metadata.clear()
                        retry_universe = True
                if retry_universe and (cycle > 0 or initial is not None):
                    refreshed = await optional_read("universe", feed.universe)
                    if refreshed is not None:
                        universe = refreshed
                        stats["universe_count"] = len(universe)
                        retry_universe = False
                    if time.monotonic() >= deadline:
                        return
                if retry_universe and not universe:
                    continue
                if not adaptive and cycle == 2:
                    prior_book_count = runtime.counts["book_events"]
                    record("rest_delay_start", seconds=5)
                    await asyncio.sleep(5)
                    stats["faults"].append(
                        {
                            "kind": "rest_delay",
                            "seconds": 5,
                            "book_events_during": runtime.counts["book_events"] - prior_book_count,
                        }
                    )
                rows: list[dict[str, Any]] = []
                price_observations: list[dict[str, Any]] = []
                missing_prices: list[str] = []
                batches = await collect_price_batches(
                    shared_gateway, market.code, universe, deadline, recover_held, record,
                    stats["price_sweeps"],
                )
                if batches is None:
                    return
                received = now()
                for symbols, price_result in batches:
                    records = [observation.payload for observation in price_result.records]
                    if market is KR:
                        record_feed(
                            "prices",
                            {
                                "received_at": received,
                                "symbols": symbols,
                                "rows": records,
                                "observation_receipts": {
                                    row.symbol: row.received_time for row in price_result.records
                                },
                                "missing_symbols": price_result.missing,
                            },
                        )
                    for failure in price_result.failures:
                        missing_prices.append(failure.symbol)
                    missing_prices.extend(price_result.missing)
                    rows.extend(records)
                    for observation in price_result.records:
                        price_observations.append(
                            {
                                "symbol": observation.symbol,
                                "received_at": observation.received_time,
                                "source_identity": observation.source_identity,
                                "published_sequence": observation.published_sequence,
                            }
                        )
                raw.write(
                    json.dumps(
                        {
                            "kind": "rest_prices",
                            "received_at": received,
                            "rows": rows,
                            "observations": price_observations,
                            "missing_symbols": missing_prices,
                        }
                    )
                    + "\n"
                )
                ranked, previous = rank_candidates(
                    rows,
                    previous,
                    received,
                    slots.capital if slots is not None else capital,
                    market.currency,
                )
                if market is KR:
                    ranked = [
                        symbol
                        for symbol in ranked
                        if KR_SYMBOL.fullmatch(symbol)
                        and feed.listing_exchanges[symbol] in ({"KOSPI"}, {"KOSDAQ"})
                    ]
                stock_is_eligible = eligible_kr_stock if market is KR else eligible_stock
                chosen: list[str] = []
                for offset in range(0, len(ranked), 50):
                    batch = ranked[offset : offset + 50]
                    missing = [s for s in batch if s not in metadata]
                    if missing:
                        await recover_held()
                        if time.monotonic() >= deadline:
                            return
                        stock_rows = await optional_read("stocks", client.stocks, missing)
                        if time.monotonic() >= deadline:
                            return
                        for row in stock_rows or []:
                            metadata[row["symbol"]] = row
                            raw.write(
                                json.dumps({"kind": "stock_info", "received_at": now(), "row": row})
                                + "\n"
                            )
                    chosen.extend(s for s in batch if stock_is_eligible(metadata.get(s, {})))
                    if len(chosen) >= 50:
                        break
                selected = set(chosen[:50])
                cycle_gaps["selected"] = len(selected)
                gaps["selected"] += len(selected)
                if gaps["selected"]:
                    gaps["fraction"] = gaps["missing"] / gaps["selected"]
                defer_selection = market is US and not have_fx
                if not defer_selection:
                    runtime.publish("selection", chosen[:50])
                fx = None
                if market is US:
                    await recover_held()
                    if time.monotonic() >= deadline:
                        return
                    fx = await optional_read("fx", feed.fx)
                    if fx is None and not have_fx:
                        continue
                if defer_selection:
                    runtime.publish("selection", chosen[:50])
                if fx is not None:
                    rate, _ = fx_rate(fx)
                    have_fx = rate > 0
                    raw.write(json.dumps({"kind": "fx", "received_at": now(), "result": fx}) + "\n")
                    runtime.publish("fx", fx)
                watch = subscription_set(chosen[:50], runtime.protected())
                # Sequential REST calls share the client's rate controller off the event loop.
                for symbol in watch:
                    await recover_held()
                    if time.monotonic() >= deadline:
                        break
                    try:
                        candle_cutoff = completed_candle_before(now(), timestamp_is_end=constrained)
                        candle_result = await shared_gateway.candles(
                            market.code, symbol, candle_cutoff, 90, max_age=MAX_AGE_SECONDS
                        )
                        observation = candle_result.require(symbol)
                        candles = observation.payload
                        raw.write(
                            json.dumps(
                                {
                                    "kind": "candles",
                                    "received_at": observation.received_time,
                                    "symbol": symbol,
                                    "result": candles,
                                    "source_identity": observation.source_identity,
                                    "published_sequence": observation.published_sequence,
                                }
                            )
                            + "\n"
                        )
                        if symbol not in candle_result.cache_hits:
                            runtime.publish(
                                "feature", (symbol, candles["candles"]),
                                received=observation.received_time,
                            )
                    except ApiError as error:
                        failure_at = now()
                        if symbol in selected and not any(
                            pair._feature_at(symbol, failure_at) is not None for pair in active_pairs()
                        ):
                            category = (f"{error.status // 100}xx" if error.status else error.code)
                            by_class[category] += 1
                            gaps["missing"] += 1
                            gaps["fraction"] = gaps["missing"] / gaps["selected"]
                        await symbol_failure(symbol, error, chart_request=True)
                        continue
                    await recover_held()
                    current = time.monotonic()
                    if current >= deadline:
                        break
                    await fetch_rest_book(
                        shared_gateway, symbol, raw, runtime.publish, symbol_failure,
                        market=market, attempted_at=repairs, stale_until=stale_books, valuation=valuation,
                    )
                elapsed = time.monotonic() - begin
                stats["rest_cycles"].append(
                    {
                        "cycle": cycle,
                        "seconds": elapsed,
                        "prices": len(rows),
                        "ranked": len(ranked),
                        "selected": watch,
                    }
                )
                record("rest_cycle", **stats["rest_cycles"][-1])

        async def collect_until_cutoff() -> None:
            try:
                await collect()
            except CampaignCutoff:
                record("rest_cutoff")
            finally:
                if audit.healthy:
                    audit.heartbeat("collector", status="idle", pid=os.getpid(), durable=False)

        consumer = asyncio.create_task(runtime.consume())
        collector = asyncio.create_task(collect_until_cutoff() if adaptive else collect())
        streamer = asyncio.create_task(receive_market_stream(
            runtime,
            shared_gateway,
            market=market.code,
            token=token,
            deadline=deadline,
            started=started,
            duration=remaining if capped_at_auction else duration,
            adaptive=adaptive,
            raw=raw,
            stats=stats,
            record=record,
            resync=resync,
            audit=audit,
            clock=now,
        ))
        tasks = [consumer, collector, streamer]
        while time.monotonic() < deadline:
            if slots is not None:
                slots.check_reviews()
                slots.poll_controls()
            elif (
                isinstance(runtime, Runtime)
                and runtime.review_task is not None
                and runtime.review_task.done()
            ):
                runtime.review_task.result()
            for task in tasks:
                if task.done():
                    task.result()
                    if task is consumer:
                        raise RuntimeError("Consumer stopped")
            runtime.publish("clock", None)
            status_at = now()
            if slots is not None:
                async with slots.committing:
                    if consumer.done():
                        consumer.result()
                    status_at = now()
                    status = slots.status(status_at)
                    slots.control.snapshot(status["shared_slots"])
            else:
                status = runtime.status(status_at)
            private_json(output / "status.json", {**stats, "at": status_at, **status})
            raw.flush()
            await asyncio.sleep(min(1, max(0.0, deadline - time.monotonic()))
                                if capped_at_auction else 1)
        if slots is not None:
            slots.check_reviews()
            await slots.quiesce_reviews()
            slots.control.close_submissions()
            slots.poll_controls()
        elif isinstance(runtime, Runtime) and runtime.review_task is not None:
            runtime.review_task.cancel()
        for producer in (collector, streamer):
            if producer.done():
                producer.result()
            if not adaptive or producer is streamer:
                producer.cancel()
        if adaptive:
            await collector
        for producer_result in await asyncio.gather(collector, streamer, return_exceptions=True):
            if isinstance(producer_result, BaseException) and not isinstance(
                producer_result, asyncio.CancelledError,
            ):
                raise producer_result
        if consumer.done():
            consumer.result()
        drain = asyncio.create_task(runtime.queue.join())
        done, _ = await asyncio.wait({consumer, drain}, return_when=asyncio.FIRST_COMPLETED)
        if consumer in done:
            drain.cancel()
            await asyncio.gather(drain, return_exceptions=True)
            consumer.result()
        await drain
        consumer.cancel()
        await asyncio.gather(consumer, return_exceptions=True)
        at = now()
        if slots is not None:
            slots.check_reviews()
            await slots.marker(
                "session_close" if campaign_seeds is not None else "final_advance", at
            )
        else:
            assert isinstance(runtime, Runtime)
            await runtime.mark_advance("final_advance", at)
        await runtime.close()
        report_at = (
            datetime.fromtimestamp(end_epoch, UTC).isoformat()
            if campaign_seeds is not None and end_epoch is not None
            else runtime.account_time(at) if capped_at_auction and isinstance(runtime, Runtime)
            else at
        )
        sweep = stats["price_sweeps"]
        coverage = sweep["successful"] > 0 and not sweep["replacement_pending"]
        stream_coverage = stream_covered(stats)
        stats.update(state="complete" if coverage and stream_coverage else "incomplete",
                     at=report_at, ended_at=at, **runtime.status(report_at))
        checks = {
            "price_sweep_coverage": coverage,
            "stream_observed": stream_coverage,
            "features_observed": runtime.counts[
                "feature" if slots is not None else "features_valid"
            ]
            > 0,
            "rest_delay_did_not_stop_books": any(
                x["kind"] == "rest_delay" and x["book_events_during"] > 0 for x in stats["faults"]
            ),
            "reconnected": len({a["connection"] for a in stats["acks"]}) >= 2,
            "queue_p95_under_one_second": latency_summary(runtime.queue_delays).get("p95", math.inf)
            < 1,
            "subscription_replaced": len({tuple(a["symbols"]) for a in stats["acks"]}) >= 2,
            "protected_subscription_retained": all(
                set(a.get("protected_at_declaration", a["protected"])) <= set(a["symbols"])
                for a in stats["acks"]
            ) and (not stats["acks"] or runtime.protected() <= set(stats["acks"][-1]["symbols"])),
            "cash_not_overreserved": all(
                account.reserved_cash <= account.book.cash + 1e-9
                for pair in (
                    [slot.runtime for slot in slots.slots.values()]
                    if slots is not None
                    else [runtime]
                )
                if isinstance(pair, Runtime)
                for account in pair.accounts.values()
            ),
        }
        if adaptive:
            for key in ("rest_delay_did_not_stop_books", "reconnected", "subscription_replaced"):
                del checks[key]
            if slots is not None:
                rows = stats["shared_slots"]
                checks["matched_inputs"] = bool(rows) and all(
                    row["comparison"]["inputs_aligned"] for row in rows
                )
            else:
                checks["matched_inputs"] = stats["comparison"]["inputs_aligned"]
        stats.update(checks=checks, result="passed" if all(checks.values()) else "inconclusive")
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
        IndexError,
        OverflowError,
        RuntimeError,
        SafetyError,
        ApiError,
        WebSocketException,
        CampaignCutoff,
        sqlite3.Error,
    ) as error:
        at = now()
        details = error_details(error, token)
        if isinstance(error, (TokenLifetimeError, AuctionCutoffError)):
            details["message"] = str(error)
        if (403 in (details.get("api_status"), details.get("http_status"))
                or isinstance(error, HTTPError) and error.code == 403):
            details["message"] = (
                'Toss documents 403 as "IP not in the allowed list". '
                'Update Toss WTS > Open API > \ud5c8\uc6a9 IP \uad00\ub9ac.'
            )
        stats.update(state="failed", at=at, **runtime.status(at), **details)
        record("failed", **details)
        audit.report_exception(
            "campaign_runner", "campaign_failed", error, {"market": market.code},
        )
        message = details.get("message", "inspect sanitized status")
        raise SystemExit(f"Live validation failed: {message}") from None
    finally:
        try:
            for task in tasks:
                if not task.done():
                    task.cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            audit.report_task_failures("campaign_runner", "task_cleanup_failed", results)
            try:
                if gateway is not None:
                    with audit.cleanup("market_data_gateway", "cleanup_failed"):
                        await gateway.close()
            finally:
                with audit.cleanup("campaign_runner", "account_cleanup_failed"):
                    await runtime.close()
            if stats.get("state") not in ("complete", "incomplete", "failed", "interrupted"):
                stats.update(state="interrupted", ended_at=now())
            elif stats.get("state") == "complete":
                stats.setdefault("ended_at", stats.get("at", now()))
            terminal_cut = stats.get("at") or stats.get("ended_at")
            stats.update(**runtime.status(terminal_cut))
            if journal is not None:
                stats["journal"] = journal.evidence()
            private_json(output / "http-audit.json", {"requests": http_audit})
            files.close()
            with (
                audit.operation("evidence", "projection_failed", {"market": market.code}, timeout=30)
                if audit.healthy else nullcontext()
            ):
                comparison = (
                    write_comparison(output, stats, runtime)
                    if isinstance(runtime, Runtime) else None
                )
            if slots is not None:
                assert journal is not None
                source_unchanged = all(
                    (ROOT / name).is_file()
                    and file_digest(ROOT / name) == expected
                    for name, expected in journal.identity["source_sha256"].items()
                )
                stats["shared_feed"] = {
                    "complete": stats["state"] == "complete" and source_unchanged,
                    "price_sweeps": stats["price_sweeps"],
                    "source_unchanged": source_unchanged,
                }
                if stats["state"] in ("complete", "incomplete"):
                    slots.control.snapshot(stats["shared_slots"])
                    if not source_unchanged:
                        stats.update(state="failed", result="inconclusive")
            if comparison is not None:
                stats.update(
                    state=comparison["state"],
                    result=comparison.get("result") or stats.get("result"),
                    **runtime.status(terminal_cut),
                )
                stats.setdefault("comparison", {}).update(
                    complete=comparison["complete"],
                    source_unchanged=comparison["source_unchanged"],
                    freeze_matches=comparison["freeze_matches"],
                )
            if journal is not None and stats["state"] == "complete":
                journal.complete()
            private_json(output / "status.json", stats)
        finally:
            try:
                with audit.cleanup("campaign_runner", "file_cleanup_failed"):
                    files.close()
            finally:
                monitor.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--duration", type=int, default=1200)
    parser.add_argument("--capital", type=float, default=100)
    parser.add_argument("--candidate-policy", choices=("router", *AsyncLayeredPaper.entry_policies))
    parser.add_argument("--profile", choices=("legacy", "broker-constrained"), default="legacy")
    parser.add_argument("--market", choices=MARKETS, default="US")
    parser.add_argument("--adaptive", action="store_true")
    parser.add_argument("--end-at", help="Absolute adaptive experiment cutoff with UTC offset")
    parser.add_argument("--journal", type=Path, help="Durable journal for an adaptive campaign")
    parser.add_argument(
        "--slot-control", type=Path, help="Enable shared slots with this command spool"
    )
    parser.add_argument(
        "--campaign-seeds",
        type=Path,
        help="Enable recurring sessions with slot continuations from this JSON file",
    )
    parser.add_argument(
        "--resume", action="store_true", help="Recover an existing campaign journal"
    )
    args = parser.parse_args()
    if args.slot_control is not None and (args.journal is None or not args.adaptive):
        parser.error("--slot-control requires --adaptive and --journal")
    campaign_seeds = None
    if args.campaign_seeds is not None:
        try:
            if args.slot_control is None:
                raise ValueError("--campaign-seeds requires --slot-control")
            campaign_seeds = json.loads(args.campaign_seeds.read_text())
            validate_session_seeds(campaign_seeds)
        except (OSError, TypeError, ValueError) as error:
            parser.error(str(error))
    if args.market == "KR" and args.profile != "broker-constrained":
        parser.error("--market KR requires --profile broker-constrained")
    if (args.journal is not None and not args.adaptive) or (args.resume and args.journal is None):
        parser.error("--journal requires --adaptive and --resume requires --journal")
    if (
        (not args.adaptive and args.duration < 360)
        or not math.isfinite(args.capital)
        or args.capital <= 0
    ):
        parser.error("Use duration >= 360 and positive finite capital")
    end_epoch = None
    if args.adaptive:
        if args.profile != "broker-constrained" or args.end_at is None:
            parser.error("--adaptive requires --profile broker-constrained and --end-at")
        try:
            end_epoch = seconds(args.end_at)
        except ValueError:
            parser.error("--end-at must be an ISO timestamp with UTC offset")
        if end_epoch <= time.time():
            parser.error("--end-at must be in the future")
    elif args.end_at is not None:
        parser.error("--end-at requires --adaptive")
    if args.profile == "broker-constrained" and args.candidate_policy is not None:
        parser.error("The broker-constrained profile runs a single trend baseline")

    async def run() -> None:
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        if args.adaptive:
            assert task is not None
            loop.add_signal_handler(signal.SIGTERM, task.cancel)
        try:
            await campaign(
                args.output.resolve(),
                args.duration,
                args.capital,
                candidate_policy=args.candidate_policy,
                profile=args.profile,
                adaptive=args.adaptive,
                end_epoch=end_epoch,
                journal_path=args.journal.resolve() if args.journal else None,
                slot_control=args.slot_control.resolve() if args.slot_control else None,
                resume=args.resume,
                market=MARKETS[args.market],
                campaign_seeds=campaign_seeds,
            )
        finally:
            if args.adaptive:
                loop.remove_signal_handler(signal.SIGTERM)

    try:
        asyncio.run(run())
    except asyncio.CancelledError:
        raise SystemExit("Live validation interrupted") from None
    except JournalError:
        raise SystemExit("Live validation journal unavailable or incompatible") from None


if __name__ == "__main__":
    main()
