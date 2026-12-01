"""Bind TradingAgents roles to captured paper research evidence."""

from __future__ import annotations

import importlib.util
import threading
from collections.abc import Callable
from contextlib import ExitStack
from contextvars import copy_context
from dataclasses import dataclass, field, replace
from typing import Any
from unittest.mock import patch
from zoneinfo import ZoneInfo

from ._evidence import timestamp
from .reporting import json_text

type _Agent = Callable[[dict[str, Any]], dict[str, Any]]
type _AgentFactory = Callable[[Any], _Agent]
UPSTREAM_REVISION = "9fa1196fffbcfd9de5146d2dd2869df84ab99838"
RESEARCH_PROTOCOL_VERSION = 1
ANALYSTS = {
    "market": ("market-analyst", "Market Analyst", "market_report"),
    "social": ("sentiment-analyst", "Sentiment Analyst", "sentiment_report"),
    "news": ("news-analyst", "News Analyst", "news_report"),
    "fundamentals": ("fundamentals-analyst", "Fundamentals Analyst", "fundamentals_report"),
}
DEBATE_ROLES = {
    "create_bull_researcher": (
        "Bull Researcher",
        "bull-researcher",
        ("investment_debate_state", "bull_history"),
    ),
    "create_bear_researcher": (
        "Bear Researcher",
        "bear-researcher",
        ("investment_debate_state", "bear_history"),
    ),
    "create_research_manager": ("Research Manager", "research-manager", ("investment_plan",)),
    "create_trader": ("Trader", "trader", ("trader_investment_plan",)),
    "create_aggressive_debator": (
        "Aggressive Analyst",
        "aggressive-analyst",
        ("risk_debate_state", "aggressive_history"),
    ),
    "create_conservative_debator": (
        "Conservative Analyst",
        "conservative-analyst",
        ("risk_debate_state", "conservative_history"),
    ),
    "create_neutral_debator": (
        "Neutral Analyst",
        "neutral-analyst",
        ("risk_debate_state", "neutral_history"),
    ),
    "create_portfolio_manager": (
        "Portfolio Manager",
        "portfolio-manager",
        ("final_trade_decision",),
    ),
}
GRAPH_SETUP_LOCK = threading.Lock()
ROLE_INSTRUCTIONS = {
    "market": (
        "Analyze price, volume, supplied book or trade observations, and technical "
        "indicators for the supplied interval. Cite source timestamps and specific "
        "observations. State material limitations, including any missing or stale data."
    ),
    "social": (
        "Assess only supplied sentiment evidence. Identify each source, sample size "
        "where supplied, disagreement and limitations. Do not infer the sentiment of "
        "absent sources or treat other market evidence as a sentiment sample."
    ),
    "news": (
        "Analyze only supplied news. Attribute each material claim and report its "
        "publication time. Distinguish confirmed events from interpretations."
    ),
    "fundamentals": (
        "Analyze only supplied fundamentals. Attribute published figures, preserve "
        "reporting period and currency where supplied, and identify missing coverage."
    ),
}


def _skipped(group: str, evidence: dict) -> str:
    excluded = evidence["input_availability"][group]["future_records_excluded"]
    message = (
        f"No eligible {group} evidence was supplied by the evidence cutoff. Status is unavailable."
    )
    if excluded:
        message += f" {excluded} record(s) dated after the cutoff were excluded."
    return message


def _analyst_factories(
    evidence: dict, atr_summary: str, error_type: type[RuntimeError]
) -> dict[str, _AgentFactory]:
    from tradingagents.agents.schemas import SentimentReport, render_sentiment_report

    def factory(key: str) -> _AgentFactory:
        _, title, report_key = ANALYSTS[key]
        group = "sentiment" if key == "social" else key

        def create(llm: Any) -> _Agent:
            def analyze(_state: dict[str, Any]) -> dict[str, Any]:
                if key != "market" and not evidence["inputs"][group]:
                    return {report_key: _skipped(group, evidence)}
                snapshot = evidence["snapshot"]
                context = {field: snapshot.get(field) for field in ("market", "symbol", "as_of")}
                data = snapshot if key == "market" else evidence["inputs"][group]
                prompt = (
                    f"You are the {title}. {ROLE_INSTRUCTIONS[key]} Write in Korean.\n"
                    + json_text({"instrument": context, "evidence": data})
                )
                if key == "social":
                    structured = llm.with_structured_output(SentimentReport)
                    body = render_sentiment_report(structured.invoke(prompt))
                else:
                    body = llm.invoke(prompt).content
                if not isinstance(body, str) or not body.strip():
                    raise error_type(f"{title} returned an empty report")
                if key == "market":
                    body = f"ATR evidence from the input snapshot: {atr_summary}\n\n{body}"
                return {report_key: body}

            return analyze

        return create

    return {
        "create_market_analyst": factory("market"),
        "create_sentiment_analyst": factory("social"),
        "create_news_analyst": factory("news"),
        "create_fundamentals_analyst": factory("fundamentals"),
    }


@dataclass
class GraphProgress:
    updates: dict[str, dict] = field(default_factory=dict)
    failed: set[str] = field(default_factory=set)

    def track(self, factory: _AgentFactory, role: str) -> _AgentFactory:
        def create(llm: Any) -> _Agent:
            agent = factory(llm)

            def run(state: dict[str, Any]) -> dict[str, Any]:
                try:
                    update = agent(state)
                except Exception:
                    self.failed.add(role)
                    raise
                self.updates[role] = update
                return update

            return run

        return create


def collect_reports(
    progress: GraphProgress,
    evidence: dict,
    error_type: type[RuntimeError],
    *,
    incomplete: bool = False,
) -> dict[str, tuple[str, str]]:
    def report(title: str, keys: tuple[str, ...]) -> tuple[str, str]:
        body: Any = progress.updates.get(title, {})
        for key in keys:
            body = body.get(key) if isinstance(body, dict) else None
        if isinstance(body, str) and body.strip():
            return "completed", body
        if not incomplete:
            raise error_type(f"{title} did not produce a report")
        if title in progress.failed or title in progress.updates:
            return "failed", "This role did not produce a usable report."
        return "not_run", "This role did not run because research stopped."

    reports = {}
    for key, (slug, title, report_key) in ANALYSTS.items():
        group = "sentiment" if key == "social" else key
        if key != "market" and not evidence["inputs"][group]:
            reports[slug] = ("skipped", _skipped(group, evidence))
        else:
            reports[slug] = report(title, (report_key,))
    for title, slug, keys in DEBATE_ROLES.values():
        reports[slug] = report(title, keys)
    return reports


class IsolationError(ValueError):
    """An execution boundary could not be established."""


def run_graph(
    model: Any,
    evidence: dict,
    atr_summary: str,
    progress: GraphProgress,
    *,
    error_type: type[RuntimeError],
    missing_dependency_message: str,
) -> tuple[dict, tuple[str, ...]]:
    def isolated() -> tuple[dict, tuple[str, ...]]:
        if importlib.util.find_spec("tradingagents") is None:
            raise error_type(missing_dependency_message)
        try:
            from langchain_core.callbacks.manager import CallbackManager
            from langchain_core.runnables.config import var_child_runnable_config
            from langchain_core.tracers.context import run_collector_var, tracing_v2_callback_var
            from langsmith.run_helpers import tracing_context
            from langsmith.utils import tracing_is_enabled
        except ImportError:
            raise IsolationError("Research tracing controls are unavailable") from None

        # Changes are confined to the synchronous graph's copied context.
        var_child_runnable_config.set(None)
        run_collector_var.set(None)
        tracing_v2_callback_var.set(None)
        with tracing_context(enabled=False, parent=False):
            if tracing_is_enabled():
                raise IsolationError("Research tracing cannot be disabled")
            try:
                handlers = CallbackManager.configure().handlers
            except RuntimeError:
                raise IsolationError("Research tracing cannot be disabled") from None
            config = getattr(model, "config", {})
            if (
                handlers
                or getattr(model, "callbacks", None)
                or getattr(model, "callback_manager", None)
                or isinstance(config, dict)
                and config.get("callbacks")
            ):
                raise IsolationError("External research callbacks are unsupported")
            return _execute_graph(
                model,
                evidence,
                atr_summary,
                progress,
                error_type=error_type,
                missing_dependency_message=missing_dependency_message,
            )

    return copy_context().run(isolated)


def _execute_graph(
    model: Any,
    evidence: dict,
    atr_summary: str,
    progress: GraphProgress,
    *,
    error_type: type[RuntimeError],
    missing_dependency_message: str,
) -> tuple[dict, tuple[str, ...]]:
    try:
        from tradingagents.dataflows.config import run_config
        from tradingagents.graph import analyst_execution, setup
        from tradingagents.graph.conditional_logic import ConditionalLogic
        from tradingagents.graph.propagation import Propagator
    except ModuleNotFoundError as error:
        raise error_type(missing_dependency_message) from error

    factories = _analyst_factories(evidence, atr_summary, error_type)
    analyst_factory_roles = {
        "create_market_analyst": "Market Analyst",
        "create_sentiment_analyst": "Sentiment Analyst",
        "create_news_analyst": "News Analyst",
        "create_fundamentals_analyst": "Fundamentals Analyst",
    }
    tracked_analysts = {
        name: progress.track(factory, analyst_factory_roles[name])
        for name, factory in factories.items()
    }
    specs = {key: replace(analyst_execution.ANALYST_NODE_SPECS[key], tools=()) for key in ANALYSTS}
    # Upstream resolves factories and tool specs during graph setup. Restore them
    # before executing the bound nodes so independent graphs can run concurrently.
    with GRAPH_SETUP_LOCK, ExitStack() as patches:
        for name, (title, _, _) in DEBATE_ROLES.items():
            tracked_factory = progress.track(getattr(setup, name), title)
            patches.enter_context(patch.object(setup, name, tracked_factory))
        for name, tracked_factory in tracked_analysts.items():
            patches.enter_context(patch.object(setup, name, tracked_factory))
        patches.enter_context(patch.dict(analyst_execution.ANALYST_NODE_SPECS, specs))
        loader = setup.GraphSetup(model, model, ConditionalLogic(1, 1), max_tool_rounds=0)
        workflow = loader.setup_graph(tuple(ANALYSTS)).compile()

    snapshot = evidence["snapshot"]
    zone = ZoneInfo("America/New_York" if snapshot["market"] == "US" else "Asia/Seoul")
    date = timestamp(snapshot["as_of"], "snapshot as_of").astimezone(zone).date()
    initial = Propagator().create_initial_state(
        snapshot["symbol"],
        date.isoformat(),
        instrument_context=(
            f"Instrument {snapshot['symbol']} in {snapshot['market']}. "
            f"Use only research evidence through {snapshot['as_of']}. "
            f"ATR evidence from the input snapshot: {atr_summary}"
        ),
    )
    state = dict(initial)
    visited = []
    with run_config({"output_language": "Korean"}):
        for update in workflow.stream(initial, stream_mode="updates"):
            for node, fields in update.items():
                if fields is not None:
                    state.update(fields)
                    visited.append(node)
    return state, tuple(visited)
