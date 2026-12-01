"""Run one evidence-driven, paired paper strategy review on a dated market session."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import math
import os
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from papertrade.api import ApiError, MarketClient
from papertrade.core import SafetyError, Settings
from papertrade.jsonio import atomic_json, read_json
from tools.paper_campaign.evidence import compact_rows
from tools.paper_campaign.schedule_paths import run_status_path
from tools.paper_market import KR
from tools.source_identity import command, file_digest, tree_digest
from tools.strategy_catalog import ENTRY_OPTIONS, REBOUND_NET_TARGET
from tools.strategy_review_handoff import (
    SLOT,
    account_decision,
    decide,  # noqa: F401 (public review API)
    load_next_plan,
    net_return,
    result_path_for,
    return_range,
    run_artifact,
    valuation_fields,
    write_handoff,
)

ROOT = Path(__file__).resolve().parents[1]


def next_market_session(
    day: str, calendar: dict[str, Any]
) -> tuple[str, datetime]:
    following = calendar["nextBusinessDay"]
    next_day = date.fromisoformat(following["date"]).isoformat()
    if next_day <= day:
        raise ValueError("The next business date must follow the comparison date")
    start, _ = KR.session({"today": following}, next_day)
    if datetime.now(UTC) >= start:
        raise ValueError("The next market session has already opened")
    return next_day, start


def review_loss(evidence: Path) -> dict[str, Any]:
    report = read_json(evidence)
    if report["strict_snapshot_attribution_reconciled"] is not True:
        raise ValueError("KR loss reconstruction did not reconcile")
    accounts = report["accounts"]["candidate"]
    alternatives = accounts["alternatives"]
    return {
        "day": "2026-11-09",
        "finding": "Rebound entries can spend more than the net proceeds at their target.",
        "original_mark_pnl": accounts["baseline_mark_pnl_krw"],
        "equal_allocation_mark_pnl": alternatives["allocation_frozen_equal"]["mark_pnl_krw"],
        "candidate_mark_pnl": alternatives["entry_rebound_net_target_equal"]["mark_pnl_krw"],
        "candidate_stale_marks": alternatives["entry_rebound_net_target_equal"][
            "stale_open_positions"
        ],
    }


def run_kr(output: Path, plan: dict[str, Any]) -> tuple[int, Path]:
    schedule = output / "schedule"
    pair = plan["strategies"]
    path = output / "campaign-plan.json"
    atomic_json(path, {
        "initial_slots": [{"id": "add-" + SLOT, "action": "add", "slot_id": SLOT, "spec": {
            "capital": plan["capital"], **pair,
        }}],
        "seeds": {},
    })
    result = subprocess.run([
        sys.executable, "-m", "tools.schedule_async_live_validation",
        "--output", str(schedule), "--market", "KR",
        "--start-at", plan["start"], "--end-at", plan["end"], "--capital", str(plan["capital"]),
        "--source-digest", plan["source_digest"], "--source-commit", plan["source_commit"],
        "--recover", "--dynamic-slots", "--campaign-plan", str(path),
    ], cwd=ROOT, check=False)
    status_path = schedule / "status.json"
    status = read_json(status_path) if status_path.is_file() else {}
    return result.returncode, run_status_path(schedule, status)


def evaluate(
    market: str, report: dict[str, Any], ok: bool
) -> dict[str, Any]:
    if market != "KR":
        raise ValueError("Paired review supports KR only")
    slots = report.get("shared_slots", [])
    pair = slots[0].get("comparison", {}).get("accounts", {}) if len(slots) == 1 else {}
    shared_input = pair.get("incumbent", {}).get("input_sha256")
    accounts = compact_rows(report, "KRW").get(SLOT, {})
    a, b = (accounts.get(key, {}) for key in ("incumbent", "candidate"))
    complete = (
        ok and report.get("state") == "complete"
        and report.get("shared_feed", {}).get("complete") is True
        and bool(shared_input) and shared_input == pair.get("candidate", {}).get("input_sha256")
        and a.get("initial_equity") == b.get("initial_equity")
        and all(row.get("comparison_eligible") is True for row in (a, b))
    )
    for role, row in (("incumbent", a), ("candidate", b)):
        row["input_sha256"] = pair.get(role, {}).get("input_sha256")
    traded = b.get("closed", 0) > 0
    a, b = dict(a), dict(b)
    for row in (a, b):
        row.update(valuation_fields(row))
    return {
        **account_decision(a, b, complete, traded),
        "return_basis": "Estimated liquidation after costs",
        "incumbent": a,
        "candidate": b,
    }


def verify_previous(
    path: Path, market: str, day: str, capital: float, evidence_digest: str
) -> tuple[dict[str, str], dict[str, Any]]:
    if market != "KR":
        raise ValueError("Paired review supports KR only")
    run = path.parent
    def verified_report(artifact: Path, digest: str | None, name: str) -> dict[str, Any]:
        contents = artifact.read_bytes()
        if hashlib.sha256(contents).hexdigest() != digest:
            raise ValueError(f"Missing or mismatched previous {name} digest")
        record = json.loads(contents)
        if not isinstance(record, dict):
            raise TypeError(f"Malformed previous {name}")
        return record

    previous = read_json(run_artifact(run, path))
    if previous["market"] != "KR":
        raise ValueError("Paired review supports KR only")
    prior_path = run_artifact(run, run / "plan.json")
    prior = verified_report(prior_path, previous.get("plan_sha256"), "plan")
    if (
        prior["market"] != market or previous["market"] != market
        or not prior["day"] == previous["day"] < day
        or prior["capital"] != capital or prior["evidence_sha256"] != evidence_digest
    ):
        raise ValueError("Previous decision does not match its frozen plan and evidence")
    result_path = result_path_for(run)
    report = verified_report(result_path, previous.get("result_sha256"), "result")
    if type(previous.get("runner_exit")) is not int:
        raise ValueError("Missing or malformed runner exit")
    result = evaluate(market, report, previous["runner_exit"] == 0)
    action = result["decision"]
    row = result["candidate"]
    qualified = (
        report.get("state") == "complete"
        and report.get("shared_feed", {}).get("complete") is True
        and row.get("comparison_eligible") is True
        and bool(row.get("input_sha256"))
        and row.get("initial_equity") == capital
        and not (row.get("closing_liquidation_range") or {}).get("ineligible_quote")
    )
    if action == "retest" and not qualified:
        raise ValueError("Candidate is inconsistent with the verified market plan")
    upper = net_return(row)
    if upper is None:
        interval = return_range(row)
        upper = interval[1] if interval else None
    if qualified and upper is not None and upper <= 0:
        raise ValueError("Verified candidate has no net profit under the recorded fill model")
    if previous["decision"] != action or action not in {"retest", "repair_evidence"}:
        raise ValueError(f"Verified decision does not allow this comparison: {action}")
    return {"path": str(path.resolve()), "sha256": file_digest(path)}, prior["strategies"]


def main(argv: list[str] | None = None) -> int:
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market", required=True, choices=("KR",))
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--capital", type=float)
    parser.add_argument(
        "--kr-incumbent-policy",
        choices=ENTRY_OPTIONS["policy"],
        help="Override the KR incumbent policy for a fresh comparison (default: rebound)",
    )
    parser.add_argument(
        "--kr-candidate-policy",
        choices=ENTRY_OPTIONS["policy"],
        help=(
            "Override the KR candidate policy for a fresh comparison "
            f"(default: {REBOUND_NET_TARGET})"
        ),
    )
    lineage = parser.add_mutually_exclusive_group()
    lineage.add_argument("--previous-decision", type=Path, help="Link a retest to a prior decision")
    lineage.add_argument("--next-plan", type=Path, help="Consume a frozen next-session plan")
    parser.add_argument("--handoff", action="store_true", help="Review and freeze the next session")
    args = parser.parse_args(argv)
    if (args.kr_incumbent_policy or args.kr_candidate_policy) and (
        args.next_plan is not None or args.previous_decision is not None
    ):
        parser.error(
            "--kr-incumbent-policy and --kr-candidate-policy apply only to a fresh KR comparison"
        )
    day = args.day.isoformat()
    default_capital = 1_000_000
    capital = args.capital if args.capital is not None else default_capital
    evidence = args.evidence
    next_plan = None
    next_plan_link = None
    if args.next_plan is not None:
        try:
            next_plan_path = args.next_plan.resolve()
            next_plan_digest = file_digest(next_plan_path)
            next_plan = load_next_plan(next_plan_path, args.market, day)
            if file_digest(next_plan_path) != next_plan_digest:
                raise ValueError("The frozen next-session plan changed while it was being read")
            next_plan_link = {"path": str(next_plan_path), "sha256": next_plan_digest}
            if args.capital is not None and next_plan["capital"] != args.capital:
                raise ValueError("Capital differs from the frozen next-session plan")
            capital = next_plan["capital"]
            review = next_plan["review"]
            if evidence is None:
                evidence = next_plan_path.with_name(review["path"])
            if file_digest(evidence) != review["sha256"]:
                raise ValueError("Review evidence differs from the frozen next-session plan")
        except (OSError, ValueError, TypeError, KeyError) as error:
            parser.error(f"Cannot use the next-session plan: {error}")
    if evidence is None:
        parser.error("--evidence is required without a next-session plan")
    if not math.isfinite(capital) or capital <= 0:
        parser.error("Capital must be positive and finite")
    previous_link = next_plan["previous_decision"] if next_plan is not None else None
    previous_strategies = None
    if args.previous_decision is not None:
        try:
            previous_link, previous_strategies = verify_previous(
                args.previous_decision, args.market, day, capital, file_digest(evidence)
            )
        except (
            OSError, ValueError, KeyError, TypeError, AttributeError, ArithmeticError, RuntimeError,
        ) as error:
            parser.error(f"Cannot use the previous decision: {error}")
    loss = review_loss(evidence) if next_plan is None else read_json(evidence)
    if day <= loss["day"]:
        message = "archived loss" if next_plan is None else "reviewed session"
        parser.error(f"The comparison day must follow the {message}")
    try:
        calendar = MarketClient(Settings.load(ROOT)).calendar(KR.code, day)
        start, end = KR.session(calendar, day)
        if next_plan is not None and (start, end) != (
            datetime.fromisoformat(next_plan["start"]), datetime.fromisoformat(next_plan["end"]),
        ):
            raise ValueError("Market window differs from the frozen next-session plan")
    except (ApiError, SafetyError, OSError, ValueError, TypeError, KeyError) as error:
        parser.error(f"Cannot establish the requested market window: {error}")
    if datetime.now(UTC) >= start:
        parser.error("The comparison must be frozen before the session opens")
    kr_incumbent = args.kr_incumbent_policy or "rebound"
    kr_candidate = args.kr_candidate_policy or REBOUND_NET_TARGET
    if next_plan is None and kr_incumbent == kr_candidate:
        parser.error("KR incumbent and candidate policies must differ")
    out = args.output.resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    with (out / "run.lock").open("x") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        strategies: dict[str, dict[str, Any]] = {
            name: {"policy": policy, "selection": "all", "allocation": "equal"}
            for name, policy in (("incumbent", kr_incumbent), ("candidate", kr_candidate))
        }
        if previous_strategies is not None:
            strategies = previous_strategies
        if next_plan is not None:
            strategies = next_plan["strategies"]
        plan = {
            "market": KR.code, "day": day, "start": start.isoformat(), "end": end.isoformat(),
            "capital": capital, "strategies": strategies, "loss_review": loss,
            "previous_decision": previous_link,
            "evidence": str(evidence.resolve()), "evidence_sha256": file_digest(evidence),
            "day_trader_source": None,
            "source_commit": command(["git", "rev-parse", "HEAD"], ROOT),
            "source_digest": tree_digest(ROOT),
            "decision_rule": "Only positive net liquidation returns with a completed candidate "
            "round trip qualify for an unseen retest. A single session cannot promote.",
        }
        if next_plan_link is not None:
            plan["next_plan"] = next_plan_link
        plan_path = out / "plan.json"
        atomic_json(plan_path, plan)
        atomic_json(out / "calendar.json", calendar)
        result_link: dict[str, Any] = {}
        try:
            exit_code, result_path = run_kr(out, plan)
            result_link["runner_exit"] = exit_code
            if result_path.is_file():
                result_link["result_path"] = str(result_path)
                try:
                    result_link["result_sha256"] = file_digest(result_path)
                except OSError as error:
                    raise ValueError(f"Could not hash terminal result: {error}") from error
            result = evaluate(
                args.market, read_json(result_path) if result_path.is_file() else {},
                exit_code == 0,
            )
        except (
            ApiError, SafetyError, OSError, ValueError, KeyError, TypeError, AttributeError,
            ArithmeticError, RuntimeError, subprocess.SubprocessError,
        ) as error:
            exit_code = 1
            result = {"decision": "repair_evidence", "reason": str(error)}
        atomic_json(out / "decision.json", {
            "market": KR.code, "day": day, "plan_sha256": file_digest(plan_path),
            **result_link, **result,
        })
        if args.handoff:
            try:
                next_day, next_start = next_market_session(day, calendar)
                executable = write_handoff(out, next_day, next_start)
                if not executable:
                    return exit_code or 1
            except (OSError, ValueError, TypeError, KeyError) as error:
                print(f"Cannot write the next-session handoff: {error}", file=sys.stderr)
                return 1
        return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
