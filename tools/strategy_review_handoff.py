"""Review a terminal paper comparison and freeze the next market-session plan."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import math
import os
import stat
import tempfile
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from shutil import copyfile
from typing import Any

from papertrade.jsonio import atomic_json, read_json
from tools.adaptive_journal import AdaptiveJournal, JournalError
from tools.paper_campaign.evidence import compact_rows
from tools.paper_campaign.schedule_paths import run_status_path
from tools.paper_market import KR
from tools.source_identity import file_digest

PAIRED_SESSION_HOLD = (
    "Paired sessions are on hold because the recorded wall-clock receipt delay "
    "does not prove elapsed time."
)

SLOT = "rebound-entry-cost"
ROLES = ("incumbent", "candidate")


def decide(
    incumbent: float | None, candidate: float | None, *, complete: bool, traded: bool,
    incumbent_range: tuple[float, float | None] | None = None,
    candidate_range: tuple[float, float | None] | None = None,
) -> dict[str, Any]:
    if not complete or candidate is None and candidate_range is None:
        return {"decision": "repair_evidence", "reason": "Incomplete or unmarkable comparison"}
    def bounds(
        point: float | None, interval: tuple[float, float | None] | None,
    ) -> tuple[float | None, float | None]:
        low, high = (point, point) if point is not None else interval or (None, None)
        if any(x is not None and not math.isfinite(x) for x in (low, high)):
            raise ValueError("Comparison must have finite returns")
        if low is not None and high is not None and low > high:
            raise ValueError("Invalid liquidation range")
        return low, high

    lo, hi = bounds(candidate, candidate_range)
    incumbent_low, incumbent_high = bounds(incumbent, incumbent_range)
    assert lo is not None
    if not traded:
        action, detail = "hold_for_new_hypothesis", "No completed candidate round trip."
    elif hi is not None and hi <= 0:
        action, detail = "revise", "No net profit under the recorded fill model."
    elif lo <= 0:
        action, detail = "hold_for_new_hypothesis", "The closing result is inconclusive."
    elif incumbent_low is None:
        action, detail = "hold_for_new_hypothesis", "No comparable incumbent value."
    else:
        action, detail = "retest", "Repeat the frozen pair on an unseen session."
    gap = candidate - incumbent if candidate is not None and incumbent is not None else None
    difference = [
        lo - incumbent_high if incumbent_high is not None else None,
        hi - incumbent_low if hi is not None and incumbent_low is not None else None,
    ]
    def display(value: float | None) -> str:
        return "unavailable" if value is None else f"{value:+.4f}"

    absolute = (
        f"{display(candidate)}%" if candidate is not None
        else f"range [{display(lo)}, {display(hi)}]%"
    )
    relative = (
        f"{display(gap)} pp" if gap is not None else
        f"range [{display(difference[0])}, {display(difference[1])}] pp"
        if incumbent_low is not None else "unavailable"
    )
    return {
        "decision": action, "reason": f"Candidate net return {absolute}. Gap {relative}. {detail}",
        "candidate_net_return_pct": candidate, "incumbent_net_return_pct": incumbent,
        "candidate_return_range_pct": candidate_range,
        "incumbent_return_range_pct": incumbent_range,
        "candidate_minus_incumbent_pct": gap,
        "candidate_minus_incumbent_range_pct": (
            difference if incumbent_low is not None and gap is None else None
        ),
    }


def return_range(row: dict[str, Any]) -> tuple[float, float | None] | None:
    interval = row.get("closing_liquidation_range") or {}
    seed = row.get("initial_equity")
    if interval.get("low") is None or seed is None or _money(seed) <= 0:
        return None
    start = _money(seed)
    low = float((_money(interval["low"]) - start) / start * 100)
    high = interval.get("high")
    upper = None if high is None else float((_money(high) - start) / start * 100)
    if not math.isfinite(low) or upper is not None and (not math.isfinite(upper) or low > upper):
        raise ValueError("Invalid liquidation return range")
    return low, upper


def account_decision(
    a: dict[str, Any], b: dict[str, Any], complete: bool, traded: bool
) -> dict[str, Any]:
    if not complete:
        return decide(None, None, complete=False, traded=traded)
    for row in (a, b):
        if (row.get("closing_liquidation_range") or {}).get("ineligible_quote"):
            return decide(None, None, complete=False, traded=traded)
    result = decide(
        net_return(a), net_return(b),
        complete=True, traded=traded,
        incumbent_range=return_range(a),
        candidate_range=return_range(b),
    )
    unavailable = (b.get("closing_liquidation_range") or {}).get("reason")
    if result["decision"] == "repair_evidence" and unavailable in {
        "net_proceeds_inverted", "point_outside_range",
    }:
        result.update(
            decision="hold_for_new_hypothesis",
            reason=f"Candidate closing range unavailable ({unavailable}). Gap unavailable.",
        )
    return result


def net_return(row: dict[str, Any]) -> float | None:
    if (row.get("closing_liquidation_range") or {}).get("point_eligible") is False:
        return None
    seed = row.get("initial_equity")
    equity = row.get("estimated_bid_liquidation_equity")
    if equity is None and row.get("open_positions") == 0:
        equity = row.get("equity")
    if equity is None or seed is None or _money(seed) <= 0:
        return None
    pnl = _money(equity) - _money(seed)
    return float(pnl / _money(seed) * 100)


def valuation_fields(account: dict[str, Any]) -> dict[str, Any]:
    point = net_return(account)
    interval = account.get("closing_liquidation_range") or {}
    if point is None:
        basis = "closing_range" if interval.get("low") is not None else "unavailable"
    elif account.get("estimated_bid_liquidation_equity") is not None:
        basis = "estimated_bid_liquidation_equity"
    else:
        basis = "flat_account_equity"
    positions = interval.get("positions")
    return {
        "net_return_pct": point,
        "valuation_basis": basis,
        "unfilled_closing_shares": (
            sum(row["unfilled"] for row in positions.values()) if positions is not None else None
        ),
    }


def fresh_slot(report: dict[str, Any], planned_end: object) -> dict[str, Any] | None:
    slots = report.get("shared_slots")
    if not isinstance(slots, list) or len(slots) != 1 or not isinstance(slots[0], dict):
        return None
    slot = slots[0]
    if slot.get("slot_id") != SLOT or "continued_from" in slot or "lineage" in slot:
        return None
    try:
        start = datetime.fromisoformat(slot["started_at"])
        end = datetime.fromisoformat(planned_end) if isinstance(planned_end, str) else None
        if end is None or start.utcoffset() is None or end.utcoffset() is None or start >= end:
            return None
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    return slot


def _decision_inputs(row: dict[str, Any]) -> tuple[Any, ...]:
    interval = row.get("closing_liquidation_range") or {}
    numbers = (
        row["closed_net_realized"], row.get("initial_equity"), row.get("equity"),
        row.get("estimated_bid_liquidation_equity"), row.get("open_positions"),
        row.get("closed", 0), interval.get("low"), interval.get("high"),
    )
    for value in numbers:
        if value is not None and (type(value) not in (float, int) or not math.isfinite(value)):
            raise ValueError("Invalid numeric comparison evidence")
    flags = (row.get("comparison_eligible"), interval.get("point_eligible"),
             interval.get("ineligible_quote"))
    if any(flag is not None and type(flag) is not bool for flag in flags):
        raise ValueError("Invalid comparison eligibility")
    return (*numbers, *flags, interval.get("reason"), row.get("input_sha256"))


def _verdict_account(role: str, details: Any) -> tuple[dict[str, Any], bool]:
    metrics: dict[str, Any] = {}
    if not isinstance(details, dict):
        return valuation_fields({}), False
    paper = details.get("paper")
    valid = paper is None or isinstance(paper, dict)
    paper = (paper or {}) if valid else {}
    raw = paper.get("account", {})
    if not isinstance(raw, dict):
        valid, raw = False, {}
    account = {**details, "paper": {**paper, "account": raw}}
    slot = {"slot_id": SLOT, "comparison": {"accounts": {role: account}}}
    try:
        metrics = compact_rows({"shared_slots": [slot]}, "KRW")[SLOT][role]
        for field in ("initial_equity", "equity", "bid_liquidation_equity_estimate_krw",
                      "closed_net_realized_krw"):
            value = raw.get(field)
            if value is not None and (type(value) not in (int, float) or not math.isfinite(value)):
                valid = False
        interval = raw.get("closing_liquidation_range")
        valid = valid and (interval is None or isinstance(interval, dict))
        _decision_inputs(metrics)
        return_range(metrics)
        valid = valid and all(raw.get(key) is not None for key in (
            "initial_equity", "equity", "closed", "open_positions", "closed_net_realized_krw",
        ))
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError):
        valid = False
    try:
        metrics.update(valuation_fields(metrics))
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError):
        metrics.update(valuation_fields({}))
        valid = False
    return metrics, valid


def evaluate(
    market: str, report: dict[str, Any], ok: bool, planned_end: object
) -> dict[str, Any]:
    if market != "KR":
        raise ValueError("Paired review supports KR only")
    slot = fresh_slot(report, planned_end)
    rows = report.get("shared_slots")
    rows = rows if isinstance(rows, list) else []
    selected = next((row for row in reversed(rows)
                     if isinstance(row, dict) and row.get("slot_id") == SLOT), {})
    sole = len(rows) == 1
    source = rows[0] if sole and isinstance(rows[0], dict) else selected
    comparison = source.get("comparison")
    pair = comparison.get("accounts") if isinstance(comparison, dict) else None
    pair = pair if isinstance(pair, dict) else {}
    accounts = []
    for role in ROLES:
        details = pair.get(role)
        metrics, valid = _verdict_account(role, details if selected else None)
        metrics["input_sha256"] = (
            details.get("input_sha256") if sole and isinstance(details, dict) else None
        )
        accounts.append((metrics, valid))
    (a, valid_a), (b, valid_b) = accounts
    feed = report.get("shared_feed")
    complete = (
        slot is not None and ok and valid_a and valid_b and report.get("state") == "complete"
        and isinstance(feed, dict) and feed.get("complete") is True
        and bool(a["input_sha256"]) and a["input_sha256"] == b["input_sha256"]
        and a.get("initial_equity") == b.get("initial_equity")
        and all(row.get("comparison_eligible") is True for row in (a, b))
    )
    traded = complete and b.get("closed", 0) > 0
    return {
        **account_decision(a, b, complete, traded),
        "return_basis": "Estimated liquidation after costs",
        "incumbent": a,
        "candidate": b,
    }


def _artifact(path: Path, root: Path) -> dict[str, str]:
    return {"path": str(path.resolve().relative_to(root.resolve())), "sha256": file_digest(path)}


def run_artifact(run: Path, path: Path) -> Path:
    resolved = path.resolve(strict=True)
    if not resolved.is_relative_to(run.resolve()) or not resolved.is_file():
        raise ValueError(f"Expected a regular artifact inside the run: {path.name}")
    return resolved


class UnexpectedResultPath(ValueError):
    pass


def result_path_for(run: Path) -> Path:
    schedule = run / "schedule"
    status = read_json(run_artifact(run, schedule / "status.json"))
    restarts = status.get("restarts")
    if not isinstance(restarts, list) or not all(isinstance(row, dict) for row in restarts):
        raise TypeError("Missing or malformed schedule restart history")
    path = run_status_path(schedule, status)
    if run.resolve() / path.relative_to(run) != path.resolve():
        raise UnexpectedResultPath("Expected a regular result inside the run")
    return run_artifact(run, path)


def _money(value: Any) -> Decimal:
    number = Decimal(str(value))
    if not number.is_finite():
        raise ValueError("Invalid realized or marked amount")
    return number


def _kr_review(
    report: dict[str, Any], journal_path: Path
) -> tuple[dict[str, Any], list[str], bool]:
    accounts = compact_rows(report, "KRW").get(SLOT, {})
    slot: dict[str, Any] = next(
        (row for row in report.get("shared_slots", []) if row["slot_id"] == SLOT), {}
    )
    details = slot.get("comparison", {}).get("accounts", {})
    bases: list[Any] = []
    for detail in details.values():
        paper = detail.get("paper") or {}
        account = paper.get("account", {})
        positions = paper.get("positions", {}).values()
        reported = [row["mark_basis"] for row in positions if "mark_basis" in row]
        bases.extend(reported)
        if "mark_basis" in account and not (
            reported and account["mark_basis"] == "per_position"
        ):
            bases.append(account["mark_basis"])
    if any(basis not in ("midpoint", "book_midpoint_not_liquidated", "best_bid") for basis in bases):
        description = "The terminal mark has an unrecognized basis and is recorded separately"
    elif "best_bid" in bases:
        mixed = any(basis != "best_bid" for basis in bases)
        label = "midpoints and best bids" if mixed else "best bids"
        description = f"Terminal marks use {label} and are recorded separately"
    else:
        description = "The terminal midpoint mark is recorded separately"
    limitations = [
        (
            f"{description} from the decision return. Bid liquidation equity is an estimate. "
            "The comparison records paper fills."
        )
    ]
    for name, metrics in accounts.items():
        row = details[name]
        paper = row.get("paper") or {}
        metrics.update(
            {
                "input_sha256": row.get("input_sha256"),
                "mark_basis": paper.get("account", {}).get("mark_basis"),
                "positions": paper.get("positions", {}),
                "fill_outcomes": [
                    outcome
                    for outcome in paper.get("outcomes", ())
                    if outcome.get("status") in ("filled", "partial")
                ],
                "net_target_blocked_entries": paper.get("net_target_blocked_entries", []),
                "spread_guard_counts": paper.get("spread_guard_counts", {}),
                "exit_reason_counts": paper.get("exit_reason_counts", {}),
                "realized_fills": [],
            }
        )
    chain = report.get("journal", {}).get("chain_sha256")
    if not chain or not journal_path.is_file():
        limitations.append("Per-fill realized amounts are unavailable from the KR journal.")
        return accounts, limitations, False
    with AdaptiveJournal.read_completed(journal_path, chain) as journal:
        if journal.evidence() != report["journal"]:
            raise ValueError("KR journal does not match the terminal account metrics")
        for event in journal.events():
            attached = event.get("outputs", {}).get(SLOT, {}).get("account_results", {})
            final = event.get("account_results", {}).get(SLOT, {})
            for name, metrics in accounts.items():
                cut = attached.get(name) or final.get(name) or {}
                for trade in cut.get("trades", ()):
                    if trade.get("realized_pnl") is not None:
                        metrics["realized_fills"].append({"event": event["index"], **trade})
    for metrics in accounts.values():
        fills = metrics["realized_fills"]
        total = metrics.get("closed_net_realized")
        if total is None or not math.isclose(
            sum(fill["realized_pnl"] for fill in fills), total, abs_tol=1e-7
        ):
            limitations.append(
                "The KR journal's available fill details do not cover all realized P&L."
            )
            return accounts, limitations, False
    return accounts, limitations, True


def _recommend(
    review: dict[str, Any], complete: bool
) -> tuple[str, str]:
    if not complete:
        return "repair_evidence", "Repair the incomplete or unmarkable paired comparison."
    accounts = review["accounts"]
    result = account_decision(
        accounts.get("incumbent", {}), accounts.get("candidate", {}), complete,
        accounts.get("candidate", {}).get("closed", 0) > 0,
    )
    return result["decision"], result["reason"]


def _review(run: Path, plan: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    market = plan["market"]
    review: dict[str, Any] = {
        "market": market,
        "day": plan["day"],
        "accounts": {},
        "previous_artifacts": {},
        "saved_decision": None,
        "candidate_minus_incumbent_pct": None,
        "supported_threshold_observations": [],
        "quality": "incomplete",
        "limitations": [],
    }
    artifacts = review["previous_artifacts"]
    try:
        decision_path = run / "decision.json"
        plan_path = run / "plan.json"
        artifacts["plan"] = _artifact(plan_path, run)
        artifacts["calendar"] = _artifact(run / "calendar.json", run)
        artifacts["decision"] = _artifact(decision_path, run)
        decision = json.loads(_verified_bytes(decision_path, artifacts["decision"]["sha256"]))
        if json.loads(_verified_bytes(plan_path, artifacts["plan"]["sha256"])) != plan:
            raise RuntimeError("Frozen plan changed during review")
        review["saved_decision"] = decision.get("decision")
        if decision["plan_sha256"] != artifacts["plan"]["sha256"] or (
            decision["market"],
            decision["day"],
        ) != (market, plan["day"]):
            raise ValueError("Terminal decision does not match its frozen market plan")
        result_path = result_path_for(run)
        artifacts["result"] = _artifact(result_path, run)
        if decision["result_sha256"] != artifacts["result"]["sha256"]:
            raise ValueError("Terminal result digest does not match its decision")
        try:
            verified = _verified_bytes(result_path, decision["result_sha256"])
        except (OSError, ValueError) as error:
            raise RuntimeError("Terminal result changed during verification") from error
        report = json.loads(verified)
        review["terminal_state"] = report["state"]
        journal = run / "schedule" / "journal.sqlite3"
        if journal.is_file():
            artifacts["journal"] = _artifact(journal, run)
        if fresh_slot(report, plan.get("end")) is None:
            return review, False
        accounts, limitations, journal_complete = _kr_review(report, journal)
        review.update(accounts=accounts, limitations=limitations)
        a, b = (accounts[role] for role in ROLES)
        complete = (
            journal_complete
            and report.get("state") == "complete"
            and report["shared_feed"]["complete"] is True
            and a["initial_equity"] == b["initial_equity"] == plan["capital"]
            and bool(a["input_sha256"])
            and a["input_sha256"] == b["input_sha256"]
            and a["comparison_eligible"]
            and b["comparison_eligible"]
        )
        for row in (a, b):
            row.update(valuation_fields(row))
        review["return_basis"] = "Estimated liquidation after costs"
        complete = (
            complete
            and type(decision["runner_exit"]) is int and decision["runner_exit"] == 0
        )
        if complete:
            verdict = account_decision(
                a, b, complete, b["closed"] > 0
            )
            review.update(verdict)
            complete = verdict["decision"] != "repair_evidence"
            if complete and verdict["decision"] == "retest":
                complete = evaluate(market, report, True, plan.get("end"))["decision"] == "retest"
            if complete:
                review["quality"] = "qualified"
        return review, complete
    except UnexpectedResultPath:
        raise
    except (OSError, ValueError, TypeError, KeyError, AttributeError, JournalError, InvalidOperation) as error:
        review["limitations"].append(str(error))
        return review, False


def _phase(output: Path, phase: str) -> None:
    path = output / "lifecycle.json"
    state = read_json(path) if path.is_file() else {}
    at = datetime.now(UTC).isoformat()
    state.setdefault("phases", {})[phase] = at
    state.update(phase=phase, updated_at=at)
    atomic_json(path, state)


def _next_window(
    run: Path, plan: dict[str, Any], next_day: str, calendar: dict[str, Any] | None
) -> tuple[datetime, datetime, dict[str, Any]]:
    if plan["market"] != "KR":
        raise ValueError("Paired review supports KR only")
    market = KR
    prior_calendar = read_json(run / "calendar.json")
    next_business_day = prior_calendar["nextBusinessDay"]
    if (
        plan["day"] != prior_calendar["today"]["date"]
        or date.fromisoformat(next_day) <= date.fromisoformat(plan["day"])
        or next_business_day["date"] != next_day
    ):
        raise ValueError("Next date does not match the prior market calendar's next business day")
    selected = calendar if calendar is not None else {"today": next_business_day}
    start, end = market.session(selected, next_day)
    return start, end, selected


def write_handoff(
    run: Path,
    next_day: str,
    next_start: datetime,
    *,
    output_dir: Path | None = None,
    calendar: dict[str, Any] | None = None,
) -> bool:
    """Write the post-session review and return whether the frozen plan can run."""
    plan = read_json(run / "plan.json")
    if plan["market"] != "KR":
        raise ValueError("Paired review supports KR only")
    output = run if output_dir is None else output_dir
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (output / "handoff.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if read_json(run / "plan.json") != plan:
            raise ValueError("Previous plan changed before the handoff lock was acquired")
        next_path = output / "next_plan.json"
        if next_path.exists():
            existing = read_json(next_path)
            if (
                existing["day"] != next_day
                or existing["market"] != plan["market"]
                or datetime.fromisoformat(existing["start"]) != next_start
                or existing["previous_plan"]["sha256"] != file_digest(run / "plan.json")
            ):
                raise ValueError("Next-session plan already frozen for different inputs")
            if existing["executable"] is True:
                if PAIRED_SESSION_HOLD:
                    _phase(output, "blocked")
                load_next_plan(next_path, plan["market"], next_day)
                _phase(output, "next_plan_ready")
                return True
            _phase(output, "blocked")
            return False
        _phase(output, "reviewing")
        review, complete = _review(run, plan)
        _phase(output, "reconsidering")
        end = None
        calendar_link = None
        try:
            expected_start, end, selected_calendar = _next_window(run, plan, next_day, calendar)
            if expected_start != next_start:
                raise ValueError("Next-session opening differs from the market calendar")
            calendar_path = output / "next-calendar.json"
            atomic_json(calendar_path, selected_calendar)
            calendar_link = _artifact(calendar_path, output)
        except (OSError, ValueError, KeyError, TypeError) as error:
            review["limitations"].append(str(error))
            complete = False
        strategies = plan["strategies"].copy()
        action, reason = _recommend(review, complete)
        saved = review["saved_decision"]
        review["recomputed_decision"] = action
        if saved != action:
            reason = (
                f"Saved decision {saved!r} differs from recomputed decision {action!r}. "
                f"Human review required. {reason}"
            )
            if saved not in ("retest", "revise", "hold_for_new_hypothesis") or not complete:
                action = "repair_evidence"
            elif saved != "retest" and action != "repair_evidence":
                action = "hold_for_new_hypothesis"
        if calendar_link is not None and datetime.now(UTC) >= next_start:
            elapsed = "The next verified market session has already opened."
            review["limitations"].append(elapsed)
            if action == "retest":
                review.update(reviewed_action=action, reviewed_reason=reason)
                action, reason = "hold_elapsed", elapsed
        if action == "retest" and PAIRED_SESSION_HOLD:
            review.update(reviewed_action=action, reviewed_reason=reason)
            action, reason = "hold_paired_sessions", PAIRED_SESSION_HOLD
        executable = action == "retest"
        review.update(action=action, reason=reason, executable=executable)
        review_path = output / "review.json"
        atomic_json(review_path, review)
        for name in ("plan", "decision"):
            original = run / f"{name}.json"
            if original.is_file():
                archive = output / f"prior-{name}.json"
                copyfile(original, archive)
                observed = review["previous_artifacts"].get(name)
                if observed and file_digest(archive) != observed["sha256"]:
                    raise ValueError(f"Prior {name} changed during review")
        prior_result = None
        if result_link := review["previous_artifacts"].get("result"):
            source = result_path_for(run)
            digest = result_link["sha256"]
            saved = read_json(output / "prior-decision.json")
            if source.stat().st_uid != os.geteuid():
                raise ValueError("Cannot preserve result ownership")
            if saved.get("result_sha256") != digest or _artifact(source, run) != result_link:
                raise ValueError("Terminal result changed during review")
            raw = _verified_bytes(source, digest)
            target = output / "prior-result.json"
            if target.is_symlink():
                raise ValueError("Unexpected prior-result.json symlink")
            fd, tmp = tempfile.mkstemp(dir=output, prefix=".prior-result-")
            try:
                with os.fdopen(fd, "wb") as stream:
                    os.fchmod(stream.fileno(), source.stat().st_mode & 0o600)
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                if result_path_for(run) != source or file_digest(source) != digest:
                    raise ValueError("Terminal result changed during copy")
                os.replace(tmp, target)
            finally:
                Path(tmp).unlink(missing_ok=True)
            _verified_bytes(target, digest)
            prior_result = {"path": target.name, "sha256": digest}
        prior_decision = output / "prior-decision.json"
        atomic_json(
            next_path,
            {
                "market": plan["market"],
                "day": next_day,
                "start": next_start.isoformat(),
                "end": end.isoformat() if end else None,
                "action": action,
                "reason": reason,
                "executable": executable,
                "capital": plan["capital"],
                "strategies": strategies,
                "evidence": plan["evidence"],
                "evidence_sha256": plan["evidence_sha256"],
                "previous_day": plan["day"],
                "previous_result": prior_result,
                "previous_plan": _artifact(output / "prior-plan.json", output),
                "previous_decision": _artifact(prior_decision, output)
                if prior_decision.is_file()
                else None,
                "review": _artifact(review_path, output),
                "calendar": calendar_link,
                "previous_artifacts": review["previous_artifacts"],
            },
        )
        _phase(output, "next_plan_ready" if executable else "blocked")
        return executable


def _verified_bytes(path: Path, digest: object) -> bytes:
    if path.is_symlink():
        raise ValueError(f"Unexpected symlink: {path.name}")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError(f"Expected a regular artifact: {path.name}")
        data = stream.read()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f"Frozen next-session plan does not match {path.name}")
    return data


def _linked(path: Path, link: Any, name: str) -> dict[str, Any]:
    if not isinstance(link, dict) or link.get("path") != name:
        raise ValueError(f"Missing or unexpected artifact path for {name}")
    value = json.loads(_verified_bytes(path.with_name(name), link.get("sha256")))
    if not isinstance(value, dict):
        raise TypeError(f"Expected JSON object: {name}")
    return value


def load_next_plan(path: Path, market: str, day: str) -> dict[str, Any]:
    plan = read_json(path)
    if market != "KR" or plan["market"] != "KR":
        raise ValueError("Paired review supports KR only")
    if (plan["market"], plan["day"]) != (market, day) or plan["executable"] is not True:
        raise ValueError("Next-session plan is blocked or intended for another market/date")
    if PAIRED_SESSION_HOLD:
        raise ValueError(PAIRED_SESSION_HOLD)
    if plan["action"] != "retest":
        raise ValueError("Next-session plan requires a profitable candidate retest")
    report = _linked(path, plan.get("previous_result"), "prior-result.json")
    prior = _linked(path, plan["previous_plan"], "prior-plan.json")
    decision = _linked(path, plan["previous_decision"], "prior-decision.json")
    review = _linked(path, plan["review"], "review.json")
    calendar = _linked(path, plan["calendar"], "next-calendar.json")
    if decision.get("decision") != "retest":
        raise ValueError("Stale executable plan: the saved decision must be retest")
    if (
        not plan["previous_day"] == prior["day"] == decision["day"] == review["day"] < day
        or not prior["market"] == decision["market"] == review["market"] == market
        or plan["capital"] != prior["capital"]
        or plan["evidence_sha256"] != prior["evidence_sha256"]
        or plan["evidence"] != prior["evidence"]
        or decision["plan_sha256"] != plan["previous_plan"]["sha256"]
        or decision["result_sha256"] != plan["previous_result"]["sha256"]
        or decision["result_sha256"] != plan["previous_artifacts"]["result"]["sha256"]
        or plan["previous_decision"]["sha256"] != plan["previous_artifacts"]["decision"]["sha256"]
        or plan["previous_artifacts"] != review["previous_artifacts"]
        or type(decision.get("runner_exit")) is not int or decision["runner_exit"] != 0
        or review["quality"] != "qualified"
        or review["executable"] is not True
        or review["action"] != plan["action"]
    ):
        raise ValueError("Next-session plan does not reconcile with its evidence")
    recomputed = evaluate(market, report, True, prior.get("end"))
    if recomputed["decision"] != "retest" or review.get("recomputed_decision") != "retest":
        raise ValueError("Stale executable plan: copied result must qualify for retest")
    if any(recomputed[role]["initial_equity"] != prior["capital"] for role in ROLES):
        raise ValueError("Copied result capital differs from the frozen plan")
    strategies = prior["strategies"].copy()
    action, _ = _recommend(review, True)
    if action != "retest":
        raise ValueError(f"Stale executable plan: the net liquidation rule requires {action}")
    for role in ROLES:
        if _decision_inputs(review["accounts"][role]) != _decision_inputs(recomputed[role]):
            raise ValueError("Review account differs from the copied result")
    if plan["strategies"] != strategies:
        raise ValueError("Next-session strategy settings do not match the reviewed decision")
    start, end = (datetime.fromisoformat(plan[field]) for field in ("start", "end"))
    venue = KR
    if (start, end) != venue.session(calendar, day):
        raise ValueError("Next-session plan has an invalid market window")
    plan["previous_decision"]["path"] = str(path.with_name("prior-decision.json").resolve())
    return plan


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument(
        "--calendar", type=Path, required=True, help="Recorded next-session calendar"
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        plan = read_json(args.run / "plan.json")
        calendar = read_json(args.calendar)
        day = calendar["today"]["date"]
        start, _, _ = _next_window(args.run, plan, day, calendar)
        executable = write_handoff(args.run, day, start, output_dir=args.output, calendar=calendar)
    except (OSError, ValueError, TypeError, KeyError) as error:
        parser.error(str(error))
    print(args.output / "next_plan.json")
    return 0 if executable else 1


if __name__ == "__main__":
    raise SystemExit(main())
