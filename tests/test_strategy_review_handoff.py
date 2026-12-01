import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

from papertrade.jsonio import atomic_json, read_json
from tools.adaptive_journal import AdaptiveJournal
from tools.source_identity import file_digest
from tools.strategy_review_cycle import verify_previous
from tools.strategy_review_handoff import SLOT, _kr_review, load_next_plan, write_handoff

DAY = datetime.now(UTC).date().isoformat()
NEXT_DAY = (datetime.now(UTC).date() + timedelta(days=2)).isoformat()


class StrategyReviewHandoffTest(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.prior = Path(temp.name) / "run"
        self.output = Path(temp.name) / "handoff"

    def test_terminal_mark_wording_uses_reported_bases(self) -> None:
        for left, right, label in (
            (["best_bid"], ["best_bid"], "use best bids"),
            (["midpoint", "best_bid"], ["midpoint"], "use midpoints and best bids"),
            (["midpoint"], ["best_bid"], "use midpoints and best bids"),
            ([None], ["best_bid"], "unrecognized basis"),
            ([{}], ["midpoint"], "unrecognized basis"),
        ):
            with self.subTest(left=left, right=right):
                accounts = {
                    name: {"paper": {
                        "account": {"mark_basis": "per_position"},
                        "positions": {str(i): {"mark_basis": v} for i, v in enumerate(bases)},
                    }}
                    for name, bases in (("incumbent", left), ("candidate", right))
                }
                report = {"shared_slots": [{"slot_id": SLOT, "comparison": {"accounts": accounts}}]}
                _, limitations, _ = _kr_review(report, self.prior / "missing")
                self.assertIn(label, limitations[0])

    def make_plan(self, market: str, strategies: dict[str, Any], capital: int) -> datetime:
        atomic_json(
            self.prior / "plan.json",
            {
                "day": DAY,
                "market": market,
                "strategies": strategies,
                "capital": capital,
                "evidence": "/old/archived-loss.json",
                "evidence_sha256": "a" * 64,
            },
        )
        session = {
            "startTime": f"{NEXT_DAY}T09:00:00+09:00",
            "singlePriceAuctionStartTime": f"{NEXT_DAY}T15:20:00+09:00",
            "endTime": f"{NEXT_DAY}T15:30:00+09:00",
        }
        row = {"integrated": {"regularMarket": session}}
        start = session["startTime"]
        atomic_json(
            self.prior / "calendar.json",
            {
                "today": {"date": DAY},
                "nextBusinessDay": {"date": NEXT_DAY, **row},
            },
        )
        return datetime.fromisoformat(start)

    def close(self, market: str, result: Path, action: str) -> None:
        atomic_json(
            self.prior / "decision.json",
            {
                "day": DAY,
                "market": market,
                "plan_sha256": file_digest(self.prior / "plan.json"),
                "runner_exit": 0,
                "decision": action,
                "result_path": f"/old/host/{result.name}",
                "result_sha256": file_digest(result),
            },
        )

    def make_kr(
        self,
        *,
        pnl: int = 2,
        closed: int = 1,
        eligible: bool = True,
        missing_journal: bool = False,
        mismatched_realized: bool = False,
    ) -> datetime:
        start = self.make_plan(
            "KR",
            {
                role: {"policy": policy, "selection": "all", "allocation": "equal"}
                for role, policy in (("incumbent", "rebound"), ("candidate", "rebound_net_target"))
            },
            1000000,
        )
        accounts = {}
        for role, change in (("incumbent", 0), ("candidate", pnl)):
            accounts[role] = {
                "input_sha256": "same",
                "paper": {
                    "account": {
                        "initial_equity": 1000000,
                        "equity": 1000000 + change,
                        "return_pct": change / 10000,
                        "closed_net_realized_krw": (
                            change + int(mismatched_realized) if closed else 0
                        ),
                        "closed": closed,
                        "open_positions": 0,
                        "comparison_eligible": eligible,
                        "mark_basis": "book_midpoint_not_liquidated",
                    },
                    "outcomes": [{"intent_id": "1", "status": "filled", "symbol_id": 10}],
                },
            }
        path = self.prior / "schedule" / "attempts" / "2" / "run" / "status.json"
        atomic_json(self.prior / "schedule" / "status.json", {"restarts": [{}]})
        journal_path = self.prior / "schedule" / "journal.sqlite3"
        with AdaptiveJournal.open(
            journal_path, {"experiment": "shared_feed_slots"}, resume=False
        ) as journal:
            if closed:
                journal.append(
                    {
                        "outputs": {
                            "rebound-entry-cost": {
                                "account_results": {
                                    "incumbent": {"trades": [{"realized_pnl": 0}]},
                                    "candidate": {"trades": [{"realized_pnl": pnl}]},
                                }
                            }
                        },
                    }
                )
            evidence = journal.evidence()
            journal.complete()
        if missing_journal:
            journal_path.unlink()
        atomic_json(
            path,
            {
                "state": "complete",
                "journal": evidence,
                "shared_feed": {"complete": True},
                "shared_slots": [
                    {"slot_id": "rebound-entry-cost", "comparison": {"accounts": accounts}}
                ],
            },
        )
        self.close("KR", path, "retest" if pnl >= 0 else "revise")
        return start

    def test_kr_docker_cycle_locks_and_preserves_a_blocked_predecessor(self) -> None:
        import fcntl
        import sqlite3
        from contextlib import closing

        from tools import docker_strategy_cycle

        self.make_kr(pnl=-5)
        self.output.mkdir()
        # The read-only Docker predecessor is a checkpointed, portable database copy.
        with closing(sqlite3.connect(self.prior / "schedule/journal.sqlite3")) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode=DELETE").fetchone(), ("delete",))
        original = {p: file_digest(p) for p in self.prior.rglob("*") if p.is_file()}
        argv = ["cycle", "--market", "KR", "--prior", str(self.prior), "--output", str(self.output)]
        with (
            patch("sys.argv", argv),
            patch.object(docker_strategy_cycle, "run_comparison") as launch,
            patch("os.umask"),
        ):
            with (self.output / "KR.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.assertEqual(docker_strategy_cycle.main(), 2)
            self.assertEqual(docker_strategy_cycle.main(), 1)
            launch.assert_not_called()
        status = read_json(self.output / "KR-lifecycle.json")
        self.assertEqual((status["market"], status["day"], status["phase"]), ("KR", DAY, "blocked"))
        handoff = self.output / "handoffs" / DAY / "KR" / "next_plan.json"
        self.assertFalse(read_json(handoff)["executable"])
        self.assertEqual(original, {p: file_digest(p) for p in self.prior.rglob("*") if p.is_file()})

    def test_kr_retest_is_portable_and_retains_mark_limitations(self) -> None:
        when = self.make_kr()
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        path = self.output / "next_plan.json"
        result = load_next_plan(path, "KR", NEXT_DAY)
        self.assertEqual(result["strategies"], read_json(self.prior / "plan.json")["strategies"])
        self.assertEqual(result["end"], f"{NEXT_DAY}T15:20:00+09:00")
        review = read_json(self.output / "review.json")
        self.assertEqual(review["accounts"]["candidate"]["fill_outcomes"][0]["symbol_id"], 10)
        self.assertIn("midpoint", review["limitations"][0])
        self.assertFalse((self.prior / "next_plan.json").exists())
        atomic_json(self.output / "prior-decision.json", {"tampered": True})
        with self.assertRaisesRegex(ValueError, "prior-decision.json"):
            load_next_plan(path, "KR", NEXT_DAY)

    def test_kr_loss_requires_revision(self) -> None:
        when = self.make_kr(pnl=-5)
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when))
        self.assertEqual(
            read_json(self.prior / "next_plan.json")["action"], "revise"
        )

    def test_kr_zero_closed_trades_requires_human_review(self) -> None:
        when = self.make_kr(closed=0)
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when))
        plan = read_json(self.prior / "next_plan.json")
        self.assertEqual(plan["action"], "hold_for_new_hypothesis")
        self.assertIn("No completed candidate round trip", plan["reason"])

    def test_old_executable_losing_handoff_is_refused(self) -> None:
        when = self.make_kr(pnl=-5)
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when))
        path = self.prior / "next_plan.json"
        plan = read_json(path)
        review_path = self.prior / "review.json"
        review = read_json(review_path)
        review.update(action="retest", executable=True)
        atomic_json(review_path, review)
        plan.update(action="retest", executable=True)
        plan["review"]["sha256"] = file_digest(review_path)
        atomic_json(path, plan)
        with self.assertRaisesRegex(ValueError, "Stale executable plan"):
            load_next_plan(path, "KR", NEXT_DAY)

    def test_saved_and_recomputed_verdict_matrix(self) -> None:
        decisions = ("retest", "revise", "hold_for_new_hypothesis", "repair_evidence")
        root = self.prior.parent
        for recomputed in decisions:
            for saved in (*decisions, None, "unknown"):
                with self.subTest(saved=saved, recomputed=recomputed):
                    case = root / f"{saved}-{recomputed}"
                    self.prior, self.output = case / "run", case / "handoff"
                    when = self.make_kr(
                        pnl=-5 if recomputed == "revise" else 5,
                        closed=int(recomputed != "hold_for_new_hypothesis"),
                    )
                    if recomputed == "repair_evidence":
                        report_path = self.prior / "schedule/attempts/2/run/status.json"
                        report = read_json(report_path)
                        pair = report["shared_slots"][0]["comparison"]["accounts"]
                        pair["candidate"]["paper"]["account"]["open_positions"] = 1
                        atomic_json(report_path, report)
                        self.close("KR", report_path, recomputed)
                    decision_path = self.prior / "decision.json"
                    decision = read_json(decision_path)
                    if saved is None:
                        del decision["decision"]
                    else:
                        decision["decision"] = saved
                    atomic_json(decision_path, decision)
                    prior = {
                        path: file_digest(path) for path in self.prior.rglob("*") if path.is_file()
                    }
                    allowed = saved == recomputed == "retest"
                    self.assertEqual(
                        write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output), allowed
                    )
                    plan_path = self.output / "next_plan.json"
                    review_path = self.output / "review.json"
                    plan, review = read_json(plan_path), read_json(review_path)
                    self.assertEqual(review["saved_decision"], saved)
                    self.assertEqual(review["recomputed_decision"], recomputed)
                    self.assertEqual(review["executable"], allowed)
                    if saved == recomputed or saved == "retest" or recomputed == "repair_evidence":
                        self.assertEqual(review["action"], recomputed)
                    elif saved in (None, "unknown", "repair_evidence"):
                        self.assertEqual(review["action"], "repair_evidence")
                    else:
                        self.assertEqual(review["action"], "hold_for_new_hypothesis")
                    if saved != recomputed:
                        self.assertIn("Human review required", review["reason"])
                    if allowed:
                        load_next_plan(plan_path, "KR", NEXT_DAY)
                    else:
                        with self.assertRaisesRegex(ValueError, "blocked"):
                            load_next_plan(plan_path, "KR", NEXT_DAY)
                        # Simulate an older executable handoff with consistent artifact digests.
                        review.pop("saved_decision")
                        review.pop("recomputed_decision")
                        review.update(action="retest", executable=True, quality="qualified")
                        atomic_json(review_path, review)
                        plan.update(action="retest", executable=True)
                        plan["review"]["sha256"] = file_digest(review_path)
                        atomic_json(plan_path, plan)
                        with self.assertRaisesRegex(ValueError, "Stale executable plan"):
                            load_next_plan(plan_path, "KR", NEXT_DAY)
                    self.assertEqual(prior, {path: file_digest(path) for path in prior})

    def verify_link(self) -> None:
        verify_previous(
            self.prior / "decision.json", "KR", NEXT_DAY,
            1_000_000, "a" * 64,
        )

    def test_linked_kr_repair_rechecks_candidate_of_an_incomplete_pair(self) -> None:
        self.make_kr(pnl=-5)
        path = self.prior / "schedule/attempts/2/run/status.json"
        report = read_json(path)
        rows = report["shared_slots"][0]["comparison"]["accounts"]
        rows["incumbent"]["input_sha256"] = "different"
        atomic_json(path, report)
        self.close("KR", path, "repair_evidence")
        with self.assertRaisesRegex(ValueError, "no net profit"):
            self.verify_link()
        rows["candidate"]["paper"]["account"]["comparison_eligible"] = False
        atomic_json(path, report)
        self.close("KR", path, "repair_evidence")
        self.verify_link()
        report["state"] = "failed"
        rows["candidate"]["paper"]["account"]["comparison_eligible"] = True
        atomic_json(path, report)
        self.close("KR", path, "repair_evidence")
        self.verify_link()
        decision_path = self.prior / "decision.json"
        decision = read_json(decision_path)
        decision.update(decision="retest", candidate_net_return_pct=10)
        atomic_json(decision_path, decision)
        with self.assertRaisesRegex(ValueError, "does not allow"):
            self.verify_link()

    def test_previous_decision_cannot_escape_or_substitute_linked_files(self) -> None:
        self.make_kr()
        result = self.prior / "schedule/attempts/2/run/status.json"
        self.verify_link()
        decision_path = self.prior / "decision.json"
        previous = read_json(decision_path)
        previous.pop("result_sha256")
        atomic_json(decision_path, previous)
        with self.assertRaisesRegex(ValueError, "digest"):
            self.verify_link()
        previous["result_sha256"] = "b" * 64
        atomic_json(decision_path, previous)
        with self.assertRaisesRegex(ValueError, "digest"):
            self.verify_link()
        self.close("KR", result, "retest")
        outside = self.prior.parent / "outside.json"
        result.rename(outside)
        with self.assertRaises(FileNotFoundError):
            self.verify_link()
        result.symlink_to(outside)
        with self.assertRaisesRegex(ValueError, "inside the run"):
            self.verify_link()
        result.unlink()
        outside.rename(result)
        result.write_text("invalid JSON")
        self.close("KR", result, "retest")
        with self.assertRaises(ValueError):
            self.verify_link()
        atomic_json(self.prior / "schedule/status.json", {"restarts": "wrong"})
        with self.assertRaisesRegex(TypeError, "schedule"):
            self.verify_link()

    def test_kr_handoff_uses_the_verified_account_range(self) -> None:
        when = self.make_kr()
        path = self.prior / "schedule/attempts/2/run/status.json"
        report = read_json(path)
        accounts = report["shared_slots"][0]["comparison"]["accounts"]
        for role, bounds in (("candidate", (1000001, 1100000)), ("incumbent", (999000, 1200000))):
            row = accounts[role]["paper"]["account"]
            row.update(open_positions=1, closing_liquidation_range={
                "low": bounds[0], "high": bounds[1], "point_eligible": False,
            })
        atomic_json(path, report)
        self.close("KR", path, "retest")
        self.verify_link()
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        next_path = self.output / "next_plan.json"
        load_next_plan(next_path, "KR", NEXT_DAY)
        review = read_json(self.output / "review.json")
        self.assertIsNone(review["candidate_minus_incumbent_pct"])
        self.assertEqual(review["candidate_minus_incumbent_range_pct"], [-19.9999, 10.1])

    def test_kr_missing_journal_blocks_the_handoff(self) -> None:
        when = self.make_kr(missing_journal=True)
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when))
        review = read_json(self.prior / "review.json")
        self.assertEqual(review["action"], "repair_evidence")
        self.assertIn("unavailable", review["limitations"][-1])

    def test_kr_unreconciled_journal_blocks_the_handoff(self) -> None:
        when = self.make_kr(mismatched_realized=True)
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when))
        review = read_json(self.prior / "review.json")
        self.assertEqual(review["action"], "repair_evidence")
        self.assertIn("realized P&L", review["limitations"][-1])

    def test_elapsed_opening_still_reviews_and_blocks_a_qualified_pair(self) -> None:
        when = self.make_kr()
        with patch("tools.strategy_review_handoff.datetime", wraps=datetime) as clock:
            clock.now.return_value = when
            self.assertFalse(write_handoff(self.prior, NEXT_DAY, when))
        plan = read_json(self.prior / "next_plan.json")
        review = read_json(self.prior / "review.json")
        self.assertEqual(plan["action"], "hold_elapsed")
        self.assertEqual(review["quality"], "qualified")
        self.assertEqual(review["reviewed_action"], "retest")
        self.assertIn("already opened", plan["reason"])

    def test_unmarkable_result_writes_a_blocked_repair_plan(self) -> None:
        when = self.make_kr(eligible=False)
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        self.assertEqual(read_json(self.output / "review.json")["action"], "repair_evidence")
        status = read_json(self.output / "lifecycle.json")
        self.assertEqual(status["phase"], "blocked")
        self.assertEqual(set(status["phases"]), {"reviewing", "reconsidering", "blocked"})


if __name__ == "__main__":
    unittest.main()
