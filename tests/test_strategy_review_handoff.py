import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

from papertrade.jsonio import atomic_json, read_json
from tools.adaptive_journal import AdaptiveJournal
from tools.source_identity import file_digest
from tools.strategy_review_cycle import evaluate, verify_previous
from tools.strategy_review_handoff import (
    SLOT,
    _kr_review,
    fresh_slot,
    load_next_plan,
    write_handoff,
)

DAY = datetime.now(UTC).date().isoformat()
NEXT_DAY = (datetime.now(UTC).date() + timedelta(days=2)).isoformat()


class StrategyReviewHandoffTest(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.prior = Path(temp.name) / "run"
        self.output = Path(temp.name) / "handoff"

    def test_terminal_mark_wording_uses_reported_bases(self) -> None:
        cases: tuple[tuple[list[Any], list[Any], str], ...] = (
            (["best_bid"], ["best_bid"], "use best bids"),
            (["midpoint", "best_bid"], ["midpoint"], "use midpoints and best bids"),
            (["midpoint"], ["best_bid"], "use midpoints and best bids"),
            ([None], ["best_bid"], "unrecognized basis"),
            ([{}], ["midpoint"], "unrecognized basis"),
        )
        for left, right, label in cases:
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
                "end": f"{DAY}T15:20:00+09:00",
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
                    {"slot_id": "rebound-entry-cost", "started_at": f"{DAY}T09:00:00+09:00", "comparison": {"accounts": accounts}}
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

    def test_paired_hold_preserves_a_stricter_saved_verdict(self) -> None:
        when = self.make_kr()
        decision = self.prior / "decision.json"
        atomic_json(decision, {**read_json(decision), "decision": "revise"})
        original = decision.read_bytes()
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        review = read_json(self.output / "review.json")
        self.assertEqual((review["saved_decision"], review["recomputed_decision"], review["action"]),
                         ("revise", "retest", "hold_for_new_hypothesis"))
        self.assertIn("Human review required", review["reason"])
        self.assertEqual((self.output / "prior-decision.json").read_bytes(), original)
        self.assertEqual(decision.read_bytes(), original)

    def test_docker_holds_new_and_existing_retest_plans(self) -> None:
        from tools import docker_strategy_cycle
        from tools import strategy_review_handoff as handoff

        when = self.make_kr()
        for existing in (False, True):
            with self.subTest(existing=existing):
                out = self.output / str(existing)
                out.mkdir(parents=True)
                folder = out / "handoffs" / DAY / "KR"
                path = folder / "next_plan.json"
                if existing:
                    with patch.object(handoff, "PAIRED_SESSION_HOLD", ""):
                        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when, output_dir=folder))
                        load_next_plan(path, "KR", NEXT_DAY)
                    before = {p: p.read_bytes() for p in folder.iterdir()
                              if p.name not in ("lifecycle.json", "handoff.lock")}
                    with self.assertRaisesRegex(ValueError, handoff.PAIRED_SESSION_HOLD):
                        load_next_plan(path, "KR", NEXT_DAY)
                    with self.assertRaisesRegex(ValueError, handoff.PAIRED_SESSION_HOLD):
                        write_handoff(self.prior, NEXT_DAY, when, output_dir=folder)
                argv = ["cycle", "--market", "KR", "--prior", str(self.prior), "--output", str(out)]
                with (patch("sys.argv", argv), patch("os.umask"),
                      patch.object(docker_strategy_cycle, "run_comparison") as launch):
                    self.assertEqual(docker_strategy_cycle.main(), 1)
                    launch.assert_not_called()
                self.assertEqual(read_json(out / "KR-lifecycle.json")["phase"], "blocked")
                self.assertEqual(read_json(folder / "lifecycle.json")["phase"], "blocked")
                if existing:
                    self.assertEqual(before, {p: p.read_bytes() for p in folder.iterdir()
                                              if p.name not in ("lifecycle.json", "handoff.lock")})
                else:
                    plan = read_json(path)
                    self.assertFalse(plan["executable"])
                    self.assertEqual((plan["action"], plan["reason"]),
                                     ("hold_paired_sessions", handoff.PAIRED_SESSION_HOLD))
                    review = read_json(folder / "review.json")
                    for field in ("saved_decision", "recomputed_decision", "reviewed_action"):
                        self.assertEqual(review[field], "retest")
                    self.assertIn("unseen session", review["reviewed_reason"])
                    self.assertEqual((folder / "prior-result.json").read_bytes(),
                                     (self.prior / "schedule/attempts/2/run/status.json").read_bytes())

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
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

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_best_bid_mark_survives_result_copy_and_plan_load(self) -> None:
        when = self.make_kr()
        path = self.prior / "schedule/attempts/2/run/status.json"
        report = read_json(path)
        candidate = report["shared_slots"][0]["comparison"]["accounts"]["candidate"]["paper"]
        interval = {"low": 1000002, "high": 1000002, "point_eligible": True,
                    "ineligible_quote": False, "positions": {"10": {"unfilled": 0}}}
        candidate["account"].update(
            mark_basis="per_position", open_positions=1, closing_liquidation_range=interval,
            bid_liquidation_equity_estimate_krw=1000002,
        )
        candidate["positions"] = {"10": {"mark_basis": "best_bid", "mark_price": 1000}}
        atomic_json(path, report)
        self.close("KR", path, "retest")
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        load_next_plan(self.output / "next_plan.json", "KR", NEXT_DAY)
        self.assertEqual((self.output / "prior-result.json").read_bytes(), path.read_bytes())
        review = read_json(self.output / "review.json")
        self.assertIn("best bids", review["limitations"][0])
        self.assertEqual(review["accounts"]["candidate"]["closing_liquidation_range"], interval)

    def test_failed_accounts_keep_the_complete_diagnostic_verdict(self) -> None:
        from tools.paper_campaign.evidence import compact_rows

        self.make_kr()
        report = read_json(self.prior / "schedule/attempts/2/run/status.json")
        end = read_json(self.prior / "plan.json")["end"]
        details = report["shared_slots"][0]["comparison"]["accounts"]
        report["state"] = "failed"
        for name in ("incumbent", "candidate"):
            details[name].update(paper=None, observations=2, book_observations=0)
            expected = compact_rows(report, "KRW")["rebound-entry-cost"]
            for role, row in expected.items():
                row.update(input_sha256="same", unfilled_closing_shares=None)
                if details[role]["paper"] is None:
                    row.update(net_return_pct=None, valuation_basis="unavailable")
                else:
                    row.update(net_return_pct=0.0002, valuation_basis="flat_account_equity")
            self.assertEqual(evaluate("KR", report, True, end), {
                "decision": "repair_evidence", "reason": "Incomplete or unmarkable comparison",
                "return_basis": "Estimated liquidation after costs", **expected,
            })

    def test_malformed_account_preserves_its_peer_and_blocks_retest(self) -> None:
        from copy import deepcopy

        self.make_kr()
        report = read_json(self.prior / "schedule/attempts/2/run/status.json")
        end = read_json(self.prior / "plan.json")["end"]
        base = evaluate("KR", report, True, end)
        malformed: tuple[Any, ...] = (None, [], False, "bad", float("inf"))
        for value in malformed:
            changed = deepcopy(report)
            role = changed["shared_slots"][0]["comparison"]["accounts"]["incumbent"]
            if value is None:
                role["paper"]["account"] = None
            elif isinstance(value, list):
                role["paper"] = value
            else:
                role["paper"]["account"]["closed_net_realized_krw"] = value
            result = evaluate("KR", changed, True, end)
            self.assertEqual(result["decision"], "repair_evidence")
            self.assertEqual(result["candidate"], base["candidate"])
            self.assertEqual(result["incumbent"]["input_sha256"], "same")
        for key in ("closed", "open_positions", "closed_net_realized_krw", "initial_equity", "equity"):
            changed = deepcopy(report)
            del changed["shared_slots"][0]["comparison"]["accounts"]["incumbent"]["paper"]["account"][key]
            self.assertEqual(evaluate("KR", changed, True, end)["decision"], "repair_evidence")
        details = report["shared_slots"][0]["comparison"]["accounts"]
        details["candidate"]["paper"]["account"]["closing_liquidation_range"] = None
        self.assertEqual(evaluate("KR", report, True, end), base)
        feeds: tuple[Any, ...] = (None, [], "bad")
        for feed in feeds:
            self.assertEqual(evaluate("KR", {**report, "shared_feed": feed}, True, end)["decision"],
                             "repair_evidence")
        report["shared_slots"][0]["comparison"] = None
        self.assertEqual(evaluate("KR", report, True, end)["decision"], "repair_evidence")

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_frozen_slot_boundary_across_verdict_readers(self) -> None:
        from copy import deepcopy

        when = self.make_kr()
        result = self.prior / "schedule/attempts/2/run/status.json"
        report = read_json(result)
        slot = report["shared_slots"][0]
        plan_path = self.prior / "plan.json"
        plan = read_json(plan_path)
        end = plan["end"]
        cases = [
            ([{**slot, "started_at": f"{DAY}T06:19:59.999999Z"}], end, True),
            ([{**slot, "started_at": f"{DAY}T06:20:00Z"}], end, False),
            ([{**slot, "started_at": f"{DAY}T15:20:01+09:00"}], end, False),
            ([{**slot, "started_at": f"{DAY}T08:30:00+09:00"}], end, True),
            ([{**slot, "started_at": f"{DAY}T09:00:00"}], end, False),
            ([{**slot, "started_at": "bad"}], end, False),
            ([{k: v for k, v in slot.items() if k != "started_at"}], end, False),
            ([{**slot, "slot_id": "other"}], end, False),
            ([], end, False), ([slot, slot], end, False), (None, end, False),
            ({"bad": slot}, end, False), ([None], end, False),
            ([slot], None, False), ([slot], "bad", False), ([slot], DAY, False),
        ]
        inherited: tuple[object, ...] = (None, {}, "")
        cases.extend(([{**slot, field: value}], end, False)
                     for field in ("continued_from", "lineage") for value in inherited)
        for index, (rows, cut, valid) in enumerate(cases):
            with self.subTest(index=index):
                changed = deepcopy(report)
                changed.update(shared_slots=rows, at="2000-01-01T00:00:00Z",
                               expected_end_epoch=9999999999)
                atomic_json(result, changed)
                atomic_json(plan_path, {**plan, "end": cut})
                self.close("KR", result, "retest")
                self.assertEqual(fresh_slot(changed, cut) is not None, valid)
                verdict = evaluate("KR", changed, True, cut)
                self.assertEqual(verdict["decision"], "retest" if valid else "repair_evidence")
                if valid:
                    self.verify_link()
                else:
                    with self.assertRaises(ValueError):
                        self.verify_link()
                destination = self.output / str(index)
                self.assertEqual(write_handoff(self.prior, NEXT_DAY, when,
                                              output_dir=destination), valid)
                if not valid:
                    self.assertEqual(read_json(destination / "review.json")["accounts"], {})

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_realized_summary_and_sealed_quality(self) -> None:
        when = self.make_kr()
        result = self.prior / "schedule/attempts/2/run/status.json"
        data = read_json(result)
        data["shared_slots"][0]["comparison"]["accounts"]["candidate"]["paper"]["account"][
            "closed_net_realized_krw"
        ] = 2.00000001
        atomic_json(result, data)
        self.close("KR", result, "retest")
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        self.prior.rename(self.prior.with_name("moved"))
        path = self.output / "next_plan.json"
        load_next_plan(path, "KR", NEXT_DAY)
        review_path = self.output / "review.json"
        original = read_json(review_path)
        plan = read_json(path)
        for role in ("incumbent", "candidate"):
            row = original["accounts"][role]
            for delta in (1e-8, 1):
                with self.subTest(role=role, delta=delta):
                    updated = {**row, "closed_net_realized": row["closed_net_realized"] + delta}
                    atomic_json(review_path, {**original, "accounts": {
                        **original["accounts"], role: updated,
                    }})
                    plan["review"]["sha256"] = file_digest(review_path)
                    atomic_json(path, plan)
                    with self.assertRaisesRegex(ValueError, "account differs"):
                        load_next_plan(path, "KR", NEXT_DAY)
        atomic_json(review_path, {**original, "quality": "incomplete"})
        with self.assertRaisesRegex(ValueError, "review.json"):
            load_next_plan(path, "KR", NEXT_DAY)
        plan["review"]["sha256"] = file_digest(review_path)
        atomic_json(path, plan)
        with self.assertRaisesRegex(ValueError, "reconcile"):
            load_next_plan(path, "KR", NEXT_DAY)

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_every_common_decision_input_is_bound_to_the_result(self) -> None:
        from copy import deepcopy

        when = self.make_kr()
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when))
        path = self.prior / "next_plan.json"
        review_path = self.prior / "review.json"
        plan, original = read_json(path), read_json(review_path)
        changes = {
            "initial_equity": 999999, "equity": 1000003,
            "estimated_bid_liquidation_equity": 1000004, "open_positions": 1,
            "closed": 4, "comparison_eligible": False, "input_sha256": "different",
            "closed_net_realized": True, "low": 1000001, "high": 1000005,
            "point_eligible": False, "ineligible_quote": True, "reason": "net_proceeds_inverted",
        }
        for role in ("incumbent", "candidate"):
            for name, value in changes.items():
                with self.subTest(role=role, name=name):
                    review = deepcopy(original)
                    row = review["accounts"][role]
                    if name in row:
                        row[name] = value
                    else:
                        row["closing_liquidation_range"] = {name: value}
                    atomic_json(review_path, review)
                    plan["review"]["sha256"] = file_digest(review_path)
                    atomic_json(path, plan)
                    with self.assertRaises(ValueError):
                        load_next_plan(path, "KR", NEXT_DAY)

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_old_fast_path_preserves_files_and_blocks_cycle_main(self) -> None:
        from tools.strategy_review_cycle import main

        when = self.make_kr()
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        path = self.output / "next_plan.json"
        plan = read_json(path)
        del plan["previous_result"]
        atomic_json(path, plan)
        (self.output / "prior-result.json").unlink()

        def snapshot() -> dict[str, tuple[int, bytes]]:
            return {p.name: (p.stat().st_mtime_ns, p.read_bytes()) for p in self.output.iterdir()}

        before = snapshot()
        with self.assertRaisesRegex(ValueError, "prior-result"):
            write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output)
        self.assertEqual(before, snapshot())
        with (patch("tools.strategy_review_cycle.MarketClient") as client,
              patch("tools.strategy_review_cycle.run_kr") as runner,
              patch("tools.strategy_review_cycle.os.umask"), self.assertRaises(SystemExit)):
            main(["--market", "KR", "--day", NEXT_DAY, "--next-plan", str(path),
                  "--output", str(self.prior.parent / "new")])
        client.assert_not_called()
        runner.assert_not_called()
        self.assertFalse((self.prior.parent / "new").exists())

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_loader_requires_verified_result_and_recomputes_it(self) -> None:
        when = self.make_kr()
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when))
        path = self.prior / "next_plan.json"
        result = self.prior / "prior-result.json"
        data = result.read_bytes()
        plan = read_json(path)
        for link in (None, {"path": "../prior-result.json", "sha256": file_digest(result)},
                     {"path": "prior-result.json", "sha256": "0" * 64}):
            atomic_json(path, {**plan, "previous_result": link})
            with self.assertRaises(ValueError):
                load_next_plan(path, "KR", NEXT_DAY)
        atomic_json(path, plan)
        result.unlink()
        result.symlink_to(self.prior / "schedule/attempts/2/run/status.json")
        with self.assertRaisesRegex(ValueError, "symlink"):
            load_next_plan(path, "KR", NEXT_DAY)
        result.unlink()
        result.write_bytes(data + b" ")
        with self.assertRaisesRegex(ValueError, "does not match"):
            load_next_plan(path, "KR", NEXT_DAY)
        result.write_bytes(data)
        changed = read_json(result)
        changed["shared_slots"][0]["lineage"] = None
        atomic_json(result, changed)
        losing = read_json(result)
        del losing["shared_slots"][0]["lineage"]
        losing["shared_slots"][0]["comparison"]["accounts"]["candidate"]["paper"]["account"][
            "equity"
        ] = 900000
        for replacement in (changed, losing, {**json.loads(data), "shared_feed": None}):
            atomic_json(result, replacement)
            digest = file_digest(result)
            decision_path = self.prior / "prior-decision.json"
            review_path = self.prior / "review.json"
            decision, review = read_json(decision_path), read_json(review_path)
            decision["result_sha256"] = digest
            atomic_json(decision_path, decision)
            artifacts = plan["previous_artifacts"]
            artifacts["result"]["sha256"] = digest
            artifacts["decision"]["sha256"] = file_digest(decision_path)
            review["previous_artifacts"] = artifacts
            atomic_json(review_path, review)
            plan["previous_result"]["sha256"] = digest
            plan["previous_decision"]["sha256"] = file_digest(decision_path)
            plan["review"]["sha256"] = file_digest(review_path)
            atomic_json(path, plan)
            with self.assertRaisesRegex(ValueError, "copied result"):
                load_next_plan(path, "KR", NEXT_DAY)

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_main_cannot_freeze_an_executable_handoff_from_a_late_slot(self) -> None:
        from shutil import copytree

        from tools.strategy_review_cycle import main

        self.make_kr()
        source = self.prior / "schedule"
        calendar = read_json(self.prior / "calendar.json")
        today = calendar["nextBusinessDay"]
        following = str(datetime.fromisoformat(NEXT_DAY).date() + timedelta(days=1))
        calendar = {"today": today, "nextBusinessDay": {
            **today, "date": following, "integrated": {"regularMarket": {
                field: value.replace(NEXT_DAY, following)
                for field, value in today["integrated"]["regularMarket"].items()
            }},
        }}

        def run_fixture(output: Path, plan: dict[str, Any]) -> tuple[int, Path]:
            schedule = copytree(source, output / "schedule")
            terminal = schedule / "attempts/2/run/status.json"
            report = read_json(terminal)
            report["shared_slots"][0]["started_at"] = plan["end"]
            atomic_json(terminal, report)
            return 0, terminal

        with (patch("tools.strategy_review_cycle.os.umask"),
              patch("tools.strategy_review_cycle.review_loss", return_value={"day": DAY}),
              patch("tools.strategy_review_cycle.Settings"),
              patch("tools.strategy_review_cycle.MarketClient") as client,
              patch("tools.strategy_review_cycle.command", return_value="fixture"),
              patch("tools.strategy_review_cycle.tree_digest", return_value="fixture"),
              patch("tools.strategy_review_cycle.run_kr", side_effect=run_fixture)):
            client.return_value.calendar.return_value = calendar
            code = main(["--market", "KR", "--day", NEXT_DAY, "--output", str(self.output),
                         "--evidence", str(self.prior / "plan.json"), "--handoff"])
        self.assertEqual(code, 1)
        self.assertEqual(read_json(self.output / "decision.json")["decision"], "repair_evidence")
        self.assertFalse(read_json(self.output / "next_plan.json")["executable"])

    def test_refuse_source_symlink_before_publishing(self) -> None:
        when = self.make_kr()
        source = self.prior / "schedule/attempts/2/run/status.json"
        target = source.with_name("substituted.json")
        source.rename(target)
        source.symlink_to(target)
        with self.assertRaisesRegex(ValueError, "regular result"):
            write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output)
        self.assertFalse((self.output / "next_plan.json").exists())

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_in_run_copy_survives_relocation_without_schedule(self) -> None:
        when = self.make_kr()
        self.assertTrue(write_handoff(self.prior, NEXT_DAY, when))
        relocated = self.prior.rename(self.output)
        (relocated / "schedule").rename(relocated.parent / "archived-schedule")
        load_next_plan(relocated / "next_plan.json", "KR", NEXT_DAY)

    def test_result_changed_after_review_prevents_publication(self) -> None:
        from tools import strategy_review_handoff as handoff

        when = self.make_kr()
        original = handoff._review

        def change(run: Path, plan: dict[str, Any]) -> tuple[dict[str, Any], bool]:
            reviewed = original(run, plan)
            source = run / "schedule/attempts/2/run/status.json"
            source.write_bytes(source.read_bytes() + b" ")
            return reviewed

        with (patch.object(handoff, "_review", side_effect=change),
              self.assertRaisesRegex(ValueError, "changed")):
            write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output)
        self.assertFalse((self.output / "next_plan.json").exists())
        self.assertNotEqual(read_json(self.output / "lifecycle.json")["phase"], "next_plan_ready")

    def test_change_during_result_copy_prevents_publication(self) -> None:
        when = self.make_kr()
        source = self.prior / "schedule/attempts/2/run/status.json"

        def change_source(fd: int) -> None:
            if not any(self.output.glob(".prior-result-*")):
                return
            source.write_bytes(source.read_bytes() + b" ")

        with (patch("tools.strategy_review_handoff.os.fsync", side_effect=change_source),
              self.assertRaisesRegex(ValueError, "changed during copy")):
            write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output)
        self.assertFalse((self.output / "next_plan.json").exists())
        self.assertFalse((self.output / "prior-result.json").exists())

    def test_interrupted_result_copy_and_missing_result(self) -> None:
        when = self.make_kr()
        def interrupt_copy(fd: int) -> None:
            if any(self.output.glob(".prior-result-*")):
                raise OSError("interrupted")

        with (patch("tools.strategy_review_handoff.os.fsync", side_effect=interrupt_copy),
              self.assertRaises(OSError)):
            write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output)
        self.assertFalse((self.output / "next_plan.json").exists())
        self.assertFalse((self.output / "prior-result.json").exists())
        (self.prior / "schedule/attempts/2/run/status.json").unlink()
        self.assertFalse(write_handoff(self.prior, NEXT_DAY, when, output_dir=self.output))
        self.assertIsNone(read_json(self.output / "next_plan.json")["previous_result"])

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

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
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

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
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
        with self.assertRaisesRegex(ValueError, "does not allow"):
            self.verify_link()
        report["state"] = "failed"
        rows["candidate"]["paper"]["account"]["comparison_eligible"] = True
        atomic_json(path, report)
        self.close("KR", path, "repair_evidence")
        with self.assertRaisesRegex(ValueError, "does not allow"):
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

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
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
