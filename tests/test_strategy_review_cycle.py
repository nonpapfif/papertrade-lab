import io
import unittest
from contextlib import ExitStack, redirect_stderr
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

from papertrade.jsonio import atomic_json, read_json
from tools.source_identity import file_digest
from tools.strategy_review_cycle import SLOT, evaluate, main, next_market_session


class TestStrategyReviewCycle(unittest.TestCase):
    def test_hold_precedes_all_paired_starts(self) -> None:
        from tools import strategy_review_cycle as cycle
        from tools.strategy_review_handoff import PAIRED_SESSION_HOLD

        for option in ("--evidence", "--previous-decision", "--next-plan"):
            with self.subTest(option=option), TemporaryDirectory() as root, ExitStack() as stack:
                output = Path(root) / "new"
                guards = [stack.enter_context(patch.object(cycle, name)) for name in (
                    "read_json", "review_loss", "load_next_plan", "verify_previous",
                    "file_digest", "MarketClient", "run_kr",
                )]
                guards.append(stack.enter_context(patch.object(cycle.Settings, "load")))
                stack.enter_context(patch("os.umask"))
                err = io.StringIO()
                with redirect_stderr(err), self.assertRaises(SystemExit) as stopped:
                    main(["--market", "KR", "--day", "2040-01-02", "--output", str(output),
                          option, str(Path(root) / "missing")])
                self.assertEqual(stopped.exception.code, 2)
                self.assertIn(PAIRED_SESSION_HOLD, err.getvalue())
                for guard in guards:
                    guard.assert_not_called()
                self.assertFalse(output.exists())

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_retired_market_refused_before_external_effects(self) -> None:
        from tools import docker_strategy_cycle, strategy_review_handoff

        with TemporaryDirectory() as directory:
            root = Path(directory)
            prior = root / "prior"
            output = root / "new"
            day = "2099-11-23"
            evidence = prior / "loss.json"
            result = prior / "session" / "comparison.json"
            plan = prior / "plan.json"
            decision = prior / "decision.json"
            handoff = prior / "next_plan.json"
            calendar = prior / "calendar.json"
            atomic_json(evidence, {"state": "closed_incomplete"})
            atomic_json(result, {"state": "closed", "comparison_quality": "observed"})
            atomic_json(plan, {
                "market": "US", "day": "2099-11-22", "capital": 1000,
                "evidence": str(evidence), "evidence_sha256": file_digest(evidence),
            })
            atomic_json(decision, {
                "market": "US", "day": "2099-11-22", "runner_exit": 0, "decision": "retest",
                "plan_sha256": file_digest(plan), "result_sha256": file_digest(result),
            })
            atomic_json(calendar, {"today": {"date": day}})
            atomic_json(handoff, {
                "market": "US", "day": day, "executable": True, "action": "retest",
                "previous_plan": {"path": plan.name, "sha256": file_digest(plan)},
                "previous_decision": {"path": decision.name, "sha256": file_digest(decision)},
            })
            before = {p: p.read_bytes() for p in prior.rglob("*") if p.is_file()}
            common = ["--day", day, "--output", str(output)]
            with (
                patch("tools.strategy_review_cycle.Settings.load") as credentials,
                patch("tools.strategy_review_cycle.MarketClient") as client,
                patch("subprocess.Popen") as launch,
                patch("socket.socket.connect") as connect,
            ):
                for args, reason in (
                    (["--market", "US"], "invalid choice"),
                    (["--market", "KR", "--next-plan", str(handoff)], "KR only"),
                    (["--market", "KR", "--previous-decision", str(decision),
                      "--evidence", str(evidence)], "KR only"),
                ):
                    with self.subTest(args=args), redirect_stderr(io.StringIO()) as err:
                        with self.assertRaises(SystemExit):
                            main(common + args)
                        self.assertIn(reason, err.getvalue())
                for market in ("US", "KR"):
                    with self.assertRaisesRegex(ValueError, "KR only"):
                        strategy_review_handoff.load_next_plan(handoff, market, day)
                for cli, argv in (
                    (strategy_review_handoff.main, ["--run", str(prior), "--calendar",
                     str(calendar), "--output", str(output)]),
                    (docker_strategy_cycle.main, ["--market", "KR", "--prior", str(prior),
                     "--output", str(root)]),
                    (docker_strategy_cycle.main, ["--market", "US", "--prior", str(prior),
                     "--output", str(root)]),
                ):
                    with (
                        patch("sys.argv", ["review", *argv]), redirect_stderr(io.StringIO()),
                        self.assertRaises(SystemExit),
                    ):
                        cli()
                credentials.assert_not_called()
                client.assert_not_called()
                launch.assert_not_called()
                connect.assert_not_called()
            self.assertEqual([prior], list(root.iterdir()))
            self.assertEqual(before, {p: p.read_bytes() for p in prior.rglob("*") if p.is_file()})

    def test_handoff_uses_provider_next_business_day_and_requires_future_open(self) -> None:
        calendar = {"nextBusinessDay": {"date": "2026-11-27", "integrated": {"regularMarket": {
            "startTime": "2026-11-27T09:00:00+09:00",
            "singlePriceAuctionStartTime": "2026-11-27T15:20:00+09:00",
            "endTime": "2026-11-27T15:30:00+09:00",
        }}}}
        opens = datetime.fromisoformat("2026-11-27T09:00:00+09:00")
        with patch("tools.strategy_review_cycle.datetime") as clock:
            clock.now.return_value = datetime.fromisoformat("2026-11-26T15:00:00+00:00")
            self.assertEqual(next_market_session("2026-11-25", calendar), ("2026-11-27", opens))
            clock.now.return_value = opens
            with self.assertRaisesRegex(ValueError, "already opened"):
                next_market_session("2026-11-25", calendar)

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_runner_freezes_the_followup_before_entering_the_kr_scheduler(self) -> None:
        day = "2099-11-23"
        regular = {
            "startTime": day + "T09:00:00+09:00",
            "singlePriceAuctionStartTime": day + "T15:20:00+09:00",
            "endTime": day + "T15:30:00+09:00",
        }
        with TemporaryDirectory() as directory:
            root = Path(directory)
            evidence = root / "review.json"
            incoming = root / "next_plan.json"
            output = root / "run"
            atomic_json(evidence, {"day": "2099-11-22"})
            atomic_json(incoming, {})
            frozen = {
                "start": regular["startTime"], "end": regular["singlePriceAuctionStartTime"],
                "capital": 200000, "evidence": "/unmounted/bootstrap.json",
                "review": {"path": "review.json", "sha256": file_digest(evidence)},
                "previous_decision": {"path": "prior-decision.json", "sha256": "prior"},
                "strategies": {
                    "incumbent": {"policy": "rebound", "selection": "all", "allocation": "equal"},
                    "candidate": {
                        "policy": "rebound_net_target", "selection": "all", "allocation": "equal",
                    },
                },
            }
            with (
                patch("tools.strategy_review_cycle.os.umask"),
                patch("tools.strategy_review_cycle.load_next_plan", return_value=frozen),
                patch("tools.strategy_review_cycle.Settings"),
                patch("tools.strategy_review_cycle.MarketClient") as client,
                patch("tools.strategy_review_cycle.command", return_value="commit"),
                patch("tools.strategy_review_cycle.tree_digest", return_value="tree"),
                patch("tools.strategy_review_cycle.run_kr") as scheduler,
            ):
                client.return_value.calendar.return_value = {
                    "today": {"date": day, "integrated": {"regularMarket": regular}}
                }

                def inspect_plan(out: Path, plan: dict[str, Any]) -> tuple[int, Path]:
                    self.assertEqual(read_json(out / "plan.json"), plan)
                    self.assertEqual(plan["strategies"], frozen["strategies"])
                    self.assertEqual(plan["capital"], frozen["capital"])
                    self.assertEqual(Path(plan["evidence"]), evidence.resolve())
                    self.assertEqual(plan["next_plan"]["sha256"], file_digest(incoming))
                    return 0, out / "result.json"

                scheduler.side_effect = inspect_plan
                self.assertEqual(main([
                    "--market", "KR", "--day", day,
                    "--output", str(output), "--next-plan", str(incoming),
                ]), 0)
                scheduler.assert_called_once()

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_evaluation_failure_preserves_only_existing_result_evidence(self) -> None:
        day = "2099-11-23"
        regular = {
            "startTime": day + "T09:00:00+09:00",
            "singlePriceAuctionStartTime": day + "T15:20:00+09:00",
            "endTime": day + "T15:30:00+09:00",
        }
        for failure in ("before_report", "parse", "hash"):
            with self.subTest(failure=failure), TemporaryDirectory() as directory:
                root = Path(directory)
                evidence = root / "loss.json"
                atomic_json(evidence, {})
                out = root / "out"
                terminal = out / "result.json"

                def produce(
                    target: Path, plan: dict[str, Any], failure: str = failure,
                    terminal: Path = terminal,
                ) -> tuple[int, Path]:
                    if failure == "before_report":
                        raise ValueError("failed before producing a report")
                    terminal.write_text("malformed")
                    return 9, terminal

                def digest(path: Path, failure: str = failure, terminal: Path = terminal) -> str:
                    if failure == "hash" and path.resolve() == terminal.resolve():
                        raise OSError("fixture hash failure")
                    return file_digest(path)

                with (
                    patch("tools.strategy_review_cycle.os.umask"),
                    patch("tools.strategy_review_cycle.review_loss", return_value={"day": "2020-01-01"}),
                    patch("tools.strategy_review_cycle.Settings"),
                    patch("tools.strategy_review_cycle.MarketClient") as client,
                    patch("tools.strategy_review_cycle.command", return_value="commit"),
                    patch("tools.strategy_review_cycle.tree_digest", return_value="tree"),
                    patch("tools.strategy_review_cycle.run_kr", side_effect=produce),
                    patch("tools.strategy_review_cycle.file_digest", side_effect=digest),
                ):
                    client.return_value.calendar.return_value = {
                        "today": {"date": day, "integrated": {"regularMarket": regular}}
                    }
                    code = main(["--market", "KR", "--day", day, "--output", str(out),
                                 "--evidence", str(evidence)])
                self.assertEqual(code, 1)
                result = read_json(out / "decision.json")
                self.assertEqual(result["decision"], "repair_evidence")
                if failure == "before_report":
                    self.assertNotIn("result_path", result)
                    self.assertNotIn("result_sha256", result)
                else:
                    self.assertEqual(result["runner_exit"], 9)
                    self.assertEqual(Path(result["result_path"]).resolve(), terminal.resolve())
                    if failure == "parse":
                        self.assertEqual(result["result_sha256"], file_digest(terminal))
                    else:
                        self.assertNotIn("result_sha256", result)
                        self.assertIn("Could not hash terminal result", result["reason"])

    @patch("tools.strategy_review_handoff.PAIRED_SESSION_HOLD", "")
    def test_missing_verified_result_stops_before_credentials_or_output(self) -> None:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            evidence = root / "loss.json"
            atomic_json(evidence, {})
            plan = root / "plan.json"
            atomic_json(plan, {
                "market": "KR", "day": "2099-11-22", "capital": 1000,
                "evidence_sha256": file_digest(evidence),
            })
            previous = root / "decision.json"
            atomic_json(previous, {
                "market": "KR", "day": "2099-11-22", "decision": "repair_evidence",
                "plan_sha256": file_digest(plan), "result_path": "/runs/container/result.json",
            })
            original = previous.read_bytes()
            with (
                patch("tools.strategy_review_cycle.os.umask"),
                patch("tools.strategy_review_cycle.review_loss", return_value={"day": "2020-01-01"}),
                patch("tools.strategy_review_cycle.Settings.load") as credentials,
                patch("tools.strategy_review_cycle.MarketClient") as client,
                redirect_stderr(io.StringIO()) as stderr,
                self.assertRaises(SystemExit),
            ):
                main([
                    "--market", "KR", "--day", "2099-11-23", "--capital", "1000",
                    "--output", str(root / "new"),
                    "--previous-decision", str(previous), "--evidence", str(evidence),
                ])
            self.assertIn("Cannot use the previous decision", stderr.getvalue())
            credentials.assert_not_called()
            client.assert_not_called()
            self.assertFalse((root / "new").exists())
            self.assertEqual(previous.read_bytes(), original)

    def test_kr_requires_matched_observations_and_fresh_marks(self) -> None:
        def account(pnl: float) -> dict[str, Any]:
            return {"input_sha256": "same", "paper": {"account": {
                "comparison_eligible": True, "initial_equity": 1_000_000, "return_pct": pnl,
                "closed": 2, "open_positions": 1, "equity": 1_000_000, "closed_net_realized_krw": 0,
                "bid_liquidation_equity_estimate_krw": 999_000,
            }}}

        pair = {"incumbent": account(1.0), "candidate": account(0.5)}
        report: dict[str, Any] = {
            "state": "complete", "shared_feed": {"complete": True},
            "shared_slots": [{"slot_id": SLOT, "started_at": "2026-11-04T09:00:00+09:00", "comparison": {"accounts": pair}}],
        }
        self.assertEqual(evaluate("KR", report, True, "2026-11-04T15:20:00+09:00")["decision"], "revise")
        raw = pair["candidate"]["paper"]["account"]
        raw["bid_liquidation_equity_estimate_krw"] = None
        self.assertEqual(evaluate("KR", report, True, "2026-11-04T15:20:00+09:00")["decision"], "repair_evidence")
        raw["bid_liquidation_equity_estimate_krw"] = 1_001_000
        self.assertEqual(evaluate("KR", report, True, "2026-11-04T15:20:00+09:00")["decision"], "retest")
        pair["candidate"]["input_sha256"] = "different"
        self.assertEqual(evaluate("KR", report, True, "2026-11-04T15:20:00+09:00")["decision"], "repair_evidence")
