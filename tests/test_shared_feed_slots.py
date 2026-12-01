"""Shared-feed lifecycle and recovery checks using synthetic provider observations."""

import ast
import asyncio
import copy
import inspect
import json
import math
import pickle
import tempfile
import textwrap
import time
import unittest
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock, call, patch

from papertrade.api import ApiError, MarketClient
from papertrade.core import Settings
from tools.adaptive_journal import AdaptiveJournal, JournalError, read_status
from tools.async_layered_paper import NET_TARGET_BLOCKED
from tools.layered_paper import REBOUND_NET_TARGET
from tools.run_async_live_validation import (
    Runtime,
    campaign,
    fetch_rest_book,
    journal_identity,
    recover_held_quotes,
    subscription_set,
    wait_for_rest_cooldown,
)
from tools.shared_feed_slots import SharedFeedSlots, recorded_slot_end
from tools.slot_control import SlotCommand, SlotControl

START = datetime(2026, 11, 4, 15, tzinfo=UTC)
BASELINE = {"policy": "trend", "selection": "all", "allocation": "equal"}


def add(slot_id: str, capital: float, command_id: str | None = None) -> SlotCommand:
    return SlotCommand(
        command_id or slot_id,
        "add",
        slot_id,
        {"capital": capital, "incumbent": BASELINE, "candidate": BASELINE},
    )


def make_runtime(capital: float, record: Any) -> Runtime:
    return Runtime(
        capital,
        record,
        profile="broker-constrained",
        adaptive=True,
        end_epoch=(START + timedelta(hours=1)).timestamp(),
    )


class SharedFeedSlotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.spool = root / "control.sqlite"
        self.path = root / "journal.sqlite"
        self.identity = {"experiment": "synthetic_shared_feed"}
        self.controls = self.enterContext(SlotControl.open(self.spool, initialize=True))
        self.journal = self.enterContext(
            AdaptiveJournal.open(self.path, self.identity, resume=False)
        )
        self.slots = self.coordinator(self.journal)
        self.addAsyncCleanup(self.slots.close)

    def coordinator(self, journal: AdaptiveJournal) -> SharedFeedSlots:
        return SharedFeedSlots(
            make_runtime, subscription_set, lambda *_args, **_kwargs: None, journal, self.controls
        )

    async def feed(self, kind: str, payload: Any, offset: int = 0) -> None:
        at = (START + timedelta(seconds=offset)).isoformat()
        self.slots.sequence += 1
        await self.slots._apply(
            {
                "sequence": self.slots.sequence,
                "kind": kind,
                "payload": payload,
                "received": at,
                "at": at,
            },
            0,
        )

    async def test_fixed_end_control_queue_and_recovery(self) -> None:
        for recurring in (False, True):
            for workers in (False, True):
                with self.subTest(recurring=recurring, workers=workers):
                    await self.check_fixed_end_queue(recurring, workers)

    async def check_fixed_end_queue(self, recurring: bool, workers: bool) -> None:
        end = START + timedelta(seconds=10)
        before = (end - timedelta(microseconds=1)).isoformat()
        after = (end + timedelta(microseconds=1)).isoformat()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            identity = {"experiment": "shared_feed_slots", "end_epoch": end.timestamp()}
            with (
                AdaptiveJournal.open(root / "journal", identity, resume=False) as journal,
                SlotControl.open(root / "spool", initialize=True) as control,
            ):
                def coordinator() -> SharedFeedSlots:
                    def runtime(capital: float, record: Any) -> Runtime:
                        return Runtime(capital, record, profile="broker-constrained",
                                       adaptive=True, end_epoch=end.timestamp())

                    return SharedFeedSlots(
                        runtime, subscription_set, lambda *a, **k: None, journal, control,
                        session_seeds={} if recurring else None,
                        concurrent_accounts=workers,
                    )

                slots = coordinator()
                self.addAsyncCleanup(slots.close)

                def submit(command: SlotCommand) -> None:
                    with patch("tools.slot_control.time.time", return_value=end.timestamp() - 1):
                        control.submit(command, end_epoch=end.timestamp())

                async def process(at: str) -> None:
                    with patch("tools.shared_feed_slots.now", return_value=before):
                        slots.poll_controls()
                    entry, _ = slots.queue.get_nowait()
                    with patch("tools.shared_feed_slots.now", return_value=at):
                        await slots._apply(entry, 0)
                    slots.queue.task_done()

                def branch(target: str) -> SlotCommand:
                    return SlotCommand(target, "branch", target, {
                        "source_slot": "source", "source_account": "candidate",
                        "candidate": {**BASELINE, "policy": "rebound"},
                    })

                early = [add("source", 100), branch("copy"), add("to-stop", 100),
                         add("to-park", 100), SlotCommand("s", "stop", "to-stop"),
                         SlotCommand("p", "park", "to-park")]
                for cmd in early:
                    submit(cmd)
                    await process(before)
                    self.assertEqual(slots.commands[cmd.id][1], "applied")
                snapshot = slots.status(end.isoformat())["shared_slots"]
                checkpoints = {k: v.runtime.checkpoint() for k, v in slots.slots.items()}
                for suffix, at in (("exact", end.isoformat()), ("late", after),
                                   ("regressed", before)):
                    commands = [add("new-" + suffix, 100), branch("copy-" + suffix),
                                SlotCommand("stop-" + suffix, "stop", "source"),
                                SlotCommand("park-" + suffix, "park", "source")]
                    for cmd in commands:
                        submit(cmd)
                    for cmd in commands:
                        await process(at)
                        self.assertEqual(slots.commands[cmd.id][1:],
                                         ("rejected", {"reason": "session_ended"}))
                        saved = list(journal.events())[-1]
                        self.assertEqual(saved["checkpoints"], checkpoints)
                        self.assertEqual(saved["payload"], asdict(cmd))
                        self.assertEqual(saved["received"], before)
                        self.assertEqual(saved["at"], after if suffix == "regressed" else at)
                        self.assertEqual(slots.status(end.isoformat())["shared_slots"], snapshot)
                with (
                    patch("tools.slot_control.time.time", return_value=end.timestamp() + 1),
                    self.assertRaisesRegex(ValueError, "window has closed"),
                ):
                    control.submit(add("after-submit", 100), end_epoch=end.timestamp())
                await slots.marker("session_close" if recurring else "final_advance", after)
                restored = coordinator()
                self.addAsyncCleanup(restored.close)
                with patch("tools.shared_feed_slots.now", side_effect=AssertionError):
                    await restored.restore()
                restored.poll_controls()
                self.assertTrue(restored.queue.empty())
                self.assertEqual(restored.commands, slots.commands)
                self.assertEqual(restored.status(after)["shared_slots"],
                                 slots.status(after)["shared_slots"])
                self.assertEqual(len(control.report()["commands"]), len(slots.commands))

    async def test_late_commands_preserve_exposed_source(self) -> None:
        end = (START + timedelta(hours=1)).timestamp()
        identity = {"experiment": "shared_feed_slots", "end_epoch": end}
        path = self.path.parent / "positions"
        with AdaptiveJournal.open(path, identity, resume=False) as journal:
            self.slots = self.coordinator(journal)
            self.addAsyncCleanup(self.slots.close)
            await self.seed()
            await self.command(add("source", 100))
            await self.book("A", 1)
            await self.book("A", 3)
            await self.book("B", 4, price=2)
            source = self.slots.slots["source"].runtime
            self.assertTrue(source.account.book.positions)
            self.assertTrue(source.account.pending)
            snapshot = source.checkpoint()
            protected = self.slots.protected()
            commands = [
                SlotCommand("branch", "branch", "copy", {"source_slot": "source",
                            "source_account": "candidate",
                            "candidate": {**BASELINE, "policy": "rebound"}}),
                SlotCommand("stop", "stop", "source"), SlotCommand("park", "park", "source"),
            ]
            for command in commands:
                await self.command(command, 3600)
                self.assertEqual(self.slots.commands[command.id][1:],
                                 ("rejected", {"reason": "session_ended"}))
                self.assertEqual(source.checkpoint(), snapshot)
                self.assertEqual(self.slots.protected(), protected)
                self.assertEqual(list(self.slots.slots), ["source"])
            await self.slots.marker("final_advance", (START + timedelta(seconds=3601)).isoformat())
            self.assertEqual(self.slots.slots["source"].state, "completed")
            restored = self.coordinator(journal)
            self.addAsyncCleanup(restored.close)
            await restored.restore()
            self.assertEqual(restored.slots["source"].runtime.checkpoint(), source.checkpoint())

    async def test_unusable_utc_end_refused_before_campaign_creates_journal(self) -> None:
        end = datetime.fromisoformat("9999-12-31T23:59:59-01:00").timestamp()
        root = self.path.parent / "unused"
        with (
            patch("tools.run_async_live_validation._campaign", new_callable=AsyncMock) as run,
            self.assertRaisesRegex(JournalError, "^Invalid shared-slot session end$"),
        ):
            await campaign(root / "output", 1, 100, adaptive=True, profile="broker-constrained",
                           end_epoch=end, journal_path=root / "journal", slot_control=self.spool)
        run.assert_not_awaited()
        self.assertEqual(list(root.iterdir()), [])

    async def test_resume_authenticates_recorded_end_and_experiment(self) -> None:
        valid = int(time.time()) + 3600
        root = self.path.parent
        identity = journal_identity(100, valid, slot_control=self.spool)
        variants = [
            {k: v for k, v in identity.items() if k != "end_epoch"},
            {k: v for k, v in identity.items() if k != "experiment"},
            {**identity, "experiment": "unknown"},
            {"capacity": True},
            *({**identity, "end_epoch": value} for value in (
                None, True, "1", math.nan, math.inf, -math.inf, 10**400,
            )),
        ]
        for index, stored in enumerate(variants):
            with self.subTest(index=index):
                path = root / f"resume-{index}"
                with AdaptiveJournal.open(path, stored, resume=False):
                    pass
                before = path.read_bytes()
                with (
                    patch("tools.run_async_live_validation._campaign") as start,
                    self.assertRaisesRegex(JournalError, "Journal identity or state"),
                ):
                    await campaign(root / "output", 1, 100, adaptive=True,
                                   profile="broker-constrained", end_epoch=valid,
                                   journal_path=path, slot_control=self.spool, resume=True)
                start.assert_not_called()
                self.assertEqual(path.read_bytes(), before)
                self.assertFalse((root / "output").exists())

    async def test_failed_predecessor_start_rechecks_each_source_on_resume(self) -> None:
        root = self.path.parent
        end = int(time.time()) + 3600
        seeds = {}
        sources = {}
        for name in ("first", "second"):
            path = root / name
            identity = journal_identity(100, end - 60, slot_control=self.spool, campaign_seeds={})
            if name == "second":
                identity["end_epoch"] = None
            with AdaptiveJournal.open(path, identity, resume=False) as journal:
                if name == "first":
                    slots = SharedFeedSlots(
                        make_runtime, subscription_set, Mock(), journal, self.controls,
                        session_seeds={}, concurrent_accounts=True,
                    )
                    command = add(name, 100)
                    self.controls.submit(command, end_epoch=end)
                    at = datetime.fromtimestamp(end - 100, UTC).isoformat()
                    await slots._apply({"sequence": 1, "kind": "slot_command", "at": at,
                                        "received": at, "payload": asdict(command)}, 0)
                    slots.sequence = 1
                    await slots.marker("session_close", at)
                    await slots.close()
                journal.complete()
                seeds[name] = {"slot_id": name, "journal": str(path),
                               "chain_sha256": journal.evidence()["chain_sha256"]}
            sources[path] = path.read_bytes()

        current = root / "current"
        for resume in (False, True):
            output = root / str(resume)
            with (
                patch.object(AdaptiveJournal, "read_completed",
                             wraps=AdaptiveJournal.read_completed) as opened,
                patch("tools.run_async_live_validation.DeadlineMarketClient") as client,
                self.assertRaisesRegex(SystemExit, "Live validation failed"),
            ):
                await campaign(output, 1, 100, adaptive=True, profile="broker-constrained",
                               end_epoch=end, journal_path=current, slot_control=self.spool,
                               campaign_seeds=seeds, resume=resume)
            client.assert_not_called()
            self.assertEqual([c.args[0] for c in opened.call_args_list], list(sources))
            for path, snapshot in sources.items():
                self.assertEqual(path.read_bytes(), snapshot)
            status = json.loads((output / "status.json").read_text())
            self.assertEqual(status["state"], "failed")
            self.assertEqual(status["error_type"], "JournalError")
            self.assertFalse(status["shared_feed"]["complete"])
            self.assertEqual(status["shared_slots"], [])
            self.assertEqual(status["journal"]["records"], 0)
            self.assertEqual(read_status(current)["state"], "active")
            self.assertEqual(len(self.controls.report()["commands"]), 1)
            with (
                self.assertRaisesRegex(JournalError, "Predecessor is incomplete"),
                AdaptiveJournal.read_completed(current, status["journal"]["chain_sha256"]),
            ):
                self.fail("An active journal cannot be a predecessor")

    async def test_nested_predecessor_end_checked_before_relative_comparison(self) -> None:
        root = self.path.parent
        identity = journal_identity(100, 100, slot_control=self.spool)
        for index, fields in enumerate([{}, *({"end_epoch": v} for v in (
            None, False, "2", math.nan, math.inf, -math.inf, 10**400, 90, 91,
        ))]):
            with self.subTest(fields=fields):
                seed: dict[str, Any] = {}
                for depth in (0, 1):
                    path = root / f"source-{index}-{depth}"
                    prior = {k: v for k, v in identity.items() if k != "end_epoch"}
                    prior.update(fields if depth == 0 else {"end_epoch": 90})
                    prior["campaign_seeds"] = seed
                    with AdaptiveJournal.open(path, prior, resume=False) as journal:
                        journal.complete()
                        seed = {"x": {"slot_id": "x", "journal": str(path),
                                      "chain_sha256": journal.evidence()["chain_sha256"]}}
                with AdaptiveJournal.open(root / f"current-{index}", identity, resume=False) as j:
                    slots = SharedFeedSlots(make_runtime, subscription_set, Mock(), j,
                                            self.controls, session_seeds=seed)
                    message = ("Predecessor campaign identity is incompatible"
                               if fields.get("end_epoch") in (90, 91)
                               else "Invalid shared-slot session end")
                    factory = Mock(side_effect=AssertionError)
                    with self.assertRaisesRegex(JournalError, message):
                        await slots.load_predecessors(factory)
                    factory.assert_not_called()
                    self.assertFalse(slots.predecessors)
                    self.assertFalse(slots.slots)
                    self.assertEqual(j.evidence()["records"], 0)

    async def test_late_command_crash_before_commit_and_before_status(self) -> None:
        end = START.timestamp()
        identity = {"experiment": "shared_feed_slots", "end_epoch": end}
        with AdaptiveJournal.open(self.path.parent / "cut", identity, resume=False) as journal:
            command = add("retry", 100)
            self.controls.submit(command, end_epoch=time.time() + 60)
            entry = {"sequence": 1, "kind": "slot_command", "payload": asdict(command),
                     "received": START.isoformat(), "at": START.isoformat()}
            slots = self.coordinator(journal)
            with (patch.object(journal, "append_account_cut", side_effect=JournalError("crash")),
                  self.assertRaisesRegex(JournalError, "crash")):
                await slots._apply(entry.copy(), 0)
            self.assertEqual(journal.evidence()["records"], 0)
            retried = self.coordinator(journal)
            await retried.restore()
            with (patch.object(self.controls, "record", side_effect=OSError("projection")),
                  self.assertRaisesRegex(OSError, "projection")):
                await retried._apply(entry.copy(), 0)
            self.assertEqual(self.controls.pending(), [command])
            for _ in range(2):
                restored = self.coordinator(journal)
                await restored.restore()
                restored.poll_controls()
                self.assertEqual(restored.commands[command.id][1:],
                                 ("rejected", {"reason": "session_ended"}))
                self.assertFalse(restored.slots)
                self.assertTrue(restored.queue.empty())
                self.assertEqual(journal.evidence()["records"], 1)
            self.assertEqual(self.controls.report()["commands"][0]["disposition"], "rejected")
            with self.assertRaisesRegex(JournalError, "Duplicate committed slot command"):
                await restored._apply({**entry, "sequence": 2}, 0)
            restored = self.coordinator(journal)
            await restored.restore()
            with self.assertRaisesRegex(ValueError, "Invalid slot command"):
                await restored._apply({**entry, "sequence": 2,
                                       "payload": {**asdict(command), "id": "bad",
                                                   "action": "unknown"}}, 0)

    def test_recorded_end_identity(self) -> None:
        identity: dict[str, Any] = {"experiment": "shared_feed_slots"}
        for value in [None, False, True, "1", math.nan, math.inf, -math.inf, 10**400]:
            with self.subTest(value=value), self.assertRaisesRegex(
                JournalError, "^Invalid shared-slot session end$"
            ):
                recorded_slot_end({**identity, "end_epoch": value})
        with self.assertRaisesRegex(JournalError, "^Invalid shared-slot session end$"):
            recorded_slot_end(identity)
        latest = math.nextafter(253402300800.0, -math.inf)
        for valid in [1, START.timestamp(), latest]:
            saved = journal_identity(100, valid, slot_control=self.spool)
            self.assertIs(recorded_slot_end(saved), valid)
        self.assertIsNone(recorded_slot_end({"capacity": True}))

    async def test_replay_preserves_subscription_watch_and_committed_exposure(self) -> None:
        await self.seed()
        await self.command(add("one", 100))
        await self.feed("selection", ["A"])
        await self.book("B", 1)
        await self.book("A", 2)
        await self.book("A", 4)
        await self.feed("selection", ["B"], 5)
        await self.book("B", 6, price=2)
        account = self.slots.slots["one"].runtime.account
        self.assertTrue(account.book.positions)
        self.assertGreater(account.reserved_cash, 0)
        self.assertEqual(self.slots.protected(), {"A", "B"})
        self.assertTrue(self.slots.protected().issubset(self.slots.desired))
        restored = self.coordinator(self.journal)
        self.addAsyncCleanup(restored.close)
        await restored.restore()
        self.assertEqual(restored.protected(), self.slots.protected())
        self.assertEqual(restored.desired, self.slots.desired)
        self.assertEqual(restored.slots["one"].runtime.checkpoint(),
                         self.slots.slots["one"].runtime.checkpoint())

    def test_kind_validation_precedes_shared_seed_handling(self) -> None:
        # An unknown string skips all current seed cases, so state equality alone cannot
        # distinguish validation before and after them.
        source = textwrap.dedent(inspect.getsource(SharedFeedSlots._prepare_cut))
        tree = ast.parse(source)
        refusal = next(node for node in ast.walk(tree)
                       if isinstance(node, ast.Constant)
                       and node.value == "Unknown shared-slot event")
        seed_writes = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Subscript)
                       and isinstance(node.ctx, ast.Store) and isinstance(node.value, ast.Attribute)
                       and node.value.attr in {"seed", "feature_seed"}]
        self.assertLess(refusal.lineno, min(seed_writes))

    async def test_unknown_shared_events_fail_without_a_committed_cut(self) -> None:
        for kind in ("research_protection", "unknown_fixture"):
            for state in ("empty", "inactive", "active"):
                with self.subTest(kind=kind, state=state):
                    await self.check_unknown_event(kind, state)

    async def check_unknown_event(self, kind: str, state: str) -> None:
        identity = journal_identity(100, (START + timedelta(hours=1)).timestamp(),
                                    slot_control=self.spool)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (
                AdaptiveJournal.open(root / "journal", identity, resume=False) as journal,
                SlotControl.open(root / "control", initialize=True) as control,
            ):
                def coordinator() -> SharedFeedSlots:
                    return SharedFeedSlots(make_runtime, subscription_set, Mock(), journal, control)

                async def apply(slots: SharedFeedSlots, kind: str, payload: Any) -> None:
                    at = START.isoformat()
                    await slots._apply({"sequence": slots.consumed + 1, "kind": kind,
                                        "at": at, "received": at, "payload": payload}, 0)

                def snapshot(slots: SharedFeedSlots) -> tuple[Any, ...]:
                    return copy.deepcopy((
                        slots.consumed, slots.counts, slots.seed, slots.feature_seed,
                        slots.candidates, slots.desired, slots.protected(),
                        [(k, slot.state, slot.runtime.checkpoint())
                         for k, slot in slots.slots.items()],
                    ))

                live = coordinator()
                if state != "empty":
                    commands = [add("one", 100)]
                    if state == "inactive":
                        commands.append(SlotCommand("park", "park", "one"))
                    for cmd in commands:
                        control.submit(cmd, end_epoch=time.time() + 60)
                        await apply(live, "slot_command", asdict(cmd))
                await apply(live, "selection", ["A"])
                expected = snapshot(live)
                anchor = journal.evidence()
                with self.assertRaisesRegex(JournalError, "^Unknown shared-slot event$"):
                    await apply(live, kind, ["PRIVATE"])
                self.assertEqual(journal.evidence(), anchor)
                self.assertEqual(snapshot(live), expected)
                with self.assertRaisesRegex(JournalError, "fresh journal replay"):
                    await apply(live, "clock", None)
                await live.close()

                # Construct a correctly chained unknown cut that publish/consume cannot commit.
                journal.append({"sequence": live.consumed + 1, "kind": kind,
                                "at": START.isoformat(),
                                "received": START.isoformat(), "payload": ["PRIVATE"],
                                "outputs": {}, "checkpoints": {}})
                anchor = journal.evidence()
                restored = coordinator()
                with self.assertRaisesRegex(JournalError, "^Unknown shared-slot event$"):
                    await restored.restore()
                self.assertEqual(snapshot(restored), expected)
                self.assertEqual(journal.evidence(), anchor)
                with self.assertRaisesRegex(JournalError, "fresh journal replay"):
                    await apply(restored, "clock", None)
                await restored.close()

    async def test_known_shared_events_before_and_after_slot_creation(self) -> None:
        for active in (False, True):
            if active:
                await self.command(add("one", 100), 1)
            await self.seed()
            await self.feed("fx", {"midRate": 1300}, 1)
            await self.book("A", 1)
            await self.feed("policy_review", None, 1)
            await self.feed("slot_review", ["one", None], 1)
            await self.feed("recovery_gap", None, 1)
            await self.feed("clock", None, 1)
        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        self.assertEqual(recovered.consumed, self.slots.consumed)
        self.assertEqual(recovered.slots["one"].runtime.checkpoint(),
                         self.slots.slots["one"].runtime.checkpoint())

    async def test_recurring_or_frozen_slot_refuses_targeted_review(self) -> None:
        for recurring in (True, False):
            with (
                self.subTest(recurring=recurring),
                tempfile.TemporaryDirectory() as tmp,
                AdaptiveJournal.open(Path(tmp) / "journal", self.identity, resume=False) as j,
            ):
                self.slots = self.coordinator(j)
                self.addAsyncCleanup(self.slots.close)
                self.slots.session_seeds = {} if recurring else None
                source = "source-" + str(recurring)
                await self.command(add(source, 100))
                target = source
                if not recurring:
                    target = "branch"
                    await self.command(SlotCommand("branch", "branch", target, {
                        "source_slot": source, "source_account": "candidate",
                        "candidate": {**BASELINE, "policy": "rebound"},
                    }))
                before = j.evidence()
                with self.assertRaisesRegex(JournalError, "Frozen branch received"):
                    await self.feed("slot_review", [target, None])
                self.assertEqual(j.evidence(), before)

    async def test_protection_stays_at_committed_cut_until_acknowledgement(self) -> None:
        await self.seed()
        await self.command(add("one", 100))
        original = self.journal.append_account_cut
        protected_at_append = []

        def append(entry: dict[str, Any], **kwargs: Any) -> None:
            protected_at_append.append(self.slots.protected())
            original(entry, **kwargs)

        with patch.object(self.journal, "append_account_cut", side_effect=append):
            await self.book("A", 1)
        self.assertEqual(protected_at_append, [set()])
        self.assertEqual(self.slots.protected(), {"A"})

    async def command(self, command: SlotCommand, offset: int = 0) -> None:
        self.controls.submit(command, end_epoch=time.time() + 60)
        await self.feed("slot_command", asdict(command), offset)

    async def seed(self) -> None:
        day = START.date().isoformat()
        await self.feed(
            "calendar",
            (
                day,
                {
                    "today": {
                        "date": day,
                        "regularMarket": {
                            "startTime": (START - timedelta(minutes=30)).isoformat(),
                            "endTime": (START + timedelta(hours=2)).isoformat(),
                        },
                    }
                },
            ),
        )
        await self.feed("selection", ["A", "B"])
        for symbol in ("A", "B"):
            await self.bars(symbol)

    async def bars(
        self,
        symbol: str,
        price: float = 9,
        step: float = 0.05,
        offset: int = 0,
        start: datetime = START,
    ) -> None:
        await self.feed(
            "feature",
            (
                symbol,
                [
                    {
                        "timestamp": (start - timedelta(minutes=15 - i)).isoformat(),
                        "closePrice": price + i * step,
                        "highPrice": price + i * step,
                    }
                    for i in range(16)
                ],
            ),
            offset,
        )

    async def book(self, symbol: str, offset: int, price: float = 10.0) -> None:
        await self.feed(
            "book",
            (
                symbol,
                {
                    "timestamp": (START + timedelta(seconds=offset)).isoformat(),
                    "currency": "USD",
                    "asks": [{"price": str(price), "volume": "100"}],
                    "bids": [{"price": str(price - 0.01), "volume": "100"}],
                },
            ),
            offset,
        )

    async def test_publish_refuses_invalid_book_receipts_without_changing_state(self) -> None:
        await self.seed()
        await self.command(add("one", 100))
        await self.book("A", 1)
        run = self.slots.slots["one"].runtime
        at = (START + timedelta(seconds=1)).isoformat()

        def snapshot() -> tuple[Any, ...]:
            return (
                self.slots.sequence, self.slots.queue.qsize(), self.slots.max_queue,
                self.slots.status(at), run.counts.copy(), run.book_delivered.copy(),
                run.checkpoint(), pickle.dumps(run.accounts),
                read_status(self.path), list(self.journal.events()),
            )

        before = snapshot()
        for args, message in (
            ({}, "Book publication requires its observation receipt"),
            ({"received": "malformed"}, "Invalid isoformat string: 'malformed'"),
            ({"received": "2026-11-04T15:00:01"}, "Timestamp requires timezone"),
        ):
            with self.subTest(args=args):
                with self.assertRaises(ValueError) as caught:
                    self.slots.publish("book", ("A", run.books["A"]), **args)
                self.assertEqual(str(caught.exception), message)
                self.assertEqual(snapshot(), before)

    async def test_publish_preserves_book_receipt_through_paired_dispatch(self) -> None:
        await self.seed()
        await self.command(add("one", 100))
        await self.book("A", 1)
        run = self.slots.slots["one"].runtime
        receipt = (START + timedelta(seconds=2)).isoformat()
        processing = (START + timedelta(seconds=3)).isoformat()
        book = {**run.books["A"], "timestamp": receipt}
        with (
            patch("tools.shared_feed_slots.now", return_value=processing),
            patch.object(run, "_apply_accounts", wraps=run._apply_accounts) as dispatch,
        ):
            self.slots.publish("book", ("A", book), received=receipt)
            sequence = self.slots.sequence
            self.slots.publish("clock", None)
            consumer = asyncio.create_task(self.slots.consume())
            try:
                await asyncio.wait_for(self.slots.queue.join(), 3)
            finally:
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)
        observed, clock = list(self.journal.events())[-2:]
        self.assertEqual((observed["kind"], observed["sequence"], observed["payload"]),
                         ("book", sequence, ["A", book]))
        self.assertEqual((observed["received"], observed["at"]), (receipt, processing))
        self.assertEqual((clock["kind"], clock["received"]), ("clock", processing))
        roles = []
        for dispatched in dispatch.await_args_list:
            seq, actions = dispatched.args
            if seq == sequence:
                for role, action in actions.items():
                    roles.append(role)
                    self.assertEqual(action.kind, "book")
                    self.assertEqual(action.published_at, receipt)
                    self.assertEqual(action.payload["book"], book)
                    self.assertEqual(action.payload["source_received_at"], receipt)
                    self.assertEqual(action.payload["received_at"], processing)
        self.assertCountEqual(roles, ["incumbent", "candidate"])

    async def test_clock_rollback_skips_book_and_preserves_shared_replay(self) -> None:
        await self.seed()
        await self.command(add("small", 100))
        await self.command(add("large", 200))
        await self.book("A", 2)
        await self.feed("clock", None, 0)
        await self.book("A", 1)
        await self.book("A", 3)
        restored = self.coordinator(self.journal)
        self.addAsyncCleanup(restored.close)
        await restored.restore()
        for slot_id, slot in restored.slots.items():
            self.assertEqual(slot.runtime.book_delivered, {"incumbent": 2, "candidate": 2})
            self.assertEqual(
                slot.runtime.checkpoint(), self.slots.slots[slot_id].runtime.checkpoint()
            )

    async def test_net_target_candidate_replays_entry_block_and_owner(self) -> None:
        await self.seed()
        await self.feed(
            "feature",
            (
                "A",
                [
                    {
                        "timestamp": (START - timedelta(minutes=15 - i)).isoformat(),
                        "closePrice": price,
                        "highPrice": price,
                    }
                    for i, price in enumerate([11.0] * 10 + [9.0] * 5 + [10.0])
                ],
            ),
        )
        await self.command(
            SlotCommand(
                "test-net-target",
                "add",
                "comparison",
                {
                    "capital": 100,
                    "incumbent": BASELINE,
                    "candidate": {**BASELINE, "policy": REBOUND_NET_TARGET},
                },
            ),
        )
        await self.book("A", 1, price=10.35)
        runtime = self.slots.slots["comparison"].runtime
        candidate = runtime.accounts["candidate"]
        self.assertEqual(candidate.decisions[-1]["blocked_reason"], NET_TARGET_BLOCKED)
        self.assertEqual(candidate.pending, {})
        await self.book("A", 2, price=10.1)
        await self.book("A", 4, price=10.1)
        self.assertEqual(candidate.owners[runtime.ids["A"]][0], REBOUND_NET_TARGET)

        restored = self.coordinator(self.journal)
        self.addAsyncCleanup(restored.close)
        await restored.restore()
        restored_runtime = restored.slots["comparison"].runtime
        self.assertEqual(restored_runtime.checkpoint(), runtime.checkpoint())
        self.assertEqual(restored_runtime.accounts["candidate"].summary(), candidate.summary())

    async def test_add_stop_replay_keeps_independent_ledgers_and_last_marks(self) -> None:
        await self.seed()
        self.assertEqual(self.slots.desired, [])
        await self.command(add("small", 100))
        await self.book("A", 1)
        await self.command(add("large", 200), 2)
        self.assertEqual(self.slots.capital, 200)
        self.assertEqual(self.slots.slots["large"].runtime.account.intents, [])
        await self.book("A", 3)
        await self.book("A", 5)
        await self.book("B", 6, price=2)
        small = self.slots.slots["small"].runtime
        large = self.slots.slots["large"].runtime
        self.assertIn("A", self.slots.protected())
        self.assertGreater(small.account.reserved_cash, 0)
        self.assertGreater(large.account.reserved_cash, 0)
        small_mark = small.account.prices.copy()
        await self.command(SlotCommand("stop", "stop", "small"), 7)
        self.assertEqual(small.account.reserved_cash, 0)
        self.assertEqual(small.account.outcomes[-1]["status"], "slot_stopped")
        self.assertTrue(small.account.book.positions)
        self.assertEqual(small.account.prices, small_mark)
        self.assertTrue(small.status()["comparison"]["inputs_aligned"])
        self.assertTrue(large.status()["comparison"]["inputs_aligned"])
        stopped = small.checkpoint()
        await self.book("B", 8, price=2)
        self.assertEqual(small.checkpoint(), stopped)
        self.assertNotEqual(small.checkpoint(), large.checkpoint())
        await self.command(add("small", 500, "reuse"), 9)
        self.assertEqual(self.controls.report()["commands"][-1]["disposition"], "rejected")
        self.assertEqual(self.slots.capital, 200)

        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        self.assertEqual(recovered.slots["small"].state, "stopped")
        self.assertEqual(recovered.slots["small"].runtime.checkpoint(), stopped)
        self.assertEqual(recovered.slots["large"].runtime.checkpoint(), large.checkpoint())
        cursor = read_status(self.path)["cursor"]
        await recovered.marker("recovery_gap", (START + timedelta(seconds=10)).isoformat())
        self.assertEqual(read_status(self.path)["cursor"], cursor)
        self.assertEqual(recovered.slots["small"].runtime.checkpoint(), stopped)

    async def test_recovery_acknowledges_already_committed_command(self) -> None:
        command = add("one", 100)
        self.controls.submit(command, end_epoch=time.time() + 60)
        with (
            patch.object(self.controls, "record", side_effect=OSError("lost projection")),
            self.assertRaises(OSError),
        ):
            await self.feed("slot_command", asdict(command))
        self.assertEqual(self.controls.pending(), [command])

        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        recovered.poll_controls()
        self.assertTrue(recovered.queue.empty())
        self.assertEqual(self.controls.pending(), [])
        self.assertEqual(recovered.slots["one"].state, "active")
        self.assertEqual(read_status(self.path)["cursor"], 1)

    async def test_branch_inherits_holdings_reservations_and_replays_once(self) -> None:
        await self.seed()
        await self.command(add("source", 100))
        await self.book("A", 1)
        await self.book("A", 3)
        await self.book("B", 4, price=2)
        source = self.slots.slots["source"].runtime.accounts["candidate"]
        self.assertTrue(source.book.positions)
        self.assertGreater(source.reserved_cash, 0)
        branch = SlotCommand(
            "cut",
            "branch",
            "comparison",
            {
                "source_slot": "source",
                "source_account": "candidate",
                "candidate": {**BASELINE, "policy": "rebound"},
            },
        )
        self.controls.submit(branch, end_epoch=time.time() + 60)
        cut = self.slots.consumed
        with (
            patch.object(self.controls, "record", side_effect=OSError("lost projection")),
            self.assertRaises(OSError),
        ):
            await self.feed("slot_command", asdict(branch), 5)
        copied = self.slots.slots["comparison"].runtime
        for account in copied.accounts.values():
            self.assertEqual(account.summary(), source.summary())
            self.assertEqual(account.book.trades, source.book.trades)
            self.assertIsNot(account.book.trades, source.book.trades)
            self.assertIsNot(account.context, source.context)
            self.assertEqual(account.pending, source.pending)
            self.assertIsNot(account.pending, source.pending)
            self.assertEqual(account.owner_policy_versions, source.owner_policy_versions)
            self.assertEqual(account._workers, {})
        self.assertEqual(copied.account.policy, "trend")
        self.assertEqual(copied.accounts["candidate"].policy, "rebound")
        self.assertEqual(copied.accounts["candidate"].entry_policy_version, 1)
        lineage = self.slots.slots["comparison"].lineage
        assert lineage is not None
        self.assertEqual(lineage["through_sequence"], cut)

        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        recovered.poll_controls()
        self.assertTrue(recovered.queue.empty())
        self.assertEqual(self.controls.pending(), [])
        self.assertEqual(recovered.slots["comparison"].runtime.checkpoint(), copied.checkpoint())
        recovered.enable_reviews(Settings(Path("."), {}))
        self.assertIsNone(recovered.slots["comparison"].runtime.review_settings)
        await recovered.quiesce_reviews()

        self.slots = recovered
        await self.feed("selection", [], 6)
        self.assertCountEqual(recovered.desired, ["A", "B"])
        await self.book("B", 7, price=2)
        for account in recovered.slots["comparison"].runtime.accounts.values():
            self.assertEqual(account.owner_policy_versions[1], 0)
            self.assertEqual(account.reserved_cash, 0)
        self.assertGreater(source.reserved_cash, 0)
        await self.feed("selection", ["C"], 8)
        await self.bars("C", 0.4, 0.005, 8)
        await self.book("C", 9, price=0.5)
        comparison = recovered.slots["comparison"].runtime
        symbol = comparison.ids["C"]
        self.assertIn(symbol, comparison.account.pending)
        self.assertNotIn(symbol, comparison.accounts["candidate"].pending)

    async def test_stale_source_branch_rejects_at_cut_and_replays_the_rejection(self) -> None:
        await self.seed()
        source = add("source", 100)
        assert source.spec is not None
        source.spec["incumbent"] = {**BASELINE, "policy": "rebound"}
        await self.command(source)
        await self.book("A", 1)
        await self.book("A", 3)
        runtime = self.slots.slots["source"].runtime
        self.assertFalse(runtime.account.book.positions)
        self.assertTrue(runtime.accounts["candidate"].book.positions)
        self.assertTrue(runtime.accounts["candidate"].quote_health()["comparison_eligible"])

        branch = SlotCommand(
            "cut",
            "branch",
            "comparison",
            {
                "source_slot": "source",
                "source_account": "candidate",
                "candidate": {**BASELINE, "policy": "rebound"},
            },
        )
        await self.command(branch, 64)
        _, disposition, detail = self.slots.commands["cut"]
        self.assertEqual(disposition, "rejected")
        self.assertEqual(detail["reason"], "source_account_quote_ineligible")
        self.assertEqual(detail["comparison_exclusions"][0]["age_seconds"], 61)
        self.assertNotIn("comparison", self.slots.slots)
        self.assertTrue(
            runtime.account.quote_health(detail["quote_health_as_of"])["comparison_eligible"]
        )

        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        self.assertEqual(recovered.commands["cut"], self.slots.commands["cut"])

    async def test_shared_held_recovery_deduplicates_and_replays_source_time(self) -> None:
        await self.seed()
        for slot_id in ("one", "two"):
            await self.command(add(slot_id, 100))
        await self.book("A", 1)
        await self.book("A", 3)
        accounts = [
            account for _, slot in self.slots.active() for account in slot.runtime.accounts.values()
        ]
        self.assertTrue(all(account.book.positions for account in accounts))
        offset = 64
        attempts: dict[str, float] = {}
        raw = StringIO()
        old_book = {
            "timestamp": (START + timedelta(seconds=3)).isoformat(),
            "currency": "USD",
            "asks": [{"price": "10", "volume": "100"}],
            "bids": [{"price": "9.99", "volume": "100"}],
        }
        fresh_book = {**old_book, "timestamp": (START + timedelta(seconds=76)).isoformat()}
        client = Mock(spec=MarketClient)
        client.book.side_effect = [old_book, ApiError("Rate limit", status=429, retry_at=102), fresh_book]

        async def failure(symbol: str, error: ApiError) -> None:
            self.assertEqual(symbol, "A")
            await wait_for_rest_cooldown(error, 100)

        async def fetch(symbol: str) -> None:
            await fetch_rest_book(client, symbol, raw, self.slots.publish, failure, repair=True)
            if not self.slots.queue.empty():
                entry, _ = self.slots.queue.get_nowait()
                entry["at"] = (START + timedelta(seconds=offset)).isoformat()
                await self.slots._apply(entry, 0)
                self.slots.queue.task_done()

        with (
            patch("tools.run_async_live_validation.now") as now,
            patch("tools.shared_feed_slots.now", side_effect=lambda: now()),
            patch("tools.run_async_live_validation.time") as clock,
            patch("tools.run_async_live_validation.asyncio.sleep") as sleep,
        ):
            now.side_effect = lambda: (START + timedelta(seconds=offset)).isoformat()
            clock.time.return_value = 100
            clock.monotonic.side_effect = lambda: float(offset)
            await recover_held_quotes(self.slots, fetch, attempts, 100)
            client.book.assert_called_once_with("A")
            self.assertEqual(self.slots.stale_held_symbols(now()), {"A"})
            self.assertEqual(
                [account.times[0] for account in accounts],
                [(START + timedelta(seconds=3)).isoformat()] * 4,
            )
            await recover_held_quotes(self.slots, fetch, attempts, 100)
            client.book.assert_called_once_with("A")

            offset = 70
            await recover_held_quotes(self.slots, fetch, attempts, 100)
            sleep.assert_awaited_once_with(2)
            self.assertEqual(self.slots.stale_held_symbols(now()), {"A"})
            self.assertEqual(len(raw.getvalue().splitlines()), 1)

            offset = 76
            await recover_held_quotes(self.slots, fetch, attempts, 100)
            self.assertEqual(self.slots.stale_held_symbols(now()), set())
            self.assertTrue(all(account.times[0] == now() for account in accounts))
            await recover_held_quotes(self.slots, fetch, attempts, 100)
            self.assertEqual(client.book.call_args_list, [call("A")] * 3)

        rows = [json.loads(line) for line in raw.getvalue().splitlines()]
        self.assertEqual([row["result"] for row in rows], [old_book, fresh_book])
        self.assertTrue(all(row["purpose"] == "held_quote_recovery" for row in rows))

        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        for slot_id, slot in self.slots.active():
            restored = recovered.slots[slot_id].runtime
            self.assertEqual(
                [account.summary() for account in restored.accounts.values()],
                [account.summary() for account in slot.runtime.accounts.values()],
            )

    async def test_invalid_branch_options_do_not_enter_command_spool(self) -> None:
        invalid = SlotCommand(
            "invalid",
            "branch",
            "comparison",
            {"source_slot": "source", "source_account": "candidate", "candidate": {}},
        )
        with self.assertRaises(ValueError):
            self.controls.submit(invalid, end_epoch=time.time() + 60)
        self.assertEqual(self.controls.report()["commands"], [])
        self.assertEqual(self.slots.slots, {})

    async def test_sealed_session_replays_full_accounts_into_next_session(self) -> None:
        root = self.path.parent
        prior_path = root / "prior.sqlite"
        prior_identity = {
            "experiment": "shared_feed_slots",
            "execution_liquidity_version": 3,
            "campaign_seeds": {},
            "end_epoch": (START + timedelta(hours=1)).timestamp(),
        }
        prior_journal = self.enterContext(
            AdaptiveJournal.open(prior_path, prior_identity, resume=False)
        )
        self.slots = SharedFeedSlots(
            make_runtime,
            subscription_set,
            lambda *_args, **_kwargs: None,
            prior_journal,
            self.controls,
            session_seeds={},
        )
        self.addAsyncCleanup(self.slots.close)
        await self.seed()
        await self.command(add("one", 100))
        await self.book("A", 1)
        await self.book("A", 3)
        await self.book("B", 4, price=2)
        await self.book("B", 6, price=2)
        await self.bars("A", 9, -0.05, 7)
        await self.book("A", 8, price=7)
        await self.book("A", 10, price=7)
        await self.bars("A", 7, 0.05, 11)
        await self.book("A", 12, price=7)
        await self.command(SlotCommand("reject-park", "park", "one"), 12)
        self.assertEqual(
            self.controls.report()["commands"][-1]["detail"]["reason"], "slot_has_exposure"
        )
        await self.command(add("flat", 120), 12)
        await self.command(SlotCommand("park-flat", "park", "flat"), 12)
        self.assertEqual(self.slots.slots["flat"].state, "parked")
        flat = self.slots.slots["flat"].runtime
        await self.slots.marker("session_close", (START + timedelta(seconds=13)).isoformat())
        prior_journal.complete()
        prior = self.slots.slots["one"].runtime
        self.assertTrue(prior.account.book.positions)
        self.assertLess(prior.account.book.realized, 0)
        self.assertGreater(prior.account.reserved_cash, 0)

        seed = {
            "journal": str(prior_path),
            "slot_id": "one",
            "chain_sha256": prior_journal.evidence()["chain_sha256"],
        }
        seeds = {"one": seed, "flat": {**seed, "slot_id": "flat"}}
        next_end = (START + timedelta(days=1, hours=1)).timestamp()
        identity = {
            **prior_identity,
            "campaign_seeds": seeds,
            "end_epoch": next_end,
        }

        def runtime_at(capital: float, record: Any, end: float) -> Runtime:
            return Runtime(
                capital,
                record,
                profile="broker-constrained",
                adaptive=True,
                end_epoch=end,
            )

        self.controls = self.enterContext(
            SlotControl.open(root / "next-control.sqlite", initialize=True)
        )
        journal = self.enterContext(
            AdaptiveJournal.open(root / "next.sqlite", identity, resume=False)
        )

        def next_slots(next_seeds: dict[str, Any]) -> SharedFeedSlots:
            return SharedFeedSlots(
                lambda capital, record: runtime_at(capital, record, next_end),
                subscription_set,
                lambda *_args, **_kwargs: None,
                journal,
                self.controls,
                session_seeds=next_seeds,
            )

        wrong_source = next_slots({"one": {**seed, "chain_sha256": "0" * 64}})
        with self.assertRaisesRegex(RuntimeError, "different hash"):
            await wrong_source.load_predecessors(runtime_at)
        for version in (None, 1, -1):
            old_identity = dict(prior_identity)
            if version is None:
                del old_identity["execution_liquidity_version"]
            else:
                old_identity["execution_liquidity_version"] = version
            old_path = root / f"prior-version-{version}.sqlite"
            with AdaptiveJournal.open(old_path, old_identity, resume=False) as old:
                old.complete()
                old_seed = {**seed, "journal": str(old_path),
                            "chain_sha256": old.evidence()["chain_sha256"]}
            incompatible = next_slots({"one": old_seed})
            with self.assertRaisesRegex(RuntimeError, "Predecessor campaign identity"):
                await incompatible.load_predecessors(runtime_at)
        with AdaptiveJournal.open(root / "late.sqlite", identity, resume=False) as late:
            closed = SharedFeedSlots(
                lambda capital, record: runtime_at(capital, record, next_end),
                subscription_set, Mock(), late, self.controls, session_seeds=seeds,
            )
            await closed.load_predecessors(runtime_at)
            checkpoint = closed.predecessors["one"].runtime.checkpoint()
            self.assertTrue(closed.predecessors["one"].runtime.account.pending)
            command = add("one", 100, "late-continuation")
            self.controls.submit(command, end_epoch=time.time() + 60)
            at = datetime.fromtimestamp(next_end, UTC).isoformat()
            await closed._apply({"sequence": 1, "kind": "slot_command", "at": at,
                                 "received": at, "payload": asdict(command)}, 0)
            self.assertEqual(closed.commands[command.id][1:],
                             ("rejected", {"reason": "session_ended"}))
            self.assertEqual(closed.predecessors["one"].runtime.checkpoint(), checkpoint)
            self.assertFalse(closed.slots)
            await closed.close()
        self.slots = next_slots(seeds)
        self.addAsyncCleanup(self.slots.close)
        await self.slots.load_predecessors(runtime_at)
        self.slots.enable_reviews(Settings(Path("."), {}))
        await self.command(add("one", 999, "wrong-capital"), offset=86_400)
        self.assertNotIn("one", self.slots.slots)
        await self.command(add("one", 100), offset=86_400)
        await self.command(add("flat", 120), offset=86_400)
        resumed = self.slots.slots["one"].runtime
        self.assertEqual(resumed.checkpoint(), prior.checkpoint())
        self.assertEqual(self.slots.slots["flat"].runtime.checkpoint(), flat.checkpoint())
        self.assertEqual(self.slots.slots["flat"].state, "active")
        self.assertIsNone(resumed.review_settings)
        self.assertCountEqual(self.slots.protected(), ["A", "B"])
        await self.feed("clock", None, 86_401)
        self.assertEqual(resumed.account.reserved_cash, 0)
        self.assertEqual(resumed.account.outcomes[-1]["status"], "expired")
        self.assertGreater(prior.account.reserved_cash, 0)
        await self.book("A", 86_402, price=7)
        self.assertEqual(resumed.counts["outside_regular_session"], 1)
        self.assertEqual(resumed.account.reserved_cash, 0)
        next_start = START + timedelta(days=1)
        day = next_start.date().isoformat()
        await self.feed(
            "calendar",
            (
                day,
                {
                    "today": {
                        "date": day,
                        "regularMarket": {
                            "startTime": (next_start - timedelta(minutes=30)).isoformat(),
                            "endTime": (next_start + timedelta(hours=2)).isoformat(),
                        },
                    }
                },
            ),
            86_403,
        )
        await self.feed("selection", ["A", "B"], 86_403)
        await self.bars("A", 7, 0.05, 86_403, next_start)
        await self.book("A", 86_404, price=7)
        self.assertGreater(resumed.account.reserved_cash, 0)
        await self.book("A", 86_406, price=7)
        self.assertIn(resumed.ids["A"], resumed.account.book.positions)

        restored = next_slots(seeds)
        self.addAsyncCleanup(restored.close)
        await restored.load_predecessors(runtime_at)
        await restored.restore()
        self.assertEqual(restored.slots["one"].runtime.checkpoint(), resumed.checkpoint())

    async def test_review_is_slot_scoped_and_committed_before_external_call(self) -> None:
        self.slots.enable_reviews(Settings(Path("."), {}))
        await self.seed()
        await self.command(add("one", 100))
        await self.command(add("two", 150))
        reviewed: list[float] = []

        async def propose(_settings: Any, payload: dict[str, Any], _model: str) -> dict[str, Any]:
            reviewed.append(payload["accounts"]["candidate"]["cash_usd"])
            evidence = payload["evidence_sequence"]
            self.assertTrue(any(row.get("sequence") == evidence for row in self.journal.events()))
            return {"action": "change", "reason": "synthetic", **BASELINE, "allocation": "priority"}

        with (
            patch("tools.run_async_live_validation.propose", side_effect=propose),
            patch("tools.run_async_live_validation.time.time", return_value=START.timestamp()),
        ):
            await self.book("A", 1)
            await asyncio.gather(
                *(
                    task
                    for _, slot in self.slots.active()
                    if (task := slot.runtime.review_task) is not None
                )
            )
            self.assertCountEqual(reviewed, [100, 150])
            review_entry, _ = self.slots.queue.get_nowait()
            # A result for slot one leaves the other candidate untouched until its own result.
            self.assertEqual(review_entry["payload"][0], "one")
            review_entry["at"] = (START + timedelta(seconds=2)).isoformat()
            await self.slots._apply(review_entry, 0)
            one = self.slots.slots["one"].runtime
            two = self.slots.slots["two"].runtime
            self.assertEqual(one.accounts["candidate"].allocation, "priority")
            self.assertEqual(two.accounts["candidate"].allocation, "equal")

        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        self.assertEqual(
            recovered.slots["one"].runtime.accounts["candidate"].allocation, "priority"
        )
        self.assertEqual(recovered.slots["two"].runtime.accounts["candidate"].allocation, "equal")
        self.assertEqual(recovered.status()["ai_calls"], 2)
        self.assertIsNone(recovered.slots["two"].runtime.review_task)
        self.slots = recovered
        recovered.enable_reviews(Settings(Path("."), {}))
        with patch("tools.run_async_live_validation.propose", new_callable=AsyncMock) as request:
            await self.book("A", 1)
            await asyncio.sleep(0)
        request.assert_not_called()

    async def test_partial_fanout_is_discarded_on_recovery(self) -> None:
        await self.seed()
        await self.command(add("one", 100))
        await self.command(add("two", 150))
        one = self.slots.slots["one"].runtime
        two = self.slots.slots["two"].runtime
        checkpoints = one.checkpoint(), two.checkpoint()
        before = read_status(self.path)
        with (
            patch.object(two, "_consume_event", side_effect=OSError("second slot failed")),
            self.assertRaises(OSError),
        ):
            await self.book("A", 1)
        self.assertNotEqual(one.checkpoint(), checkpoints[0])
        self.assertEqual(read_status(self.path), before)

        recovered = self.coordinator(self.journal)
        self.addAsyncCleanup(recovered.close)
        await recovered.restore()
        self.assertEqual(
            tuple(slot.runtime.checkpoint() for _, slot in recovered.active()), checkpoints
        )

    async def test_nonrecurring_final_cancel_uses_account_cut_and_preserves_marker_time(self) -> None:
        await self.seed()
        await self.command(add("ordinary", 100))
        runtime = self.slots.slots["ordinary"].runtime
        end = START + timedelta(seconds=30)
        runtime.end_epoch = end.timestamp()
        await self.book("A", 1)
        await self.feed("clock", None, 32)
        marker = (START + timedelta(seconds=34)).isoformat()
        await self.slots.marker("final_advance", marker)

        slot = self.slots.slots["ordinary"]
        self.assertEqual((slot.state, slot.stopped_at), ("completed", marker))
        for account in runtime.accounts.values():
            self.assertEqual(account.last_at, end.isoformat())
            self.assertEqual(account.reserved_cash, 0)
            self.assertFalse(account.pending)
            self.assertFalse(account.book.trades)
            self.assertEqual(account.book.cash, 100)
            self.assertEqual(account.summary(end.isoformat())["outcomes"], [
                {"intent_id": "live:1", "at": end.isoformat(), "status": "slot_stopped"},
            ])
        self.assertEqual(self.slots.status()["shared_slots"][0]["stopped_at"], marker)

    async def test_cutoff_cancels_in_flight_review_and_keeps_terminal_evidence(self) -> None:
        self.slots.enable_reviews(Settings(Path("."), {}))
        await self.seed()
        await self.command(add("one", 100))
        began = asyncio.Event()

        async def propose(*_args: Any) -> Any:
            began.set()
            await asyncio.Future()

        with (
            patch("tools.run_async_live_validation.propose", side_effect=propose),
            patch("tools.run_async_live_validation.time.time", return_value=START.timestamp()),
        ):
            await self.book("A", 1)
            await asyncio.wait_for(began.wait(), 1)
            await self.slots.quiesce_reviews()
            self.slots.check_reviews()
            await self.slots.marker("final_advance", (START + timedelta(seconds=2)).isoformat())
        self.assertEqual(self.slots.slots["one"].state, "completed")
        self.assertEqual(self.slots.slots["one"].runtime.account.reserved_cash, 0)
        self.assertEqual(self.slots.status()["ai_calls"], 1)
