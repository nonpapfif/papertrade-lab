"""Subscription transitions with deterministic provider frames and a monotonic clock."""

import asyncio
import json
import unittest
from io import StringIO
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

from papertrade.api import ApiError
from tools.market_stream import receive_market_stream


def topics(symbol: str) -> list[str]:
    return [f"trade:us:{symbol}", f"orderbook:us:{symbol}"]


def ack(n: int, accepted: list[str], refused: list[str] | None = None) -> dict[str, Any]:
    return {
        "type": "subscriptions",
        "id": f"req-{n}",
        "subscribed": accepted,
        "rejected": [
            {"target": t, "code": "stock-not-found", "message": "private"} for t in refused or []
        ],
    }


def frame(topic: str) -> dict[str, Any]:
    return {"type": "message", "topic": topic, "data": {"value": "private"}}


class SubscriptionTests(unittest.IsolatedAsyncioTestCase):
    async def play(
        self,
        script: list[Any],
        *,
        protected: set[str] | None = None,
        symbol: str = "A",
        protect_on_publish: str | None = None,
    ) -> None:
        tick = 100.0
        self.target = Mock(desired=[symbol])
        self.target.protected.return_value = protected or set()
        if protect_on_publish:
            self.target.publish.side_effect = lambda *args, **kwargs: (
                self.target.protected.return_value.add(protect_on_publish)
            )
        self.gateway = Mock()
        self.gateway.ingest_book.return_value = SimpleNamespace(
            payload={},
            published_sequence=1,
            source_identity="fixture",
        )
        self.raw = StringIO()
        self.audit = Mock()
        self.stats: dict[str, Any] = {"connections": 0, "acks": [], "faults": []}
        self.sent = AsyncMock()
        steps = iter(script)

        async def recv() -> str:
            nonlocal tick
            item = next(steps, None)
            if item is None:
                tick = 201
                return '{"type":"pong"}'
            tick += 1
            if isinstance(item, tuple):
                desired, item = item
                if isinstance(desired, int):
                    tick += desired
                elif isinstance(desired, set):
                    self.target.protected.return_value = desired
                else:
                    self.target.desired = desired
            if isinstance(item, int):
                tick += item
                return '{"type":"pong"}'
            return json.dumps(item)

        conn = AsyncMock()
        self.recv = AsyncMock(side_effect=recv)
        conn.__aenter__.return_value = Mock(send=self.sent, recv=self.recv, close=AsyncMock())

        async def backoff(delay: float) -> None:
            nonlocal tick
            tick += delay

        with (
            patch("tools.market_stream.connect_market_stream", return_value=conn),
            patch("tools.market_stream.time", SimpleNamespace(monotonic=lambda: tick)),
            patch("tools.market_stream.asyncio.sleep", backoff),
        ):
            await receive_market_stream(
                self.target,
                self.gateway,
                market="US",
                token="fixture",
                deadline=200,
                started=100,
                duration=100,
                adaptive=True,
                raw=self.raw,
                stats=self.stats,
                record=Mock(),
                resync=asyncio.Event(),
                audit=self.audit,
                clock=lambda: f"{tick:g}",
            )

    def used(self) -> list[str]:
        return [
            row["frame"]["topic"]
            for line in self.raw.getvalue().splitlines()
            if "frame" in (row := json.loads(line))
        ]

    async def test_initial_frames_cannot_publish(self) -> None:
        trade, book = topics("A")
        await self.play([frame(book), frame(book), frame(trade), ack(1, topics("A")), frame(book)])
        self.assertEqual(self.used(), [book])
        self.assertEqual(self.stats["ignored_market_frames"], {"before_first_ack": 3})
        self.assertEqual(self.stats["market_messages"], 1)
        self.gateway.ingest_book.assert_called_once_with(
            "US",
            "A",
            {"value": "private"},
            received_time="105",
        )
        self.target.publish.assert_called_once()
        self.assertEqual(self.audit.report_exception.call_count, 1)

    async def test_protection_grows_while_replacement_is_pending(self) -> None:
        await self.play([
            ack(1, topics("A")), (["B"], 0), ({"A"}, ack(2, topics("B"))),
            (["A", "B"], 0), ack(3, topics("A") + topics("B")),
        ])
        _, pending, recovered = self.stats["acks"]
        self.assertEqual(pending["protected_at_declaration"], [])
        self.assertEqual(pending["protected"], ["A"])
        self.assertEqual(recovered["protected_at_declaration"], ["A"])
        self.assertIn("A", recovered["symbols"])

    async def test_replacement_and_whole_failure(self) -> None:
        a, b, c = topics("A"), topics("B"), topics("C")
        fail = {"type": "error", "id": "req-3", "error": {"code": "no-codes", "message": "private"}}
        await self.play(
            [
                (["A", "B"], ack(1, a)),
                frame(a[1]),
                frame(b[1]),
                ack(2, a + b),
                (["B", "C"], frame(b[0])),
                frame(a[1]),
                frame(c[0]),
                frame(b[1]),
                fail,
                frame(a[1]),
                frame(c[1]),
            ]
        )
        self.assertEqual(self.used(), [a[1], b[0], b[1], a[1]])
        self.assertEqual(self.stats["ignored_market_frames"]["awaiting_topic_ack"], 2)
        self.assertEqual(self.sent.await_count, 4)

    async def test_removed_topic_stays_inactive_after_replacement_ack(self) -> None:
        a, b = topics("A"), topics("B")
        await self.play(
            [
                (["B"], ack(1, a)),
                frame(a[1]),
                frame(b[0]),
                ack(2, b),
                frame(a[0]),
                frame(a[1]),
                frame(b[1]),
            ]
        )
        self.assertEqual(self.used(), [b[1]])
        self.assertEqual(
            self.stats["ignored_market_frames"],
            {
                "late_removed_topic": 3,
                "awaiting_topic_ack": 1,
            },
        )
        self.assertEqual(self.audit.report_exception.call_count, 2)
        self.assertEqual(self.sent.await_count, 3)

    async def test_partial_and_protected_rejections(self) -> None:
        a, b = topics("A"), topics("B")
        for rejected in ([a[0]], [a[1]], a):
            reply = ack(2, b + [t for t in a if t not in rejected], rejected)
            script = [(["A", "B"], ack(1, a)), reply, *map(frame, a + b)]
            with self.subTest(rejected=rejected):
                await self.play(script)
                self.assertEqual(self.used(), b)
                self.assertEqual(self.stats["acks"][-1]["symbols"], ["B"])
                self.assertEqual(
                    self.stats["subscription_rejection_codes"], {"stock-not-found": len(rejected)}
                )
                self.assertEqual(self.sent.await_count, 3)
                with self.assertRaises(ApiError) as caught:
                    await self.play(script, protected={"A"})
                self.assertEqual(caught.exception.code, "protected_subscription_rejected")
                self.assertEqual(self.used(), [])

    async def test_reconnect_drops_ack_and_old_response(self) -> None:
        a = topics("A")
        shutdown = {"type": "error", "error": {"code": "server-shutdown", "message": "private"}}
        with self.assertRaisesRegex(ValueError, "subscription_id_mismatch"):
            await self.play([ack(1, a), shutdown, frame(a[1]), ack(1, a)])
        self.assertEqual(self.stats["connections"], 2)
        self.assertEqual(self.used(), [])
        self.gateway.ingest_book.assert_not_called()
        self.assertEqual(self.stats["ignored_market_frames"], {"before_first_ack": 1})

    async def test_unmatched_errors_do_not_restore(self) -> None:
        for request in ({}, {"id": "req-1"}):
            with self.subTest(request=request), self.assertRaises(ApiError):
                await self.play(
                    [
                        (["B"], ack(1, topics("A"))),
                        {
                            "type": "error",
                            **request,
                            "error": {"code": "no-codes", "message": "private"},
                        },
                    ]
                )
            self.assertEqual(self.used(), [])

    async def test_timeout_before_and_after_recv(self) -> None:
        for late in (20, (20, ack(1, topics("A")))):
            await self.play([late, ack(2, topics("A")), frame(topics("A")[1])])
            self.assertEqual(self.stats["connections"], 2)
            self.assertEqual(self.used(), [topics("A")[1]])

    async def test_rejection_sanitizes_reasons_and_requires_new_selection(self) -> None:
        denied = ack(1, [], topics("A"))
        denied["rejected"][0]["code"] = "private"
        await self.play([denied, frame(topics("A")[1]), frame(topics("A")[0])])
        self.assertEqual(self.stats["rejected_topics"], 2)
        self.assertEqual(
            self.stats["subscription_rejection_codes"], {"other": 1, "stock-not-found": 1}
        )
        self.assertNotIn("private", repr(self.stats))
        self.assertEqual(self.used(), [])
        self.assertEqual(self.stats["stream_symbols"], 0)
        self.assertEqual(self.sent.await_count, 2)

    async def test_duplicate_ack_after_completion(self) -> None:
        reply = ack(1, topics("A"))
        with self.assertRaisesRegex(ValueError, "subscription_id_mismatch"):
            await self.play([reply, reply])
        self.assertEqual(len(self.stats["acks"]), 1)

    async def test_protection_after_failed_declarations(self) -> None:
        a, b = topics("A"), topics("B")
        for prefix, n, symbol in (([], 1, "A"), ([(["A", "B"], ack(1, a))], 2, "B")):
            failure = {"type": "error", "id": f"req-{n}",
                       "error": {"code": "no-codes", "message": "fixture"}}
            for steps in ([({symbol}, failure)], [failure, ({symbol}, frame(a[1]))]):
                with self.subTest(steps=steps), self.assertRaises(ApiError) as caught:
                    await self.play(prefix + steps)
                self.assertEqual(caught.exception.code, "protected_subscription_rejected")
                self.assertEqual(self.used(), [])
            for old in (ack(n, a), failure):
                with self.subTest(old=old), self.assertRaises((ValueError, ApiError)):
                    await self.play(prefix + [(["B", "C"], failure), old])
                self.assertEqual(self.used(), [])
        await self.play([(["A", "B"], ack(1, a)), ({"B"}, frame(a[0])), ack(2, a + b), frame(b[1])])
        self.assertEqual(self.used(), [a[0], b[1]])

    async def test_new_protection_after_partial_and_covered_failure(self) -> None:
        a, b = topics("A"), topics("B")
        denied = ack(2, a, b)
        with self.assertRaises(ApiError):
            await self.play([(["A", "B"], ack(1, a)), denied, ({"B"}, frame(a[1]))])
        self.assertEqual(self.used(), [])
        failure = {"type": "error", "id": "req-3",
                   "error": {"code": "no-codes", "message": "fixture"}}
        await self.play([(["A", "B"], ack(1, a)), (["A"], ack(2, a + b)),
                         ({"A"}, failure), frame(a[1])])
        self.assertIsNone(self.stats["stream_coverage_problem"])
        self.assertEqual(self.used(), [a[1]])

    async def test_protected_check_before_another_receive(self) -> None:
        a = topics("A")
        failed = {"type": "error", "id": "req-2",
                  "error": {"code": "no-codes", "message": "fixture"}}
        with self.assertRaises(ApiError):
            await self.play([(["A", "B"], ack(1, a)), failed, frame(a[1]), frame(a[1])],
                            protect_on_publish="B")
        self.assertEqual(self.recv.await_count, 3)
        self.assertEqual(self.used(), [a[1]])

    async def test_invalid_acknowledgements_and_private_topics(self) -> None:
        a = topics("A")
        valid = ack(1, a)
        item = ack(1, [], a)["rejected"][0]
        for bad in (
            {"id": None},
            {"id": "old"},
            {"subscribed": None},
            {"subscribed": [1]},
            {"rejected": None},
            {"subscribed": [*a, a[0]]},
            {"subscribed": a[:1]},
            {"subscribed": [*a, "personal:order:9"]},
            {"rejected": [item]},
            {"rejected": [item, item], "subscribed": a[1:]},
            {"rejected": ["A"]},
            {"rejected": [{"code": "x", "message": "private"}]},
            {"rejected": [dict(item, target="A")]},
            {"rejected": [dict(item, code=2)]},
            {"rejected": [dict(item, message=[])]},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                await self.play([valid | bad])
            self.assertEqual(self.used(), [])
            self.assertNotIn("private", self.raw.getvalue())
            self.assertNotIn("personal:", self.raw.getvalue())
        await self.play([valid, frame("personal:order:9")])
        self.assertEqual(self.used(), [])
        self.assertNotIn("personal:", self.raw.getvalue())
        with self.assertRaises(ValueError):
            await self.play([], symbol="personal:order:9")
        self.sent.assert_not_awaited()
