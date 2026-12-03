"""Regression coverage for rejected WebSocket frame handling."""

import asyncio
import hashlib
import json
import unittest
from io import StringIO
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

from tools.market_stream import receive_market_stream


class UnknownTypeStreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_unknown_type_keeps_subscription_and_next_book(self) -> None:
        received = "2026-11-12T00:44:11+00:00"
        token = "private-fixture-token"
        unknown = json.dumps({"type": "private-fixture-payload", "secret": token})
        acknowledgement = json.dumps({
            "type": "subscriptions", "id": "req-1", "rejected": [],
            "subscribed": ["trade:kr:005930", "orderbook:kr:005930"],
        })
        book = json.dumps({
            "type": "message", "topic": "orderbook:kr:005930", "data": {"ask": "10"},
        })
        frames = iter((acknowledgement, unknown, unknown, unknown, book))
        ticks = [100.0]
        started = ticks[0]
        deadline = started + 10

        async def receive() -> str:
            frame = next(frames)
            if frame == book:
                ticks[0] = deadline
            return frame

        ws = Mock(send=AsyncMock(), recv=receive)
        connection = AsyncMock()
        connection.__aenter__.return_value = ws
        connect = Mock(return_value=connection)
        client_module = ModuleType("websockets.asyncio.client")
        vars(client_module)["connect"] = connect
        errors = ModuleType("websockets.exceptions")
        vars(errors)["ConnectionClosed"] = type("ConnectionClosed", (Exception,), {})
        vars(errors)["InvalidStatus"] = type("InvalidStatus", (Exception,), {})
        modules = {
            "websockets": ModuleType("websockets"),
            "websockets.asyncio": ModuleType("websockets.asyncio"),
            "websockets.asyncio.client": client_module,
            "websockets.exceptions": errors,
        }
        target = Mock(desired=["005930"])
        target.protected.return_value = {"005930"}
        observation = SimpleNamespace(
            payload={"ask": "10"}, published_sequence=7, source_identity="fixture"
        )
        gateway = Mock()
        gateway.ingest_book.return_value = observation
        raw = StringIO()
        stats: dict[str, Any] = {"connections": 0, "acks": [], "faults": []}
        record = Mock()
        audit = Mock()
        resync = asyncio.Event()
        with (
            patch.dict("sys.modules", modules),
            patch("tools.market_stream.connect_market_stream", connect),
            patch("tools.market_stream.time", SimpleNamespace(monotonic=lambda: ticks[0])),
        ):
            await asyncio.wait_for(
                receive_market_stream(
                    target, gateway, market="KR", token=token,
                    deadline=deadline, started=started, duration=60, adaptive=True,
                    raw=raw, stats=stats, record=record, resync=resync,
                    audit=audit, clock=lambda: received,
                ),
                timeout=1,
            )

        connect.assert_called_once()
        connection.__aexit__.assert_awaited_once()
        self.assertEqual(stats["unknown_frames"], 3)
        self.assertEqual(stats["connections"], 1)
        self.assertEqual(stats["market_messages"], 1)
        self.assertEqual(stats["acks"], [{
            "at": received, "connection": 1, "symbols": ["005930"], "protected": ["005930"],
            "protected_at_declaration": ["005930"],
        }])
        self.assertTrue(resync.is_set())
        self.assertEqual(ws.send.await_count, 2)
        sent_subscription, sent_ping = (call.args[0] for call in ws.send.await_args_list)
        self.assertEqual(json.loads(sent_subscription), [
            {"id": "req-1"},
            {"type": "trade:kr", "codes": ["005930"]},
            {"type": "orderbook:kr", "codes": ["005930"]},
        ])
        self.assertEqual(sent_ping, "PING")
        gateway.ingest_book.assert_called_once_with(
            "KR", "005930", {"ask": "10"}, received_time=received,
        )
        target.publish.assert_called_once_with(
            "book", ("005930", observation.payload), received=received,
        )
        rows = [json.loads(line) for line in raw.getvalue().splitlines()]
        self.assertEqual(rows, [
            {
                "kind": "websocket_frame_failure",
                "received_at": received,
                "frame_type": "text",
                "byte_length": len(unknown.encode()),
                "sha256": hashlib.sha256(unknown.encode()).hexdigest(),
                "code": "unknown_type",
            },
            {
                "received_at": received,
                "frame": json.loads(book),
                "published_sequence": 7,
                "source_identity": "fixture",
            },
        ])
        self.assertNotIn(token, raw.getvalue())
        self.assertNotIn("private-fixture-payload", raw.getvalue())
        self.assertEqual(audit.report_exception.call_count, 1)
        self.assertEqual(
            audit.report_exception.call_args.args[:2],
            ("provider_adapter", "unknown_type"),
        )
        self.assertEqual(audit.report_exception.call_args.args[3], {"market": "KR"})
        self.assertEqual(record.call_args_list[0].args, ("connected",))
        self.assertEqual(record.call_args_list[1].args, ("subscription_ack",))

    async def test_shutdown_reconnects_redeclares_and_caps_backoff_at_deadline(self) -> None:
        ack = json.dumps({"type": "subscriptions", "id": "req-1", "rejected": [],
                          "subscribed": ["trade:kr:005930", "orderbook:kr:005930"]})
        shutdown = json.dumps({"type": "error", "id": "private-id",
                               "error": {"code": "server-shutdown", "message": "fixture-token"}})
        sockets = [Mock(send=AsyncMock(), recv=AsyncMock(side_effect=[ack.replace("req-1", f"req-{n}"), shutdown]))
                   for n in range(1, 4)]
        connections = [AsyncMock() for _ in sockets]
        for connection, socket in zip(connections, sockets, strict=True):
            connection.__aenter__.return_value = socket
        tick = 100.0
        waits = []
        async def sleep(delay: float) -> None:
            nonlocal tick
            waits.append(delay)
            tick += delay

        stats: dict[str, Any] = {"connections": 0, "acks": [], "faults": []}
        record, audit, raw = Mock(), Mock(), StringIO()
        resync = Mock(spec=asyncio.Event)
        target = Mock(desired=["005930"])
        target.protected.return_value = {"005930"}
        with (
            patch("tools.market_stream.connect_market_stream", side_effect=connections),
            patch("tools.market_stream.time", SimpleNamespace(monotonic=lambda: tick)),
            patch("tools.market_stream.asyncio.sleep", sleep),
        ):
            await receive_market_stream(
                target, Mock(), market="KR", token="fixture-token", deadline=105, started=100,
                duration=5, adaptive=True, raw=raw, stats=stats, record=record, resync=resync,
                audit=audit, clock=lambda: "2026-11-12T00:44:11+00:00",
            )
        self.assertEqual(waits, [2, 2, 1])
        self.assertEqual(resync.set.call_count, 3)
        self.assertEqual([entry["connection"] for entry in stats["acks"]], [1, 2, 3])
        for n, socket in enumerate(sockets, 1):
            self.assertEqual(json.loads(socket.send.await_args_list[0].args[0])[0], {"id": f"req-{n}"})
            self.assertEqual(socket.send.await_count, 2)
        self.assertEqual(sum(call.args[0] == "connection_failure"
                             for call in record.call_args_list), 3)
        diagnostics = [json.loads(line) for line in raw.getvalue().splitlines()]
        self.assertEqual([row["code"] for row in diagnostics], ["server-shutdown"] * 3)
        self.assertNotIn("fixture-token", raw.getvalue())
        self.assertNotIn("private-id", raw.getvalue())
