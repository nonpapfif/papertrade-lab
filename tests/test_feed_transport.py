"""Local feed transport and sweep regressions."""

import asyncio
import importlib.util
import time
import unittest
from unittest.mock import AsyncMock, Mock

from papertrade.api import ApiError
from tools.market_data_gateway import DataFailure, DataResult
from tools.probe_toss_websocket import connect_market_stream
from tools.run_async_live_validation import collect_price_batches


class SweepTests(unittest.IsolatedAsyncioTestCase):
    async def test_retry_replaces_prior_batches(self) -> None:
        universe = [str(i) for i in range(201)]
        old = DataResult((), ("old",), ())
        fresh = DataResult((), (), ())
        for status, code in ((429, "http_error"), (None, "cooldown"), (None, "transport_error")):
            with self.subTest(code=code):
                failure = DataFailure("200", code, status, time.time() + 0.01)
                gateway = Mock(prices=AsyncMock(side_effect=[
                    old, DataResult((), (), (failure,)), fresh, fresh,
                ]))
                recover, record = AsyncMock(), Mock()
                result = await collect_price_batches(
                    gateway, "US", universe, time.monotonic() + 1, recover, record,
                )
                self.assertEqual(result, [(universe[:200], fresh), (universe[200:], fresh)])
                self.assertEqual([c.args[1] for c in gateway.prices.await_args_list],
                                 [universe[:200], universe[200:], universe[200:], universe[:200]])
                self.assertGreater(recover.await_count, 4)
                record.assert_called_once()
                self.assertGreaterEqual(time.time(), failure.retry_at or 0)

    async def test_deadline_and_permission(self) -> None:
        for status in (429, 403):
            failure = DataFailure("A", "http_error", status, time.time() + 600)
            gateway = Mock(prices=AsyncMock(return_value=DataResult((), (), (failure,))))
            sweep = collect_price_batches(
                gateway, "US", ["A"], time.monotonic() + 0.05, AsyncMock(), Mock(),
            )
            if status == 403:
                with self.assertRaises(ApiError):
                    await sweep
            else:
                self.assertIsNone(await asyncio.wait_for(sweep, 1))
            gateway.prices.assert_awaited_once()


@unittest.skipUnless(importlib.util.find_spec("websockets"), "Optional WebSocket dependency")
class HandshakeTests(unittest.IsolatedAsyncioTestCase):
    async def test_redirect_target_receives_no_request(self) -> None:
        from websockets.asyncio.server import ServerConnection, serve
        from websockets.exceptions import InvalidStatus
        from websockets.http11 import Request, Response

        paths = []

        async def handler(socket: ServerConnection) -> None:
            await socket.send("ready")

        def process(connection: ServerConnection, request: Request) -> Response | None:
            paths.append(request.path)
            if request.path in ("/429", "/503"):
                return connection.respond(int(request.path[1:]), "busy")
            if request.path == "/redirect":
                response = connection.respond(302, "redirect")
                response.headers["Location"] = "/target"
                return response
            return None

        async with serve(handler, "127.0.0.1", 0, process_request=process) as server:
            url = f"ws://127.0.0.1:{next(iter(server.sockets)).getsockname()[1]}"
            async with connect_market_stream(url + "/normal", "fixture") as socket:
                self.assertEqual(await socket.recv(), "ready")
            with self.assertRaises(InvalidStatus) as raised:
                async with connect_market_stream(url + "/redirect", "fixture"):
                    self.fail("Unexpected connection")
            self.assertEqual(raised.exception.response.status_code, 302)
            for status in (429, 503):
                with self.assertRaises(InvalidStatus) as raised:
                    async with connect_market_stream(f"{url}/{status}", "fixture"):
                        self.fail("Unexpected connection")
                self.assertEqual(raised.exception.response.status_code, status)
        self.assertEqual(paths, ["/normal", "/redirect", "/429", "/503"])
