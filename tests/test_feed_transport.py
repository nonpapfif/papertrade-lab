"""Local feed transport and sweep regressions."""

import asyncio
import importlib.util
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from papertrade.api import ApiError
from tools.market_data_gateway import DataFailure, DataResult
from tools.probe_toss_websocket import connect_market_stream
from tools.run_async_live_validation import CampaignCutoff, collect_price_batches


class SweepTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.metrics = {"delays": 0, "wait_seconds": 0.0, "successful": 0}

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
                    gateway, "US", universe, time.monotonic() + 1, recover, record, self.metrics,
                )
                self.assertEqual(result, [(universe[:200], fresh), (universe[200:], fresh)])
                self.assertEqual([c.args[1] for c in gateway.prices.await_args_list],
                                 [universe[:200], universe[200:], universe[200:], universe[:200]])
                self.assertGreater(recover.await_count, 4)
                self.assertEqual(self.metrics["last_sweep_outcome"], "finished")
                self.assertFalse(self.metrics["replacement_pending"])
                record.assert_called_once()
                self.assertGreaterEqual(time.time(), failure.retry_at or 0)

    async def test_persistent_failures_wait_for_latest_valid_time_or_minimum(self) -> None:
        async def check(times: tuple[float | None, ...], interval: int) -> None:
            tick = 100.0
            calls = []

            async def sleep(delay: float) -> None:
                nonlocal tick
                tick += delay

            async def prices(market: str, symbols: list[str]) -> DataResult:
                calls.append(tick)
                failures = tuple(DataFailure(
                    "A", "cooldown", retry_at=None if offset is None else tick + offset,
                ) for offset in times)
                return DataResult((), (), failures)

            clock = SimpleNamespace(time=lambda: tick, monotonic=lambda: tick)
            metrics = dict(self.metrics)
            with (
                patch("tools.run_async_live_validation.time", clock),
                patch("tools.run_async_live_validation.asyncio.sleep", sleep),
            ):
                result = await collect_price_batches(
                    Mock(prices=prices), "KR", ["005930"], 111, AsyncMock(), Mock(), metrics,
                )
            self.assertIsNone(result)
            self.assertEqual(calls, list(range(100, 111, interval)))
            self.assertEqual(metrics["delays"], len(calls))
            self.assertEqual(metrics["wait_seconds"], 11)
            self.assertTrue(metrics["replacement_pending"])
            self.assertEqual(metrics["last_sweep_outcome"], "cutoff")
            self.assertEqual(metrics["successful"], 0)

        await check((None, -100, -1, float("nan"), float("inf"), float("-inf")), 5)
        await check((None, 2), 5)
        await check((8, None, 3), 8)

    async def test_exit_reason_and_pending_replacement(self) -> None:
        fresh = DataResult((), (), ())
        transient = DataResult((), (), (DataFailure("A", "cooldown", retry_at=100.1),))
        for retry in (False, True):
            for location in ("held", "gateway"):
                for error, outcome in (
                    (CampaignCutoff(), "cutoff"), (asyncio.CancelledError(), "cancelled"),
                    (RuntimeError("fixture"), "failed"),
                ):
                    with self.subTest(retry=retry, location=location, outcome=outcome):
                        replies = [transient, fresh] if retry else [fresh]
                        gateway = Mock(prices=AsyncMock(side_effect=[*replies, error]))
                        held = AsyncMock()
                        if location == "held":
                            held.side_effect = [None] * (3 if retry else 1) + [error]
                        metrics = dict(self.metrics)
                        clock = Mock()
                        clock.time.return_value = 100
                        clock.monotonic.return_value = 100
                        async def advance(delay: float, timer: Mock = clock) -> None:
                            timer.monotonic.return_value += delay
                        with (
                            patch("tools.run_async_live_validation.time", clock),
                            patch("tools.run_async_live_validation.asyncio.sleep", advance),
                            self.assertRaises(type(error)),
                        ):
                            await collect_price_batches(
                                gateway, "US", ["A"] * 201, 200, held, Mock(), metrics,
                            )
                        self.assertEqual(metrics["last_sweep_outcome"], outcome)
                        self.assertEqual(metrics["replacement_pending"], retry)

    async def test_normal_deadline_after_successful_batch(self) -> None:
        clock = Mock()
        clock.monotonic.side_effect = [99, 100]
        metrics = dict(self.metrics, successful=1)
        gateway = Mock(prices=AsyncMock(return_value=DataResult((), (), ())))
        with patch("tools.run_async_live_validation.time", clock):
            result = await collect_price_batches(
                gateway, "US", ["A"], 100, AsyncMock(), Mock(), metrics,
            )
        self.assertIsNone(result)
        self.assertEqual(metrics["last_sweep_outcome"], "cutoff")
        self.assertFalse(metrics["replacement_pending"])
        self.assertEqual(metrics["successful"], 1)

    async def test_deadline_and_permission(self) -> None:
        for status in (429, 403):
            failure = DataFailure("A", "http_error", status, time.time() + 600)
            gateway = Mock(prices=AsyncMock(return_value=DataResult((), (), (failure,))))
            sweep = collect_price_batches(
                gateway, "US", ["A"], time.monotonic() + 0.05, AsyncMock(), Mock(), self.metrics,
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
