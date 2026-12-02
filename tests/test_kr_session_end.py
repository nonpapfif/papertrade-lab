"""Exercise the auction cutoff through campaign startup with a fixture calendar."""
import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

from tools import run_async_live_validation as runner
from tools.paper_market import KR, US, PaperMarket


class SessionEndTests(unittest.IsolatedAsyncioTestCase):
    async def run_case(
        self, market: PaperMarket, auction_offset: float | None, *, adaptive: bool = False,
    ) -> tuple[dict, list[dict], list[tuple[float | None, float]]]:
        at = datetime.fromisoformat("2026-12-02T14:00:00+09:00")
        regular = {"startTime": (at - timedelta(hours=1)).isoformat(),
                   "endTime": (at + timedelta(hours=1)).isoformat()}
        if auction_offset is not None:
            regular["singlePriceAuctionStartTime"] = (
                at + timedelta(seconds=auction_offset)
            ).isoformat()
        calendar = {"today": {"date": market.trading_date(at), "regularMarket": regular,
                              "integrated": {"regularMarket": regular}}}
        end = at.timestamp() + 1
        output = Path(self.enterContext(tempfile.TemporaryDirectory())) / "run"
        client = Mock()
        client.access_token.return_value = "fixture"
        client.calendar.return_value = calendar
        client.listed.return_value = []
        client.get.return_value = {"midRate": 1000}
        observed: list[tuple[float | None, float]] = []

        async def stream(runtime: runner.Runtime, *_: Any, **kw: Any) -> None:
            observed.append((runtime.end_epoch, kw["deadline"] - kw["started"]))
            await asyncio.Future()

        async def campaign() -> None:
            await runner.campaign(output, 1, 100, market=market, profile="broker-constrained",
                                  adaptive=adaptive, end_epoch=end if adaptive else None)

        with (
            patch.object(runner, "CachedTokenClient", return_value=client),
            patch.object(runner, "DeadlineMarketClient", return_value=client),
            patch.object(runner, "now", return_value=at.isoformat()),
            patch.object(runner.time, "time", return_value=at.timestamp()),
            patch.object(runner, "read_spec", return_value=b"{}"),
            patch.object(runner, "receive_market_stream", stream),
        ):
            if adaptive and auction_offset is not None and auction_offset < 1:
                with self.assertRaisesRegex(SystemExit, "--end-at exceeds"):
                    await campaign()
            else:
                await campaign()
        events = [row for line in (output / "events.jsonl").read_text().splitlines()
                  if (row := json.loads(line))["kind"] == "session_end"]
        return json.loads((output / "status.json").read_text()), events, observed

    async def test_cap_and_requested_end(self) -> None:
        for offset, reason, effective in ((0.1, "closing auction", 0.1),
                                          (2, "requested end", 1),
                                          (None, "auction time unknown", 1)):
            with self.subTest(offset=offset):
                status, events, stream = await self.run_case(KR, offset)
                end = status["session_end"]
                self.assertEqual(end["reason"], reason)
                self.assertEqual(events, [{"kind": "session_end", "at": events[0]["at"], **end}])
                self.assertEqual(end["effective_end_epoch"], status["expected_end_epoch"])
                self.assertAlmostEqual(end["requested_end_epoch"] - end["effective_end_epoch"],
                                       1 - effective, places=5)
                self.assertEqual(len(stream), 1)
                self.assertAlmostEqual(stream[0][1], effective, places=5)
                self.assertEqual(stream[0][0], end["effective_end_epoch"] if offset == 0.1 else None)

    async def test_already_closed_and_late_adaptive(self) -> None:
        for adaptive, offset in ((False, -1), (True, 0.1)):
            status, _, stream = await self.run_case(KR, offset, adaptive=adaptive)
            self.assertEqual(status["state"], "failed" if adaptive else "incomplete")
            self.assertEqual(stream, [])

    async def test_us_keeps_requested_duration(self) -> None:
        status, events, stream = await self.run_case(US, 0.1)
        self.assertNotIn("session_end", status)
        self.assertEqual(events, [])
        self.assertEqual(stream, [(None, 1)])
