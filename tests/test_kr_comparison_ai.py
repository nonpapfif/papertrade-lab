"""Verify prerequisites for isolated model review."""

import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from papertrade.core import SafetyError
from tools.kr_comparison_ai import ASTRA, request_review


class ReviewTests(IsolatedAsyncioTestCase):
    async def test_missing_binary_rejects_review(self) -> None:
        settings = Mock(data={"ai": {"binary": "/missing/review-binary"}})
        with self.assertRaisesRegex(SafetyError, "isolated reviews"):
            await request_review(settings, {}, "", {}, ASTRA)

    async def test_tool_actions_in_review_output_are_rejected(self) -> None:
        with TemporaryDirectory() as directory:
            settings = Mock(
                data={"ai": {"binary": sys.executable}},
                secrets_dir=Path(directory),
                state_dir=Path(directory),
            )
            process = Mock(returncode=0)
            events = (
                b'{"type":"item.completed","item":{"type":"agent_message","text":"{}"}}\n'
                b'{"type":"item.completed","item":{"type":"command_execution"}}'
            )
            process.communicate = AsyncMock(return_value=(events, None))
            with (
                patch("tools.kr_comparison_ai.codex_environment", return_value={}),
                patch("asyncio.create_subprocess_exec", new=AsyncMock(return_value=process)),
                self.assertRaisesRegex(SafetyError, "tool-free"),
            ):
                await request_review(settings, {}, "", {}, ASTRA)
