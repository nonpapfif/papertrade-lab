"""Offline checks on the research evidence and publication boundaries."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

from papertrade.research.service import ResearchService


class Inputs(dict):
    provider_status: object = None


class ResearchIntegrityTests(unittest.IsolatedAsyncioTestCase):
    async def test_evidence_refuses_private_fields_before_output_or_graph(self) -> None:
        snapshot = {"market": "KR", "symbol": "TEST", "as_of": "2026-11-01T01:00:00Z"}
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "reports"
            service = ResearchService(output, model=Mock())
            for key in ("Authorization", "x-API.key", "clientId", "private key", "set_cookie"):
                inputs = Inputs(
                    news=[
                        {
                            "published_at": "2099-01-01T00:00:00Z",
                            "source": "local",
                            "data": [{key: "fixture-marker"}],
                        }
                    ]
                )
                with (
                    self.subTest(key=key),
                    patch("papertrade.research.service._run_graph") as graph,
                ):
                    with self.assertRaisesRegex(ValueError, "credential") as raised:
                        await service.analyze(snapshot, inputs)
                    self.assertNotIn("fixture-marker", str(raised.exception))
                    graph.assert_not_called()
                    self.assertFalse(output.exists())

    def test_nested_cutoff_and_provider_status(self) -> None:
        snapshot = {"market": "KR", "symbol": "TEST", "as_of": "2026-11-01T01:00:00Z"}
        with tempfile.TemporaryDirectory() as directory:
            service = ResearchService(Path(directory), model=object())
            with self.assertRaises(ValueError):
                service._prepare(
                    {**snapshot, "rows": [{"timestamp": "2027-01-01T00:00:00Z"}]}, None
                )
            inputs = Inputs()
            inputs.provider_status = {"provider": {"state": "ok"}}
            with self.assertRaises(ValueError):
                service._prepare(snapshot, inputs)

    async def test_trust_is_external_to_the_bundle(self) -> None:
        import asyncio
        from dataclasses import replace

        from papertrade.research.reporting import read_result
        from tests.test_research_graph import _SNAPSHOT, graph_result

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            service = ResearchService(root, model=object())
            with patch("papertrade.research.service._run_graph", side_effect=graph_result) as graph:
                first, parallel = await asyncio.gather(
                    service.analyze(_SNAPSHOT), service.analyze(_SNAPSHOT)
                )
                self.assertEqual(first, parallel)
                graph.assert_called_once()
                self.assertEqual(await service.analyze(_SNAPSHOT), first)
            other = ResearchService(root, model=object())
            record = first.integrity
            assert record is not None
            self.assertEqual(len(record.files), 15)
            self.assertEqual(record.files, tuple(sorted(record.files)))
            with patch("papertrade.research.service._run_graph") as graph:
                for invalid in (
                    None,
                    replace(record, run_id="other"),
                    replace(record, files=()),
                    replace(record, files=(("../report.md", "0" * 64),)),
                ):
                    with self.assertRaises(ValueError):
                        await other.analyze(_SNAPSHOT, trusted=invalid)
                self.assertEqual(first, await other.analyze(_SNAPSHOT, trusted=record))
                for name in ("manifest.json", "evidence.json", "report.md", "market-analyst.md"):
                    path = first.directory / name
                    original = path.read_bytes()
                    path.write_bytes(original + b" ")
                    with self.assertRaises(ValueError):
                        await service.analyze(_SNAPSHOT)
                    self.assertEqual(path.read_bytes(), original + b" ")
                    path.write_bytes(original)
                extra = first.directory / "hashes.json"
                extra.write_text("{}")
                with self.assertRaises(ValueError):
                    await other.analyze(_SNAPSHOT, trusted=record)
                extra.unlink()
                role = first.reports["market-analyst"]
                original = role.read_bytes()
                role.unlink()
                with self.assertRaises(ValueError):
                    await other.analyze(_SNAPSHOT, trusted=record)
                outside = root / "fixture.md"
                outside.write_bytes(original)
                role.symlink_to(outside)
                with self.assertRaises(ValueError):
                    await other.analyze(_SNAPSHOT, trusted=record)
                role.unlink()
                role.write_bytes(original)
                inspected = read_result(first.directory)
                assert inspected is not None
                self.assertIsNone(inspected.integrity)
                graph.assert_not_called()

    async def test_publication_collision_leaves_the_other_directory_intact(self) -> None:
        from tests.test_research_graph import _SNAPSHOT, graph_result

        with tempfile.TemporaryDirectory() as directory:
            service = ResearchService(Path(directory), model=object())
            run_id, _ = service._prepare(_SNAPSHOT, None)
            destination = Path(directory) / run_id

            def collision(*args: Any) -> Any:
                destination.mkdir()
                return graph_result(*args)

            with (
                patch("papertrade.research.service._run_graph", side_effect=collision),
                self.assertRaisesRegex(ValueError, "already exists"),
            ):
                await service.analyze(_SNAPSHOT)
            self.assertEqual(list(destination.iterdir()), [])

    async def test_trusted_hashes_cannot_bypass_semantic_checks(self) -> None:
        import hashlib
        import json

        from papertrade.research.reporting import BundleIntegrity
        from tests.test_research_graph import _SNAPSHOT, graph_result

        with tempfile.TemporaryDirectory() as tmp:
            service = ResearchService(Path(tmp), model=object())
            with patch("papertrade.research.service._run_graph", side_effect=graph_result):
                result = await service.analyze(_SNAPSHOT)
            manifest = result.directory / "manifest.json"
            original = json.loads(manifest.read_bytes())
            for key, value in (
                ("rating", "unknown"),
                ("rating", "Buy"),
                ("status", "failed"),
                ("model", "different"),
                ("executed_nodes", ["Trader"]),
                ("run_id", "wrong"),
                ("reports", {}),
                ("tradingagents_revision", "different"),
            ):
                manifest.write_text(json.dumps({**original, key: value}))
                files = tuple(
                    sorted(
                        (p.name, hashlib.sha256(p.read_bytes()).hexdigest())
                        for p in result.directory.iterdir()
                    )
                )
                with (
                    self.subTest(key=key),
                    self.assertRaisesRegex(ValueError, "requested analysis"),
                ):
                    await service.analyze(_SNAPSHOT, trusted=BundleIntegrity(result.run_id, files))

    async def test_refusal_precedes_saved_reads_and_model_creation(self) -> None:
        from papertrade.research import _evidence
        from tests.test_research_graph import _SNAPSHOT

        with tempfile.TemporaryDirectory() as tmp:
            service = ResearchService(Path(tmp) / "output", model=object())
            inputs = Inputs()
            inputs.provider_status = {"nested": [{"proxy-Authorization": "synthetic-marker"}]}
            with (
                patch("papertrade.research.service.verified_result") as read,
                patch("papertrade.research.service._run_graph") as graph,
                patch("papertrade.research.service.subprocess.Popen") as process,
            ):
                for args in (
                    ({**_SNAPSHOT, "nested": [{"accessToken": "synthetic-marker"}]}, None),
                    (_SNAPSHOT, inputs),
                ):
                    with self.assertRaisesRegex(ValueError, "credential") as raised:
                        await service.analyze(*args)
                    self.assertNotIn("synthetic-marker", str(raised.exception))
                read.assert_not_called()
                graph.assert_not_called()
                process.assert_not_called()
            for key in ("token_count", "header_text"):
                service._prepare({**_SNAPSHOT, key: 1}, None)
            statuses: tuple[Any, ...] = (
                [],
                False,
                0,
                "synthetic-marker",
                {"note": "synthetic-marker"},
            )
            for status in statuses:
                with self.assertRaisesRegex(ValueError, "status"):
                    _evidence.research_evidence(_SNAPSHOT, {}, status, shape_error=ValueError)
            self.assertFalse(service.output_dir.exists())

    async def test_racing_completed_bundle_is_preserved(self) -> None:
        import shutil

        from tests.test_research_graph import _SNAPSHOT, graph_result

        with tempfile.TemporaryDirectory() as tmp:
            source = ResearchService(Path(tmp) / "first", model=object())
            with patch("papertrade.research.service._run_graph", side_effect=graph_result):
                first = await source.analyze(_SNAPSHOT)
            other = ResearchService(Path(tmp) / "second", model=object())
            dest = other.output_dir / first.run_id

            def race(*args: Any) -> Any:
                shutil.copytree(first.directory, dest)
                return graph_result(*args)

            with (
                patch("papertrade.research.service._run_graph", side_effect=race),
                self.assertRaisesRegex(ValueError, "already exists"),
            ):
                await other.analyze(_SNAPSHOT)
            for path in first.directory.iterdir():
                self.assertEqual(path.read_bytes(), (dest / path.name).read_bytes())

    async def test_verification_detects_changes_after_read(self) -> None:
        import os

        from tests.test_research_graph import _SNAPSHOT, graph_result

        with tempfile.TemporaryDirectory() as tmp:
            service = ResearchService(Path(tmp), model=object())
            with patch("papertrade.research.service._run_graph", side_effect=graph_result):
                result = await service.analyze(_SNAPSHOT)
            original_stat = os.stat
            target = result.directory / "report.md"

            def change_before_stat(path: Any, *args: Any, **kwargs: Any) -> Any:
                if path == "report.md" and "dir_fd" in kwargs:
                    target.write_bytes(b"synthetic change")
                return original_stat(path, *args, **kwargs)

            with (
                patch("papertrade.research.reporting.os.stat", side_effect=change_before_stat),
                self.assertRaisesRegex(ValueError, "changed during verification"),
            ):
                await service.analyze(_SNAPSHOT)
            self.assertEqual(target.read_bytes(), b"synthetic change")

    def test_evidence_cutoff_in_all_eligible_locations(self) -> None:
        from tests.test_research_graph import _SNAPSHOT

        cutoff = _SNAPSHOT["as_of"]
        service = ResearchService(Path("."), model=object())
        for key in ("timestamp", "received_at", "published_at", "as_of"):
            for value in ("1970-01-01T00:01:40.000001Z", "invalid", "1970-01-01T00:01:40"):
                record = {"source": "fixture", "published_at": cutoff, "data": [{key: value}]}
                with self.subTest(key=key, value=value):
                    with self.assertRaises(ValueError):
                        service._prepare(_SNAPSHOT, {"news": [record]})
                    with self.assertRaises(ValueError):
                        service._prepare({**_SNAPSHOT, "nested": [{key: value}]}, None)
                    with self.assertRaises(ValueError):
                        service._prepare(
                            _SNAPSHOT,
                            {"news": [{**record, "data": "ok", "metadata": {key: value}}]},
                        )
            service._prepare({**_SNAPSHOT, "nested": [{key: cutoff}]}, {})
        _, evidence = service._prepare(
            _SNAPSHOT,
            {
                "news": [
                    {
                        "source": "fixture",
                        "published_at": "2100-01-01T00:00:00Z",
                        "data": {"as_of": "invalid"},
                    }
                ]
            },
        )
        self.assertEqual(evidence["inputs"]["news"], [])
        self.assertEqual(evidence["input_availability"]["news"]["future_records_excluded"], 1)
