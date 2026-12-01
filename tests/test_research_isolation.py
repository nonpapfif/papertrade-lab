"""Offline repository and state isolation checks."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from papertrade.research import service


class IsolationTests(unittest.TestCase):
    def test_installed_model_requires_an_explicit_repository(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            installed = root / "site-packages/papertrade/research/service.py"
            installed.parent.mkdir(parents=True)
            installed.touch()
            with patch.object(service, "__file__", str(installed)), self.assertRaises(ValueError):
                service.ResearchService(
                    root / "output", service.CodexSettings(protected_state=(root,))
                )
            self.assertFalse((root / "output").exists())

    def test_profile_covers_link_and_target_for_each_required_root(self) -> None:
        import json

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            state = root / 'state "special"'
            repo = root / "explicit"
            state.mkdir()
            repo.mkdir()
            link = root / "linked"
            link.symlink_to(state, target_is_directory=True)
            settings = service.CodexSettings(
                executable="/usr/bin/true", repository=repo, protected_state=(link, state)
            )
            cmd = service._codex_command(settings, root, root / "schema")
            for path in (link, state, repo, Path(service.__file__).resolve().parents[2]):
                self.assertEqual(cmd[2].count(f"(subpath {json.dumps(str(path))})"), 1)

    def test_invalid_required_directories_fail_before_launch(self) -> None:
        from dataclasses import replace

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            output = root / "output"
            settings = service.CodexSettings(protected_state=(root,))
            bad = (Path("relative"), root / "missing", Path("/"), Path.home(), Path.home().parent)
            with patch("papertrade.research.service.subprocess.Popen") as process:
                for path in bad:
                    for kwargs in ({"repository": path}, {"protected_state": (path,)}):
                        with self.subTest(path=path), self.assertRaises(ValueError):
                            service.ResearchService(output, replace(settings, **kwargs))
                with self.assertRaises(ValueError):
                    service.CodexModel(replace(settings, protected_state=()))
                process.assert_not_called()
            self.assertFalse(output.exists())

    def test_model_and_structured_model_refuse_replaced_state(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            state = root / "state"
            state.mkdir()

            class LocalCodex(service.CodexModel):
                pass

            model = LocalCodex(service.CodexSettings(protected_state=(state,)))
            rebound = model.with_structured_output(None)
            wrapped = service.ResearchService(root / "out", model=model)
            state.rename(root / "old")
            state.mkdir()
            with patch("papertrade.research.service.subprocess.Popen") as process:
                for instance in (model, rebound, wrapped._model):
                    with self.assertRaises(ValueError):
                        instance.invoke("synthetic")
                with self.assertRaises(ValueError):
                    model.with_structured_output(None)
                process.assert_not_called()
            self.assertFalse((root / "out").exists())

    def test_source_checkout_and_worktree_layout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            module = root / "papertrade/research/service.py"
            module.parent.mkdir(parents=True)
            module.touch()
            package = root / "papertrade/__init__.py"
            package.touch()
            metadata = root / "pyproject.toml"
            metadata.write_text('[project]\nname = "papertrade-lab"')
            git = root / ".git"
            settings = service.CodexSettings(protected_state=(root,))
            with (
                patch.object(service, "__file__", str(module)),
                patch.object(service.papertrade, "__file__", str(package)),
            ):
                with self.assertRaisesRegex(ValueError, "repository"):
                    service.ResearchService(root / "out", settings)
                git.mkdir()
                (git / "HEAD").touch()
                (git / "objects").mkdir()
                service.ResearchService(root / "out", settings)
                linked = root / "worktree-metadata"
                git.rename(linked)
                (linked / "commondir").write_text("../..")
                git.write_text(f"gitdir: {linked}")
                service.ResearchService(root / "out", settings)
                metadata.write_text('[project]\nname = "unrelated"')
                with self.assertRaisesRegex(ValueError, "repository"):
                    service.ResearchService(root / "out", settings)
            self.assertFalse((root / "out").exists())

    def test_injected_model_requires_no_production_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            with patch("papertrade.research.service.subprocess.Popen") as process:
                service.ResearchService(root / "out", model=object())
                process.assert_not_called()
            self.assertFalse((root / "out").exists())
