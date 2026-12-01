"""Publish complete role bundles; adapted from the user's TossTradingLab reporting module."""

from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import os
import re
import stat
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROLES = (
    ("market-analyst", "Market Analyst"),
    ("sentiment-analyst", "Sentiment Analyst"),
    ("news-analyst", "News Analyst"),
    ("fundamentals-analyst", "Fundamentals Analyst"),
    ("bull-researcher", "Bull Researcher"),
    ("bear-researcher", "Bear Researcher"),
    ("research-manager", "Research Manager"),
    ("trader", "Trader"),
    ("aggressive-analyst", "Aggressive Analyst"),
    ("conservative-analyst", "Conservative Analyst"),
    ("neutral-analyst", "Neutral Analyst"),
    ("portfolio-manager", "Portfolio Manager"),
)


@dataclass(frozen=True)
class ResearchResult:
    run_id: str
    directory: Path
    rating: str | None
    executed_nodes: tuple[str, ...]
    reports: dict[str, Path]
    integrity: BundleIntegrity | None = None


@dataclass(frozen=True)
class BundleIntegrity:
    run_id: str
    files: tuple[tuple[str, str], ...]


def _snapshot(directory: Path) -> dict[str, bytes]:
    names = sorted(["manifest.json", "evidence.json", "report.md", *(f"{s}.md" for s, _ in ROLES)])
    flags = os.O_RDONLY | os.O_NOFOLLOW
    data = {}
    stats = {}
    try:
        parent = os.open(directory, flags | os.O_DIRECTORY)
        try:
            before = os.fstat(parent)
            if sorted(os.listdir(parent)) != names:
                raise ValueError("Unexpected research bundle files")
            for name in names:
                fd = os.open(name, flags | os.O_NONBLOCK, dir_fd=parent)
                with os.fdopen(fd, "rb") as stream:
                    info = os.fstat(fd)
                    if not stat.S_ISREG(info.st_mode):
                        raise ValueError("Invalid research bundle file")
                    stats[name] = info
                    data[name] = stream.read()
                    if not data[name].strip():
                        raise ValueError("Empty research bundle file")
            for name, previous in stats.items():
                current = os.stat(name, dir_fd=parent, follow_symlinks=False)
                if (
                    not os.path.samestat(current, previous)
                    or current.st_ctime_ns != previous.st_ctime_ns
                ):
                    raise ValueError("Research bundle changed during verification")
            if (
                not os.path.samestat(before, directory.lstat())
                or before.st_ctime_ns != os.fstat(parent).st_ctime_ns
            ):
                raise ValueError("Research directory changed during verification")
        finally:
            os.close(parent)
    except OSError:
        raise ValueError("Invalid research bundle") from None
    return data


def verified_result(
    directory: Path, evidence: dict, revision: str, model: str, trusted: BundleIntegrity
) -> ResearchResult:
    data = _snapshot(directory)
    integrity = BundleIntegrity(
        directory.name,
        tuple((name, hashlib.sha256(body).hexdigest()) for name, body in data.items()),
    )
    if trusted != integrity:
        raise ValueError("Research bundle integrity mismatch")
    try:
        manifest = json.loads(data["manifest.json"])
    except (ValueError, UnicodeError):
        raise ValueError("Invalid research manifest") from None
    if not isinstance(manifest, dict):
        raise TypeError("Invalid research manifest")
    roles = {slug: "completed" for slug, _ in ROLES}
    for group in ("news", "sentiment", "fundamentals"):
        if not evidence["inputs"][group]:
            roles[f"{group}-analyst"] = "skipped"
    nodes = manifest.get("executed_nodes")
    rating = manifest.get("rating")
    if (
        manifest.get("run_id") != directory.name
        or manifest.get("status") != "completed"
        or "error_type" in manifest
        or manifest.get("tradingagents_revision") != revision
        or manifest.get("model") != model
        or manifest.get("reports") != roles
        or manifest.get("rating")
        not in ("Buy", "Overweight", "Hold", "Underweight", "Sell", "REVIEW")
        or f"- Research rating: {rating}".encode() not in data["report.md"].splitlines()
        or not isinstance(nodes, list)
        or not all(isinstance(node, str) for node in nodes)
        or "Portfolio Manager" not in nodes
        or data["evidence.json"] != (json_text(evidence, pretty=True) + "\n").encode()
    ):
        raise ValueError("Research bundle does not match the requested analysis")
    return ResearchResult(
        directory.name,
        directory,
        manifest["rating"],
        tuple(nodes),
        {slug: directory / f"{slug}.md" for slug, _ in ROLES},
        integrity,
    )


def json_text(value: Any, *, pretty: bool = False) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        allow_nan=False,
        indent=2 if pretty else None,
        separators=None if pretty else (",", ":"),
    )


# Model text may be rendered by a Markdown viewer. Let readers inspect links and HTML
# as text without loading resources. The report index creates its own local links.
_MARKDOWN_RESOURCE = re.compile(r"!\[|\]\s*\(|\]\s*\[|^\s*\[[^\]\n]+\]:", re.MULTILINE)
_BARE_URL = re.compile(r"(?i)\b(?:https?|ftp)://|\bwww\.")
_CONTROLS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def safe_markdown(value: str) -> str:
    value = _CONTROLS.sub("", value).replace("&", "&amp;")
    value = value.replace("<", "&lt;").replace(">", "&gt;")
    value = _MARKDOWN_RESOURCE.sub(
        lambda match: match[0].replace("[", "&#91;").replace("]", "&#93;"), value
    )
    return _BARE_URL.sub(lambda match: match[0].replace(":", "&#58;").replace(".", "&#46;"), value)


def read_result(directory: Path) -> ResearchResult | None:
    manifest_path = directory / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    reports = {slug: directory / f"{slug}.md" for slug, _ in ROLES}
    if (
        manifest["run_id"] != directory.name
        or set(manifest["reports"]) != reports.keys()
        or any(not path.is_file() for path in reports.values())
        or not (directory / "evidence.json").is_file()
        or not (directory / "report.md").is_file()
    ):
        raise ValueError("Research bundle is incomplete")
    return ResearchResult(
        directory.name,
        directory,
        manifest["rating"],
        tuple(manifest["executed_nodes"]),
        reports,
    )


def publish_reports(
    directory: Path,
    evidence: dict,
    revision: str,
    model: str,
    rating: str | None,
    executed_nodes: tuple[str, ...],
    reports: dict[str, tuple[str, str]],
    atr_summary: str,
    *,
    failure: str | None = None,
) -> ResearchResult:
    """Commit all files together, so readers only see a finished bundle."""
    directory.parent.mkdir(parents=True, exist_ok=True)
    snapshot = evidence["snapshot"]
    with tempfile.TemporaryDirectory(prefix=".research-", dir=directory.parent) as temporary:
        staging = Path(temporary)
        hashes: dict[str, str] = {}

        def write(name: str, text: str) -> None:
            content = text.encode("utf-8")
            (staging / name).write_bytes(content)
            hashes[name] = hashlib.sha256(content).hexdigest()

        source_context = (
            f"- Instrument: {safe_markdown(snapshot['market'])} "
            f"{safe_markdown(snapshot['symbol'])}\n"
            f"- Evidence cutoff: {safe_markdown(snapshot['as_of'])}\n"
            f"- ATR provenance: {safe_markdown(atr_summary)}\n"
            "- Scope: research and paper simulation only\n"
        )
        index = [
            "# TradingAgents research\n",
            source_context,
            f"- TradingAgents revision: `{revision}`",
            f"- Model: {safe_markdown(model)}",
        ]
        if failure is not None:
            index.append(f"- Research status: failed ({safe_markdown(failure)})\n")
        elif rating is not None:
            index.append(f"- Research rating: {safe_markdown(rating)}\n")
        index.append("## Role reports\n")
        for slug, title in ROLES:
            status, body = reports[slug]
            role = f"# {title}\n\n{source_context}- Status: {status}\n\n"
            write(f"{slug}.md", role + safe_markdown(body).strip() + "\n")
            index.append(f"- [{title}]({slug}.md) · {status}")
        write("report.md", "\n".join(index) + "\n")
        write("evidence.json", json_text(evidence, pretty=True) + "\n")
        manifest = {
            "run_id": directory.name,
            "tradingagents_revision": revision,
            "model": model,
            "rating": rating,
            "status": "failed" if failure is not None else "completed",
            "executed_nodes": executed_nodes,
            "reports": {slug: status for slug, (status, _) in reports.items()},
        }
        if failure is not None:
            manifest["error_type"] = failure
        write("manifest.json", json_text(manifest, pretty=True) + "\n")
        own_record = BundleIntegrity(directory.name, tuple(sorted(hashes.items())))
        # Ordinary rename can replace an empty destination directory.
        library = ctypes.CDLL(None, use_errno=True)
        if sys.platform == "darwin":
            rename_status = library.renamex_np(os.fsencode(staging), os.fsencode(directory), 4)
        elif sys.platform.startswith("linux"):
            rename_status = library.renameat2(
                -100, os.fsencode(staging), -100, os.fsencode(directory), 1
            )
        else:
            raise RuntimeError("Exclusive research publication unavailable")
        if rename_status != 0:
            number = ctypes.get_errno()
            if number in (errno.EEXIST, errno.ENOTEMPTY):
                raise ValueError("Research destination already exists")
            raise OSError(number, "Research publication failed")
    if failure is None:
        return verified_result(directory, evidence, revision, model, own_record)
    result = read_result(directory)
    if result is None:
        raise RuntimeError("Research bundle was not published")
    return result
