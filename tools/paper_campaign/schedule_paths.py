"""Filesystem paths for finite campaign attempts and their published status."""

from pathlib import Path
from typing import Any


def attempt_directory(schedule: Path, attempt: int) -> Path:
    return schedule / "attempts" / str(attempt) if attempt > 1 else schedule


def run_status_path(schedule: Path, status: dict[str, Any]) -> Path:
    restarts = status.get("restarts")
    attempt = len(restarts) + 1 if restarts else 1
    return attempt_directory(schedule, attempt) / "run" / "status.json"
