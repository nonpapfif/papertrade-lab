"""Configuration, numeric validation, and market timestamps."""

from __future__ import annotations

import subprocess
import tomllib
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .clock import now_utc as _now_utc
from .jsonio import paper_json

encode = paper_json
now_utc = _now_utc

SEOUL = ZoneInfo("Asia/Seoul")


class SafetyError(Exception):
    """Reject unsafe data or a request outside the paper contract."""


def decimal(value: Any) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise SafetyError("Invalid decimal value") from error
    if not result.is_finite():
        raise SafetyError("Non-finite numeric value")
    return result


def stamp(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        raise SafetyError("Market timestamps must include a timezone")
    return result.astimezone(UTC)


def process_identity(pid: int) -> str | None:
    result = subprocess.run(
        ["/bin/ps", "-p", str(pid), "-o", "lstart="],
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    )
    return result.stdout.strip() or None


@dataclass(frozen=True)
class Settings:
    root: Path
    data: dict[str, Any]

    @classmethod
    def load(cls, root: Path) -> Settings:
        root = root.resolve()
        data = tomllib.loads((root / "settings.toml").read_text())
        result = cls(root, data)
        if decimal(result.get("limits", "minimum_request_interval")) <= 0:
            raise SafetyError("API pacing must be positive")
        return result

    def get(self, section: str, field: str) -> Any:
        return self.data[section][field]

    @property
    def state_dir(self) -> Path:
        return self.root / "state"

    @property
    def secrets_dir(self) -> Path:
        return Path.home() / ".config" / "secrets"
