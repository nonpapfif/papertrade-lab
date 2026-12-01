"""Bounded, error-only audit with append-only JSON lines."""

import json
import logging
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from threading import Condition, Thread

_LOG = logging.getLogger(__name__)
_FLUSH_SECONDS = 0.05
type _Key = tuple[str, str, str]


@dataclass(frozen=True, slots=True)
class AuditStatus:
    recorded: int
    dropped: int
    failed: int
    pending: int
    worker_alive: bool


@dataclass(slots=True)
class _Count:
    first_at: str
    last_at: str
    occurrences: int = 1

    def add(self, at: str) -> None:
        self.first_at = min(self.first_at, at)
        self.last_at = max(self.last_at, at)
        self.occurrences += 1


def _label(value: str, fallback: str) -> str:
    if len(value) <= 64 and value.isascii() and value.isidentifier():
        return value
    return fallback


class ErrorAudit:
    """Accept errors in memory; perform storage work on a separate writer."""

    def __init__(self, path: str | Path, *, capacity: int = 256) -> None:
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("Audit capacity must be a positive integer")
        self._path = path
        self._capacity = capacity
        self._changed = Condition()
        self._stop = False
        self._counts: dict[_Key, _Count] = {}
        self._keys: set[_Key] = set()
        self._recorded = self._dropped = self._failed = self._pending = 0
        self._thread = Thread(target=self._run, name="tosslab-audit", daemon=True)
        self._thread.start()

    def record(self, market: str, operation: str, error: BaseException | str) -> None:
        """Count an event using caller labels and the exception type, never its message."""
        kind = "ReportedError" if isinstance(error, str) else type(error).__name__
        key = (_label(market, "Unknown"), _label(operation, "unknown"), _label(kind, "Error"))
        with self._changed:
            if self._stop or (key not in self._keys and len(self._keys) == self._capacity):
                self._dropped += 1
                return
            at = datetime.now(UTC).isoformat(timespec="microseconds")
            count = self._counts.get(key)
            if count is None:
                self._keys.add(key)
                wake = not self._counts
                self._counts[key] = _Count(at, at)
                if wake:
                    self._changed.notify()
            else:
                count.add(at)
            self._pending += 1

    def status(self) -> AuditStatus:
        with self._changed:
            return AuditStatus(
                self._recorded, self._dropped, self._failed, self._pending, self._thread.is_alive(),
            )

    def close(self, timeout: float = 1.0) -> AuditStatus:
        with self._changed:
            self._stop = True
            self._changed.notify()
        self._thread.join(timeout)
        return self.status()

    def _run(self) -> None:
        while True:
            with self._changed:
                self._changed.wait_for(lambda: self._counts or self._stop)
                if not self._counts:
                    return
                if not self._stop:
                    self._changed.wait_for(lambda: self._stop, timeout=_FLUSH_SECONDS)
                batch = self._counts
                self._counts = {}
            total = sum(value.occurrences for value in batch.values())
            failure = None
            try:
                self._append(batch)
            except OSError as error:
                failure = type(error).__name__
            with self._changed:
                self._keys.difference_update(key for key in batch if key not in self._counts)
                self._pending -= total
                if failure is not None:
                    self._failed += total
                else:
                    self._recorded += total
            if failure is not None:
                _LOG.error("Audit write failed (%s)", failure)

    def _append(self, batch: dict[_Key, _Count]) -> None:
        entries = (
            {
                "market": market,
                "operation": operation,
                "kind": kind,
                "first_at": count.first_at,
                "last_at": count.last_at,
                "occurrences": count.occurrences,
            }
            for (market, operation, kind), count in batch.items()
        )
        payload = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in entries)
        remaining = memoryview(payload.encode("ascii"))
        fd = os.open(self._path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            while remaining:
                written = os.write(fd, remaining)
                if written == 0:
                    raise OSError("Audit append made no progress")
                remaining = remaining[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
