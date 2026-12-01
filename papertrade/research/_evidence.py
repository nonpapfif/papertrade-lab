"""Validate and detach the point-in-time evidence sent to research."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from .reporting import json_text

INPUT_GROUPS = ("sentiment", "news", "fundamentals")


def timestamp(value: Any, field: str) -> datetime:
    try:
        date = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError(f"{field} must be an ISO timestamp with a timezone offset") from None
    if date.utcoffset() is None:
        raise ValueError(f"{field} must be an ISO timestamp with a timezone offset")
    return date


_PRIVATE = frozenset(
    {
        "authorization",
        "authentication",
        "headers",
        "accesstoken",
        "refreshtoken",
        "clientsecret",
        "apikey",
        "credentials",
        "clientid",
        "cookie",
        "xapikey",
        "proxyauthorization",
        "setcookie",
        "idtoken",
        "bearertoken",
        "password",
        "passwords",
        "privatekey",
        "privatekeys",
    }
)


def _validate_fields(
    value: Any, cutoff: datetime | None = None, active: set[int] | None = None
) -> None:
    if not isinstance(value, (Mapping, list, tuple)):
        return
    if active is None:
        active = set()
    if id(value) in active:
        raise ValueError("Circular research evidence")
    active.add(id(value))
    if isinstance(value, Mapping):
        for key, item in value.items():
            if isinstance(key, str) and re.sub(r"[_\s.\-]", "", key.casefold()) in _PRIVATE:
                raise ValueError("Research evidence contains a credential field")
            if cutoff is not None and key in {"timestamp", "received_at", "published_at", "as_of"}:
                if timestamp(item, "Evidence time") > cutoff:
                    raise ValueError("Research evidence exceeds its cutoff")
            else:
                _validate_fields(item, cutoff, active)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _validate_fields(item, cutoff, active)
    active.remove(id(value))


def research_evidence(
    snapshot: dict,
    inputs: dict | None,
    provider_status: Any,
    *,
    shape_error: type[TypeError | ValueError],
) -> dict:
    for value in (snapshot, inputs, provider_status):
        _validate_fields(value)
    if provider_status is not None and not (
        isinstance(provider_status, Mapping) and not provider_status
    ):
        raise ValueError("Research provider status is unsupported")
    detached = json.loads(
        json_text(
            {
                "snapshot": snapshot,
                "inputs": inputs,
                "provider_status": None,
            }
        )
    )
    _validate_fields(detached)
    snapshot, inputs = detached["snapshot"], detached["inputs"]
    if not isinstance(snapshot, dict):
        raise shape_error("Research snapshot must be a JSON object")
    market, symbol = snapshot.get("market"), snapshot.get("symbol")
    if (
        market not in ("KR", "US")
        or not isinstance(symbol, str)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.\-]{0,31}", symbol)
    ):
        raise ValueError("Research snapshot requires a supported market and a symbol")
    cutoff = timestamp(snapshot.get("as_of"), "snapshot as_of")
    _validate_fields(snapshot, cutoff)
    inputs = {} if inputs is None else inputs
    if not isinstance(inputs, dict) or inputs.keys() - set(INPUT_GROUPS):
        raise ValueError("Research inputs must use the news, fundamentals, or sentiment groups")
    available = {}
    unavailable = {}
    for group in INPUT_GROUPS:
        records = inputs.get(group, [])
        if not isinstance(records, list):
            raise shape_error(f"Research {group} inputs must be a list")
        eligible = []
        future = 0
        for record in records:
            if (
                not isinstance(record, dict)
                or not isinstance(record.get("source"), str)
                or not record["source"].strip()
                or record.get("data") in (None, "", [], {})
            ):
                raise ValueError(f"Research {group} records require a source and nonempty data")
            published = timestamp(record.get("published_at"), f"{group} published_at")
            if published > cutoff:
                future += 1
                continue
            _validate_fields(record, cutoff)
            eligible.append(record)
        available[group] = eligible
        unavailable[group] = {
            "status": "available" if eligible else "unavailable",
            "future_records_excluded": future,
        }
    evidence: dict[str, Any] = {
        "snapshot": snapshot,
        "inputs": available,
        "input_availability": unavailable,
    }
    return evidence


def atr_summary(snapshot: dict) -> str:
    atr = snapshot.get("atr")
    if atr is None:
        indicators = snapshot.get("indicators")
        atr = indicators.get("atr") if isinstance(indicators, dict) else None
    if atr is None:
        return "Unavailable in the supplied market evidence."
    if isinstance(atr, dict):
        fields = {key: value for key, value in atr.items() if key not in {"series", "history"}}
        for key in ("series", "history"):
            if isinstance(atr.get(key), list):
                fields[f"{key}_count"] = len(atr[key])
        return json_text(fields)
    return f"Supplied value {json_text(atr)}. Method and history were not supplied."
