"""Validate and detach the point-in-time evidence sent to research."""

from __future__ import annotations

import json
import re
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


def research_evidence(
    snapshot: dict,
    inputs: dict | None,
    provider_status: Any,
    *,
    shape_error: type[TypeError | ValueError],
) -> dict:
    detached = json.loads(
        json_text(
            {
                "snapshot": snapshot,
                "inputs": inputs,
                "provider_status": provider_status,
            }
        )
    )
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
    if detached["provider_status"]:
        evidence["provider_status"] = detached["provider_status"]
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
