"""Evaluate frozen layered hypotheses on a received-order Toss stream recording."""

from __future__ import annotations

import argparse
import asyncio
import bisect
import gzip
import hashlib
import json
import time
from collections.abc import Callable
from collections.abc import Set as AbstractSet
from dataclasses import asdict, replace
from datetime import datetime
from itertools import product
from pathlib import Path
from typing import Any

from papertrade.api import ApiError
from papertrade.clock import utc_iso as now
from papertrade.core import SafetyError, Settings
from papertrade.jsonio import private_json
from tools.async_layered_paper import AsyncLayeredPaper, seconds
from tools.layered_paper import (
    FAMILIES,
    Feature,
    assign,
    eligible_stock,
    feature_from_bars,
    midpoint_changes,
)
from tools.live_execution import classify_book
from tools.paper_market import US
from tools.probe_toss_websocket import ROOT, CachedTokenClient

SOURCES = (
    "tools/layered_paper.py",
    "tools/async_layered_paper.py",
    "tools/replay_layered_stream.py",
    "tools/live_execution.py",
    "tools/paper_market.py",
    "tools/probe_toss_websocket.py",
    "tools/strategy_catalog.py",
    "tools/toss_order_contract.py",
    "papertrade/__init__.py",
    "papertrade/api.py",
    "papertrade/audit.py",
    "papertrade/clock.py",
    "papertrade/core.py",
    "papertrade/jsonio.py",
)


# Historical validate_toss_stream.py producers that stamped each decoded ws.recv frame.
CAPTURE_RECEIPT_SOURCES = frozenset({
    "d47b6051099d7de28a7c80201ab5806b2b8d1b550763b0e0a1bf73448bbb04fa",  # 9f8fcfe
    "da1d9bcfebc24fdef58d43bec1d1d373ae22eb2196495c80d5fdb6f7c44eb602",  # 5b429f4
    "e817b01941066eed47ff8518c45f5cde9176e4b33c479ca191e9eaa58be8ab15",  # 51ae9e4
})


def parse(at: str) -> float:
    return datetime.fromisoformat(at).timestamp()


def variations() -> list[dict[str, Any]]:
    baseline = {
        "policy": "router",
        "selection": "all",
        "allocation": "equal",
        "cadence": 0,
        "delay": 1,
        "depth": 1.0,
    }
    result = [baseline]
    for name, choices in (
        ("policy", FAMILIES),
        ("selection", ("active",)),
        ("allocation", ("priority",)),
        ("cadence", (60, 300)),
        ("delay", (3, 5)),
        ("depth", (0.25, 0.1)),
    ):
        result.extend({**baseline, name: value} for value in choices)
    return result


def read_recording(capture: Path, ids: dict[str, int]) -> tuple[dict, dict]:
    manifest = json.loads((capture / "manifest.json").read_text())
    if manifest.get("source_sha256") not in CAPTURE_RECEIPT_SOURCES:
        raise ValueError("Unknown recording source for quote receipt")
    books: dict[int, list[dict[str, Any]]] = {s: [] for s in ids.values()}
    features: dict[int, list[tuple[float, Any]]] = {s: [] for s in ids.values()}
    with gzip.open(capture / "core-frames.jsonl.gz", "rt") as stream:
        for line in stream:
            event = json.loads(line)
            f = event["frame"]
            if f["topic"].startswith("orderbook:"):
                provider_symbol = f["topic"].rsplit(":", 1)[1]
                if f["data"].get("symbol", provider_symbol) != provider_symbol:
                    raise ValueError("Recorded quote does not match its topic")
                seconds(event["received_at"])
                symbol = ids[provider_symbol]
                books[symbol].append({**f["data"], "received_at": event["received_at"]})
    for path in sorted(capture.glob("rest-*.json.gz")):
        with gzip.open(path, "rt") as stream:
            data = json.load(stream)
        for symbol, payload in data["candles"].items():
            at = payload["received_at"]
            rows = [{**row, "available_at": at} for row in payload["result"]["candles"]]
            f = feature_from_bars(ids[symbol], rows, at)
            features[ids[symbol]].append((parse(at), f))
    return books, features


async def replay_case(
    capital: float,
    config: dict[str, Any],
    books: dict[int, list[dict[str, Any]]],
    history: dict[int, list[tuple[float, Feature | None]]],
    feature_times: dict[int, list[float]],
    fx_history: list[dict[str, Any]],
    fx_times: list[float],
    eligible: set[int],
    start: float,
    *,
    selection_at: Callable[[float], AbstractSet[int]] | None = None,
    fees: dict[str, float] | None = None,
) -> AsyncLayeredPaper:
    account = AsyncLayeredPaper(
        capital,
        policy=config["policy"],
        selection=config["selection"],
        allocation=config["allocation"],
        delay=config["delay"],
        fees=fees,
    )
    events = sorted(
        (parse(row["received_at"]), symbol, index, row)
        for symbol, rows in books.items()
        for index, row in enumerate(rows)
    )
    latest: dict[int, dict[str, Any]] = {}
    slots: dict[int, float] = {}

    def current_feature(symbol: int, tick: float) -> Feature | None:
        index = bisect.bisect_right(feature_times[symbol], tick) - 1
        if index < 0 or history[symbol][index][1] is None or symbol not in latest:
            return None
        f = history[symbol][index][1]
        assert f is not None
        book = latest[symbol]
        if not 0 <= tick - parse(book["timestamp"]) <= 60:
            return None
        if classify_book(US, book)[0] != "two_sided":
            return None
        return replace(f, **midpoint_changes(f, book))

    try:
        for tick, symbol, index, row in events:
            latest[symbol] = row
            if tick < start:
                continue
            cadence = config["cadence"]
            slot = int(tick // cadence) if cadence else tick
            entries = slots.get(symbol) != slot
            slots[symbol] = slot
            admitted = eligible & selection_at(tick) if selection_at is not None else eligible
            candidates = []
            for candidate in sorted(admitted):
                f = current_feature(candidate, tick)
                if (
                    f is not None
                    and 0 <= tick - parse(f.bar_end) <= 90
                    and candidate not in account.pending
                    and candidate not in account.book.positions
                    and assign(f, config["policy"])
                    and (
                        config["selection"] != "active" or abs(f.r5) >= 0.001 or abs(f.r15) >= 0.003
                    )
                ):
                    candidates.append(candidate)
            fx_index = bisect.bisect_right(fx_times, tick) - 1
            fx = fx_history[fx_index] if fx_index >= 0 else None
            quote = row
            if classify_book(US, row)[0] == "two_sided":
                quote = {
                **row,
                **{
                    side: [
                        {**r, "volume": str(int(float(r["volume"]) * config["depth"]))}
                        for r in row[side]
                    ]
                    for side in ("asks", "bids")
                },
            }
            await account.submit(
                {
                    "id": f"{symbol}:{index}",
                    "symbol": symbol,
                    "received_at": row["received_at"],
                    "source_received_at": row["received_at"],
                    "book": quote,
                    "feature": current_feature(symbol, tick),
                    "eligible": symbol in admitted,
                    "entries": entries,
                    "candidate_count": max(1, len(candidates)),
                    "fx": float(fx["result"]["midRate"]) if fx else 0,
                    "fx_at": fx["received_at"] if fx else row["received_at"],
                }
            )
    finally:
        await account.close()
    return account


def evaluate(capture: Path, output: Path, freeze: dict[str, Any]) -> None:
    ids = {symbol: i for i, symbol in enumerate(freeze["symbols"])}
    eligible = {ids[row["symbol"]] for row in freeze["stock_info"] if eligible_stock(row)}
    books, history = read_recording(capture, ids)
    received = {s: [parse(x["received_at"]) for x in rows] for s, rows in books.items()}
    feature_times = {s: [r[0] for r in rows] for s, rows in history.items()}
    coverage = {
        symbol: {
            "snapshots": len(history[i]),
            "usable_snapshots": sum(f is not None for _, f in history[i]),
            "observed_features": [asdict(f) for _, f in history[i] if f is not None],
        }
        for symbol, i in ids.items()
    }
    private_json(output / "feature-coverage.json", coverage)
    decisions = sorted(
        {
            t
            for rows in received.values()
            for t in rows
            if t >= parse(freeze.get("evaluation_start", freeze["frozen_at"]))
        }
    )
    fx_history = json.loads((output / "fx-history.json").read_text())["observations"]
    fx_times = [parse(r["received_at"]) for r in fx_history]
    results = []
    for capital, config in product((50, 100, 200, 500), variations()):
        account = asyncio.run(
            replay_case(
                capital,
                config,
                books,
                history,
                feature_times,
                fx_history,
                fx_times,
                eligible,
                parse(freeze.get("evaluation_start", freeze["frozen_at"])),
            )
        )
        result = account.summary() if account.last_at else {"account": None}
        results.append({"capital": capital, "configuration": config, **result})
        private_json(
            output / "progress.json",
            {
                "state": "running",
                "at": now(),
                "completed": len(results),
                "total": 4 * len(variations()),
                "ai_calls": 0,
            },
        )
    total_entries = sum(row["account"]["entries"] for row in results if row.get("account"))
    private_json(
        output / "results.json",
        {
            "state": "complete",
            "at": now(),
            "ai_calls": 0,
            "real_orders": False,
            "freeze": freeze,
            "decisions_available": len(decisions),
            "evaluation_status": "inconclusive" if total_entries == 0 else "observed_short_sample",
            "total_entries_including_counterfactual_duplicates": total_entries,
            "feature_coverage": {
                s: {k: v for k, v in item.items() if k != "observed_features"}
                for s, item in coverage.items()
            },
            "results": results,
            "limitations": [
                "Recorded symbols in one short session; not generalization proof",
                "Per-symbol FIFO decisions; pending intents expire after 30 seconds",
                "Allocation follows receipt order; equal sizing uses current candidate count",
                "OHLCV maturity assumes timestamp denotes minute start",
                "Depth fractions and delay are sensitivity assumptions, not calibrated fill probabilities",
                "Midpoint marks are estimates, not liquidation proceeds",
                "Tax uses observed trade-time FX estimates, not statutory settlement-date FX",
                "Source clocks are not corrected; future/stale quote rules remain enforced",
            ],
        },
    )
    private_json(
        output / "progress.json",
        {
            "state": "complete",
            "at": now(),
            "completed": len(results),
            "total": len(results),
            "ai_calls": 0,
            "evaluation_status": "inconclusive" if total_entries == 0 else "observed_short_sample",
        },
    )


def run(capture: Path, output: Path, wait_seconds: int) -> None:
    output.mkdir(parents=True, exist_ok=False, mode=0o700)
    manifest = json.loads((capture / "manifest.json").read_text())
    client = CachedTokenClient(Settings.load(ROOT))
    symbols = manifest["core"]
    freeze = {
        "frozen_at": now(),
        "symbols": symbols,
        "stock_info": client.stocks(symbols),
        "source_sha256": {
            name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in SOURCES
        },
        "configuration": variations(),
        "sample_role": "Frozen pre-evaluation hypotheses",
    }
    private_json(output / "freeze.json", freeze)
    fx_history: list[dict[str, Any]] = []
    private_json(output / "fx-history.json", {"observations": fx_history})
    deadline = time.monotonic() + wait_seconds
    while True:
        state = json.loads((capture / "status.json").read_text())
        if state["state"] == "complete":
            break
        if state["state"] == "failed":
            raise RuntimeError("Capture failed; evaluation not started")
        if time.monotonic() >= deadline:
            raise TimeoutError("Capture completion deadline exceeded")
        fx = client.get("/api/v1/exchange-rate", baseCurrency="USD", quoteCurrency="KRW")
        fx_history.append({"received_at": now(), "result": fx})
        private_json(output / "fx-history.json", {"observations": fx_history})
        private_json(
            output / "progress.json",
            {
                "state": "waiting_for_capture",
                "at": now(),
                "ai_calls": 0,
                "frozen_at": freeze["frozen_at"],
            },
        )
        time.sleep(30)
    for name, digest in freeze["source_sha256"].items():
        if hashlib.sha256((ROOT / name).read_bytes()).hexdigest() != digest:
            raise RuntimeError("Frozen implementation changed before evaluation")
    evaluate(capture, output, freeze)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--wait-seconds", type=int, default=2400)
    args = parser.parse_args()
    destination = args.output.resolve()
    if destination.exists():
        parser.error("Choose a new output directory")
    try:
        run(args.capture.resolve(), destination, args.wait_seconds)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, SafetyError, ApiError) as error:
        if destination.exists():
            private_json(
                destination / "progress.json",
                {"state": "failed", "at": now(), "error_type": type(error).__name__, "ai_calls": 0},
            )
        raise SystemExit("Layered replay failed; inspect sanitized progress.json") from None


if __name__ == "__main__":
    main()
