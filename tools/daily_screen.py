"""Offline, next-open US ETF screen using locally archived Toss daily pages."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import statistics
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

SECTORS = ["XLB", "XLC", "XLE", "XLF", "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY"]
SYMBOLS = ["SPY", "QQQ", "IWM", "DIA", *SECTORS, "BIL", "SHV"]
RULES = ("trend", "sector", "SPY", "BIL")
COMMISSION = 0.001
NY = ZoneInfo("America/New_York")
Bars = dict[str, dict[date, tuple[float, float]]]


def load(
    directory: Path, symbols: list[str] = SYMBOLS, spy_lows: dict[date, float] | None = None
) -> Bars:
    manifest = json.loads((directory / "manifest.json").read_bytes())
    if (
        manifest["complete"] is not True
        or manifest["adjusted"] is not True
        or manifest["interval"] != "1d"
        or manifest["symbols"] != symbols
    ):
        raise ValueError("Expected complete adjusted daily manifest for the fixed universe")
    bars: Bars = {symbol: {} for symbol in symbols}
    cursors: dict[str, str | None] = {}
    for page in manifest["pages"]:
        symbol = page["symbol"]
        name = page["file"]
        if Path(name).name != name or (symbol in cursors and cursors[symbol] != page["before"]):
            raise ValueError("Invalid page path or cursor chain")
        raw = (directory / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != page["sha256"]:
            raise ValueError("Page hash mismatch")
        result = json.loads(gzip.decompress(raw) if name.endswith(".gz") else raw)["result"]
        rows = result["candles"]
        if result.get("nextBefore") != page["nextBefore"] or len(rows) != page["rows"]:
            raise ValueError("Page metadata mismatch")
        cursors[symbol] = page["nextBefore"]
        for row in rows:
            stamp = datetime.fromisoformat(row["timestamp"])
            day = stamp.astimezone(NY).date()
            prices = float(row["openPrice"]), float(row["closePrice"])
            if (
                stamp.utcoffset() is None
                or row["currency"] != "USD"
                or day in bars[symbol]
                or not all(math.isfinite(p) and p > 0 for p in prices)
            ):
                raise ValueError(f"Invalid daily bar for {symbol} on {day}")
            if spy_lows is not None and symbol == "SPY":
                low = float(row["lowPrice"])
                if not 0 < low <= min(prices):
                    raise ValueError("Invalid SPY low")
                spy_lows[day] = low
            bars[symbol][day] = prices
    if set(cursors) != set(symbols) or any(cursors.values()) or not all(bars.values()):
        raise ValueError("Missing final page or empty series")
    return bars


def month(day: date) -> int:
    return day.year * 12 + day.month - 1


def sector_target(bars: Bars, ends: dict[int, date], day: date) -> dict[str, float] | None:
    m = month(day)
    if m - 12 not in ends or m - 1 not in ends:
        return None
    start, end = ends[m - 12], ends[m - 1]
    scores = {}
    for symbol in [*SECTORS, "BIL"]:
        series = bars[symbol]
        if symbol in ("XLC", "XLRE"):
            first = min(series)
            age = m - month(first)
            if age < 13 or (age == 13 and day.day < first.day):
                continue
        if start not in series or end not in series:
            if min(series) > start:
                return None
            raise ValueError(f"Missing month-end price for {symbol}")
        scores[symbol] = series[end][1] / series[start][1] - 1
    top = sorted((s for s in scores if s != "BIL"), key=lambda s: (-scores[s], s))[:2]
    weights: dict[str, float] = {}
    for s in top:
        holding = s if scores[s] >= scores["BIL"] else "BIL"
        weights[holding] = weights.get(holding, 0.0) + 0.5
    return weights


def rebalance(
    holdings: dict[str, float],
    cash: float,
    target: dict[str, float],
    bars: Bars,
    day: date,
    commission: float = COMMISSION,
) -> tuple[dict[str, float], float, int, float]:
    prices = {s: bars[s][day][0] for s in sorted(holdings.keys() | target.keys())}
    values = {s: holdings.get(s, 0) * p for s, p in prices.items()}
    wealth = cash + sum(values.values())
    # Solve the self-financing target after fees; retain any numerical residual in cash.
    low, high = 0.0, wealth
    for _ in range(55):
        mid = (low + high) / 2
        turnover = sum(abs(target.get(s, 0) * mid - v) for s, v in values.items())
        if mid + commission * turnover <= wealth:
            low = mid
        else:
            high = mid
    delta = {s: target.get(s, 0) * low - v for s, v in values.items()}
    fee = sum(abs(v) for v in delta.values()) * commission
    return (
        {s: w * low / prices[s] for s, w in target.items()},
        max(0.0, wealth - low - fee),
        sum(abs(v) > wealth * 1e-12 for v in delta.values()),
        fee,
    )


@dataclass(frozen=True)
class Day:
    day: date
    before: float
    after: float
    trades: int
    commission: float
    fx: float


def simulate(bars: Bars, capital_usd: float, fx_fee: float) -> dict[str, list[Day]]:
    dates = sorted(bars["SPY"])
    ends: dict[int, date] = {}
    history: dict[str, list[Day]] = {r: [] for r in RULES}
    positions: dict[str, dict[str, float]] = {r: {} for r in RULES}
    cash = {r: capital_usd * (1 - fx_fee) for r in RULES}
    previous_trend = ""
    for j in range(min(199, len(dates) - 1)):
        if month(dates[j]) != month(dates[j + 1]):
            ends[month(dates[j])] = dates[j]
    for i in range(199, len(dates) - 1):
        signal, fill = dates[i : i + 2]
        monthly = month(signal) != month(fill)
        sector = None
        if monthly:
            sector = sector_target(bars, ends, signal)
        if monthly:
            ends[month(signal)] = signal
        first = not history["trend"]
        if first and sector is None:
            continue
        if monthly and sector is None:
            raise ValueError("Incomplete monthly signal after inception")
        closes = [bars["SPY"][d][1] for d in dates[i - 199 : i + 1]]
        trend = "SPY" if closes[-1] > statistics.fmean(closes) else "BIL"
        targets: dict[str, dict[str, float] | None] = {
            "trend": {trend: 1} if trend != previous_trend else None,
            "sector": sector,
            "SPY": {"SPY": 1} if first else None,
            "BIL": {"BIL": 1} if first else None,
        }
        previous_trend = trend
        for rule, weights in targets.items():
            before = capital_usd if first else history[rule][-1].after
            fee, trades = 0.0, 0
            if weights is not None:
                positions[rule], cash[rule], trades, fee = rebalance(
                    positions[rule], cash[rule], weights, bars, fill
                )
            value = cash[rule] + sum(q * bars[s][fill][1] for s, q in positions[rule].items())
            history[rule].append(
                Day(fill, before, value, trades, fee, capital_usd * fx_fee if first else 0.0)
            )
    if not history["trend"]:
        raise ValueError("Insufficient common history")
    return history


def metrics(rows: list[Day], elapsed: float) -> dict[str, float]:
    total = rows[-1].after / rows[0].before - 1
    peak = rows[0].before
    drawdown = 0.0
    for row in rows:
        peak = max(peak, row.after)
        drawdown = min(drawdown, row.after / peak - 1)
    returns = [r.after / r.before - 1 for r in rows]
    return {
        "total": total,
        "cagr": math.expm1(math.log1p(total) * 365.2425 / elapsed),
        "drawdown": drawdown,
        "volatility": (statistics.stdev(returns) * math.sqrt(252) if len(rows) > 1 else 0),
        "trades": sum(r.trades for r in rows),
        "commission": sum(r.commission for r in rows),
        "fx": sum(r.fx for r in rows),
    }


def report(history: dict[str, list[Day]]) -> list[dict]:
    days = [r.day for r in history["trend"]]
    n = len(days)
    periods = [("full", 0, n)] + [
        (f"third_{i + 1}", i * n // 3, (i + 1) * n // 3) for i in range(3)
    ]
    for year in sorted({d.year for d in days}):
        indices = [i for i, d in enumerate(days) if d.year == year]
        periods.append((str(year), indices[0], indices[-1] + 1))
    output = []
    for label, a, b in periods:
        if a == b:
            continue
        elapsed = (days[b - 1] - days[max(a - 1, 0)]).days + int(a == 0)
        stats = {r: metrics(rows[a:b], elapsed) for r, rows in history.items()}
        for row in stats.values():
            row["excess_spy"] = row["total"] - stats["SPY"]["total"]
            row["excess_bil"] = row["total"] - stats["BIL"]["total"]
            row["cost"] = row["commission"] + row["fx"]
        output.append(
            {"period": label, "start": str(days[a]), "end": str(days[b - 1]), "stats": stats}
        )
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument(
        "--krw-per-usd",
        required=True,
        type=float,
        help="Starting conversion rate for sizing, excluding FX cost",
    )
    args = parser.parse_args()
    if not math.isfinite(args.krw_per_usd) or args.krw_per_usd <= 0:
        parser.error("Starting exchange rate must be finite and positive")
    bars = load(args.dataset)
    print(
        json.dumps(
            {
                str(f): report(simulate(bars, 1_000_000 / args.krw_per_usd, f))
                for f in (0, 0.005, 0.01)
            },
            indent=2,
            allow_nan=False,
        )
    )


if __name__ == "__main__":
    main()
