"""Evaluate the frozen SPY and QQQ intraday screens on local regular sessions."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from datetime import date, datetime, time, timedelta
from pathlib import Path
from statistics import fmean
from typing import Any
from zoneinfo import ZoneInfo

from tools.daily_screen import load as load_daily

NY = ZoneInfo("America/New_York")
FEE = 0.001
FX = 0.005
START = date(2021, 12, 1)
MINUTE = timedelta(minutes=1)
Prices = tuple[float, float]
Session = tuple[datetime, datetime]


def required_times(session: Session) -> tuple[datetime, ...]:
    opening, close = session
    if opening.time() != time(9, 30) or opening.date() != close.date():
        raise ValueError("Unsupported regular session")
    exit_time = close - timedelta(minutes=65)
    signal = opening + timedelta(minutes=30)
    if not signal < exit_time or close.time() > time(16):
        raise ValueError("Invalid exit window")
    # The provider stamps each minute at its end, including the execution bars.
    return opening + MINUTE, signal, signal + MINUTE, exit_time + MINUTE, close


def trade(bars: dict[datetime, Prices], session: Session, spread: float) -> float | None:
    opening, signal, entry, exit_bar, _ = required_times(session)
    if bars[signal][1] <= bars[opening][0]:
        return None
    return trade_return(bars[entry][0], bars[exit_bar][0], spread)


def trade_return(entry: float, exit_price: float, spread: float) -> float:
    return exit_price * (1 - spread / 2) * (1 - FEE) / (entry * (1 + spread / 2) * (1 + FEE)) - 1


def summarize(
    rows: list[tuple[date, float | None]], funding: bool
) -> dict[str, float | int | None]:
    wealth = 1 - FX if funding else 1.0
    peak = 1.0
    dd = wealth - 1
    trades = []
    for _, result in rows:
        if result is not None:
            wealth *= 1 + result
            trades.append(result)
        peak = max(peak, wealth)
        dd = min(dd, wealth / peak - 1)
    return {
        "return": wealth - 1,
        "drawdown": dd,
        "sessions": len(rows),
        "trades": len(trades),
        "hit_rate": fmean(r > 0 for r in trades) if trades else None,
        "average": fmean(trades) if trades else None,
    }


def checked_page(directory: Path, item: dict[str, Any]) -> dict[str, Any]:
    name = item["file"]
    if Path(name).name != name:
        raise ValueError("Invalid page name")
    raw = (directory / name).read_bytes()
    if hashlib.sha256(raw).hexdigest() != item["sha256"]:
        raise ValueError("Page digest mismatch")
    return json.loads(raw)


def load(
    directory: Path, observed: bool = False
) -> tuple[list[Session], dict[str, dict[datetime, Prices]]]:
    manifest = json.loads((directory / "manifest.json").read_bytes())
    if (
        manifest["complete"] is not True
        or manifest["adjusted"] is not True
        or manifest["interval"] != "1m"
        or manifest["symbols"] != ["SPY", "QQQ"]
    ):
        raise ValueError("Expected complete W46 dataset")
    sessions: list[Session] = []
    expected = date.fromisoformat(manifest["end"])
    for item in manifest["calendars"]:
        cal = checked_page(directory, item)
        if date.fromisoformat(cal["today"]["date"]) != expected:
            raise ValueError("Calendar chain mismatch")
        regular = cal["today"]["regularMarket"]
        opening, close = (local_time(regular[k]) for k in ("startTime", "endTime"))
        if opening.date() != expected:
            raise ValueError("Calendar date mismatch")
        sessions.append((opening, close))
        previous = date.fromisoformat(cal["previousBusinessDay"]["date"])
        if previous >= expected:
            raise ValueError("Nondecreasing calendar cursor")
        expected = previous
    sessions.reverse()
    if not sessions or sessions[0][0].date() != START or expected >= START:
        raise ValueError("Incomplete calendar coverage")
    needed = {t for session in sessions for t in required_times(session)}
    data: dict[str, dict[datetime, Prices]] = {"SPY": {}, "QQQ": {}}
    for symbol, bars in data.items():
        before = sessions[-1][1]
        previous_stamp = None
        for item in manifest["pages"][symbol]:
            if local_time(item["before"]) != before:
                raise ValueError("Broken page chain")
            page = checked_page(directory, item)
            for row in page["candles"]:
                stamp = local_time(row["timestamp"])
                if stamp > before or (previous_stamp is not None and stamp >= previous_stamp):
                    raise ValueError("Bar order or boundary violated")
                previous_stamp = stamp
                if stamp in needed:
                    prices = (float(row["openPrice"]), float(row["closePrice"]))
                    if row["currency"] != "USD" or not all(
                        math.isfinite(p) and p > 0 for p in prices
                    ):
                        raise ValueError("Invalid price")
                    bars[stamp] = prices
            cursor = page.get("nextBefore")
            if cursor:
                older = local_time(cursor)
                if older >= before:
                    raise ValueError("Cursor did not advance")
                before = older
        missing = needed - bars.keys()
        if observed:
            excluded = {date(2024, 7, d) for d in (25, 26, 29, 30, 31)} | {
                date(2024, 8, 1),
                date(2024, 8, 2),
            }
            if symbol == "SPY":
                excluded.add(date(2024, 7, 24))
            if missing != {t for t in needed if t.date() in excluded}:
                raise ValueError("Coverage differs from reviewed gap")
        elif missing:
            raise ValueError(f"Missing {len(needed - bars.keys())} required bars for {symbol}")
    return sessions, data


def local_time(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Missing time zone")
    return stamp.astimezone(NY)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument(
        "--observed-with-daily", type=Path, help="W43 daily archive for reviewed gap"
    )
    args = parser.parse_args()
    sessions, data = load(args.dataset, args.observed_with_daily is not None)
    common = [
        s for s in sessions if all(t in bars for bars in data.values() for t in required_times(s))
    ]
    gap_factor = 1.0
    if len(common) != len(sessions):
        if (len(common), len(sessions)) != (1249, 1257):
            raise ValueError("Unexpected common session count")
        daily = load_daily(args.observed_with_daily)["SPY"]
        gap_factor = daily[date(2024, 8, 2)][1] / daily[date(2024, 7, 23)][1]
    for spread in (0.0002, 0.0005):
        spy = data["SPY"]
        opening = spy[required_times(sessions[0])[0]][0]
        closing = spy[sessions[-1][1]][1]
        benchmark = (1 - FX) * (1 + trade_return(opening, closing, spread)) - 1
        for symbol, bars in data.items():
            rows = [(s[0].date(), trade(bars, s, spread)) for s in common]
            total = summarize(rows, True)
            value = total["return"]
            assert value is not None
            best = max(r for _, r in rows if r is not None)
            upper = (1 + value) * (1 + best) ** (len(sessions) - len(common)) - 1
            matched = (1 + benchmark) / gap_factor - 1
            years = sorted({d.year for d, _ in rows})
            annual = {
                y: summarize([r for r in rows if r[0].year == y], y == years[0]) for y in years
            }
            print(
                json.dumps(
                    {
                        "symbol": symbol,
                        "spread": spread,
                        "total": total,
                        "annual": annual,
                        "spy": matched,
                        "spy_full": benchmark,
                        "best_trade": best,
                        "upper": upper,
                        "reject": (value <= 0 or value < matched)
                        and (upper <= 0 or upper < benchmark),
                    }
                )
            )


if __name__ == "__main__":
    main()
