"""Run the frozen W49 adaptive intraday screen on the local SPY and QQQ minute bars."""

from __future__ import annotations

import argparse
import json
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from statistics import fmean
from typing import Any

from tools.intraday_minute_screen import MINUTE, checked_page, local_time

SYMBOLS = ("SPY", "QQQ")
RULES = ("R1", "R2", "R3", "R4", "R5", "R6")
PAIRS = tuple((rule, symbol) for symbol in SYMBOLS for rule in RULES)
WINDOW = 60
MIN_TRADES = 8
KILL_DRAWDOWN = 0.05
KILL_DAYS = 5
KILL_STREAK = 4
FX = 0.005
SPLITS = {
    "design": (date(2021, 12, 1), date(2024, 5, 31)),
    "holdout": (date(2024, 6, 1), date.max),
}
Bars = dict[datetime, tuple[float, float]]


@dataclass(frozen=True)
class Costs:
    spread: float = 0.0002
    adverse: float = 0.0


BASE = Costs()
STRESS = Costs(spread=0.0005, adverse=0.0002)


@dataclass
class Result:
    dates: list[date]
    equity: list[float]
    trades: list[tuple[date, str, str, float]] = field(default_factory=list)
    killed: list[date] = field(default_factory=list)
    enabled: list[list[tuple[str, str]]] = field(default_factory=list)


def stamps(opening: datetime, close: datetime) -> dict[str, datetime]:
    """Named bar stamps of one session. The provider stamps each minute at its end."""
    exit_time = close - timedelta(minutes=65)
    at = {
        "open": opening + MINUTE,
        "p935": opening + timedelta(minutes=5),
        "p945": opening + timedelta(minutes=15),
        "p1000": opening + timedelta(minutes=30),
        "p1200": opening + timedelta(minutes=150),
        "exit": exit_time + MINUTE,
        "close": close,
    }
    return at


def needed_times(opening: datetime, close: datetime) -> set[datetime]:
    at = stamps(opening, close)
    result = {at["open"], at["close"], at["exit"], at["exit"] + MINUTE}
    for key in ("p935", "p945", "p1000", "p1200"):
        result.update({at[key], at[key] + MINUTE, at[key] + 2 * MINUTE})
    return result


def load_minutes(directory: Path) -> tuple[list[tuple[datetime, datetime]], dict[str, Bars]]:
    """Load the sessions and the bars the rules need from the W46 dataset."""
    manifest = json.loads((directory / "manifest.json").read_bytes())
    if (
        manifest["complete"] is not True
        or manifest["adjusted"] is not True
        or manifest["interval"] != "1m"
        or manifest["symbols"] != list(SYMBOLS)
    ):
        raise ValueError("Expected complete W46 dataset")
    sessions: list[tuple[datetime, datetime]] = []
    expected = date.fromisoformat(manifest["end"])
    for item in manifest["calendars"]:
        cal = checked_page(directory, item)
        if date.fromisoformat(cal["today"]["date"]) != expected:
            raise ValueError("Calendar chain mismatch")
        regular = cal["today"]["regularMarket"]
        opening, close = (local_time(regular[k]) for k in ("startTime", "endTime"))
        if opening.date() != expected or opening.hour != 9 or opening.minute != 30:
            raise ValueError("Unsupported regular session")
        sessions.append((opening, close))
        expected = date.fromisoformat(cal["previousBusinessDay"]["date"])
    sessions.reverse()
    needed = {t for opening, close in sessions for t in needed_times(opening, close)}
    data: dict[str, Bars] = {symbol: {} for symbol in SYMBOLS}
    for symbol, bars in data.items():
        before = sessions[-1][1]
        for item in manifest["pages"][symbol]:
            if local_time(item["before"]) != before:
                raise ValueError("Broken page chain")
            page = checked_page(directory, item)
            for row in page["candles"]:
                stamp = local_time(row["timestamp"])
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
    return sessions, data


def round_trip(entry: float, exit_price: float, costs: Costs) -> float:
    """Return of one trade after half the spread and the adverse move on each side."""
    side = costs.spread / 2 + costs.adverse
    return exit_price * (1 - side) / (entry * (1 + side)) - 1


def fill(bars: Bars, stamp: datetime) -> float | None:
    """Mean of the opens of the bar at stamp and the next bar."""
    first, second = bars.get(stamp), bars.get(stamp + MINUTE)
    if first is None or second is None:
        return None
    return (first[0] + second[0]) / 2


def signal_entry(
    rule: str,
    bars: Bars,
    at: dict[str, datetime],
    prior: tuple[float, float] | None,
) -> datetime | None:
    """Return the entry bar stamp if the rule signals, using only data before that bar."""
    day_open = bars.get(at["open"])
    if day_open is None:
        return None
    opened = day_open[0]
    if rule in ("R1", "R2"):
        price = bars.get(at["p1000"])
        if price is None:
            return None
        hit = price[1] > opened if rule == "R1" else price[1] <= opened * (1 - 0.003)
        return at["p1000"] + MINUTE if hit else None
    if rule == "R5":
        morning, noon = bars.get(at["p1000"]), bars.get(at["p1200"])
        if morning is None or noon is None:
            return None
        return at["p1200"] + MINUTE if noon[1] > morning[1] and noon[1] > opened else None
    if prior is None:
        return None
    if rule == "R3":
        return at["p935"] if opened <= prior[1] * (1 - 0.005) else None
    if rule == "R4":
        price = bars.get(at["p945"])
        if price is None or opened < prior[1] * (1 + 0.005):
            return None
        return at["p945"] + MINUTE if price[1] > opened else None
    return at["p935"] if prior[1] / prior[0] - 1 <= -0.01 else None


def day_trade(
    rule: str,
    bars: Bars,
    session: tuple[datetime, datetime],
    prior: tuple[float, float] | None,
    costs: Costs,
) -> float | None:
    """Return the after-cost return of the rule on one session, or None without a signal."""
    at = stamps(*session)
    entry_stamp = signal_entry(rule, bars, at, prior)
    if entry_stamp is None or not entry_stamp + MINUTE < at["exit"]:
        return None
    entry, exit_price = fill(bars, entry_stamp), fill(bars, at["exit"])
    if entry is None or exit_price is None:
        return None
    return round_trip(entry, exit_price, costs)


def prior_regular(
    bars: Bars, previous: tuple[datetime, datetime] | None
) -> tuple[float, float] | None:
    """Return the prior regular session open and close, or None if a bar is missing."""
    if previous is None:
        return None
    at = stamps(*previous)
    first, last = bars.get(at["open"]), bars.get(at["close"])
    return None if first is None or last is None else (first[0], last[1])


def pair_table(
    sessions: list[tuple[datetime, datetime]], data: dict[str, Bars], costs: Costs
) -> dict[tuple[str, str], list[float | None]]:
    """Return per-session after-cost returns of every pair; None means no signal."""
    table: dict[tuple[str, str], list[float | None]] = {pair: [] for pair in PAIRS}
    for index, session in enumerate(sessions):
        previous = sessions[index - 1] if index else None
        for rule, symbol in PAIRS:
            bars = data[symbol]
            prior = prior_regular(bars, previous)
            table[(rule, symbol)].append(day_trade(rule, bars, session, prior, costs))
    return table


def trailing(
    table: dict[tuple[str, str], list[float | None]], index: int
) -> dict[tuple[str, str], float]:
    """Return the trailing mean of enabled pairs, using only sessions before index."""
    enabled = {}
    for pair, series in table.items():
        past = [r for r in series[max(0, index - WINDOW) : index] if r is not None]
        if len(past) >= MIN_TRADES and fmean(past) > 0:
            enabled[pair] = fmean(past)
    return enabled


def pick(
    enabled: dict[tuple[str, str], float], today: dict[tuple[str, str], float | None]
) -> tuple[str, str] | None:
    """Return the signalling enabled pair with the highest trailing mean."""
    live = [p for p in PAIRS if p in enabled and today[p] is not None]
    return max(live, key=lambda p: enabled[p]) if live else None


def run(
    sessions: list[tuple[datetime, datetime]],
    table: dict[tuple[str, str], list[float | None]],
    first: int,
    last: int,
) -> Result:
    """Trade sessions first..last with the trailing selection and the kill switch."""
    result = Result([], [])
    wealth, peak = 1.0, 1.0
    pause, losses = 0, 0
    resumed = False
    for index in range(first, last + 1):
        day = sessions[index][0].date()
        enabled = trailing(table, index)
        result.enabled.append(sorted(enabled))
        if pause > 0:
            pause -= 1
            result.killed.append(day)
            resumed = pause == 0
        else:
            if resumed:
                peak, losses, resumed = wealth, 0, False
            chosen = pick(enabled, {p: s[index] for p, s in table.items()})
            if chosen is not None:
                ret = table[chosen][index]
                assert ret is not None
                wealth *= 1 + ret
                result.trades.append((day, chosen[0], chosen[1], ret))
                losses = losses + 1 if ret < 0 else 0
            peak = max(peak, wealth)
            if wealth / peak - 1 <= -KILL_DRAWDOWN or losses >= KILL_STREAK:
                pause = KILL_DAYS
        result.dates.append(day)
        result.equity.append(wealth)
    return result


def max_drawdown(equity: list[float]) -> float:
    peak, worst = 1.0, 0.0
    for value in equity:
        peak = max(peak, value)
        worst = min(worst, value / peak - 1)
    return worst


def summarize(result: Result) -> dict[str, Any]:
    returns = [r for *_, r in result.trades]
    years = max((result.dates[-1] - result.dates[0]).days, 1) / 365.25
    final = result.equity[-1]
    after_fx = final * (1 - FX)
    traded = {d for d, *_ in result.trades}
    return {
        "first": result.dates[0].isoformat(),
        "last": result.dates[-1].isoformat(),
        "return_ex_fx": final - 1,
        "return_after_fx": after_fx - 1,
        "cagr_after_fx": after_fx ** (1 / years) - 1 if after_fx > 0 else -1.0,
        "max_drawdown": max_drawdown(result.equity),
        "sessions": len(result.dates),
        "trades": len(returns),
        "days_in_cash": len(result.dates) - len(traded),
        "kill_switch_days": len(result.killed),
        "hit_rate": fmean(r > 0 for r in returns) if returns else None,
        "mean_per_trade": fmean(returns) if returns else None,
        "trades_by_pair": {
            f"{rule}-{symbol}": sum(1 for _, r, s, _ in result.trades if (r, s) == (rule, symbol))
            for rule, symbol in PAIRS
        },
    }


def enabled_report(result: Result) -> dict[str, Any]:
    share = {
        f"{rule}-{symbol}": fmean((rule, symbol) in day for day in result.enabled)
        for rule, symbol in PAIRS
    }
    by_year: dict[str, list[int]] = {}
    for day, enabled in zip(result.dates, result.enabled, strict=True):
        by_year.setdefault(str(day.year), []).append(len(enabled))
    return {
        "share_of_days_enabled": share,
        "mean_enabled_pairs_by_year": {y: fmean(v) for y, v in by_year.items()},
        "days_with_no_enabled_pair": sum(1 for e in result.enabled if not e),
    }


def buy_and_hold(
    sessions: list[tuple[datetime, datetime]], bars: Bars, first: int, last: int, costs: Costs
) -> dict[str, Any]:
    opened = bars[stamps(*sessions[first])["open"]][0]
    closed = bars[stamps(*sessions[last])["close"]][1]
    gross = round_trip(opened, closed, costs)
    after_fx = (1 + gross) * (1 - FX)
    return {"return_ex_fx": gross, "return_after_fx": after_fx - 1}


def split_range(sessions: list[tuple[datetime, datetime]], split: str) -> tuple[int, int]:
    begin, end = SPLITS[split]
    indexes = [i for i, (o, _) in enumerate(sessions) if begin <= o.date() <= end]
    if not indexes:
        raise ValueError(f"No sessions in split {split}")
    return indexes[0], indexes[-1]


def evaluate(
    sessions: list[tuple[datetime, datetime]], data: dict[str, Bars], split: str
) -> dict[str, Any]:
    first, last = split_range(sessions, split)
    output: dict[str, Any] = {"split": split}
    for name, costs in (("base", BASE), ("stress", STRESS)):
        table = pair_table(sessions, data, costs)
        result = run(sessions, table, first, last)
        summary = summarize(result)
        summary["spy_buy_and_hold"] = buy_and_hold(sessions, data["SPY"], first, last, costs)
        summary["cash"] = {"return_ex_fx": 0.0}
        summary["kill_switch_dates"] = [d.isoformat() for d in result.killed]
        summary["enabled"] = enabled_report(result)
        output[name] = summary
    output["pass"] = all(output[n]["return_after_fx"] > 0 for n in ("base", "stress"))
    output["pass_ex_fx"] = all(output[n]["return_ex_fx"] > 0 for n in ("base", "stress"))
    return output


def main(argv: list[str] | None = None, loader: Callable[..., Any] = load_minutes) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("--split", choices=sorted(SPLITS), required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    lock = args.out.parent / "holdout.lock"
    if args.split == "holdout" and lock.exists():
        raise SystemExit("The holdout run was already made")
    sessions, data = loader(args.dataset)
    result = evaluate(sessions, data, args.split)
    args.out.write_text(json.dumps(result, indent=1))
    if args.split == "holdout":
        lock.write_text(args.out.name)
    print(json.dumps({k: v for k, v in result.items() if k in ("split", "pass", "pass_ex_fx")}))


if __name__ == "__main__":
    main()
