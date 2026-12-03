"""Run one registered W45 split on local adjusted daily bars."""

import argparse
import itertools
import json
import math
from bisect import bisect_right
from datetime import date
from pathlib import Path
from statistics import fmean, stdev

from tools.daily_screen import Bars, Day, load, metrics, month, rebalance

ADDITIONS = ["EFA", "IEF", "GLD", "VNQ"]
ASSETS = ["SPY", *ADDITIONS]
EQUITY = {"SPY", "EFA", "VNQ"}
YIELD = {"SPY": 0.0103, "EFA": 0.022, "IEF": 0.0445, "GLD": 0.0, "VNQ": 0.0327, "BIL": 0.0369}
SPLITS = {
    "design": ("2008-06-01", "2019-12-31"),
    "holdout": ("2020-01-01", "2026-12-31"),
    "extra": ("1993-01-01", "2008-12-31"),
}


def allocation(
    arm: str,
    bars: Bars,
    days: list[date],
    lows: dict[date, float],
    i: int,
    ends: list[date],
    held: bool,
    months: int,
) -> dict[str, float] | None:
    day = days[i]
    if arm == "H5":
        if i < 199:
            return None
        close = bars["SPY"][day][1]
        history = [bars["SPY"][d][1] for d in days[i - 199 : i + 1]]
        if held and close > fmean(history[-5:]):
            return {"BIL": 1}
        if not held and close > fmean(history) and close < min(lows[d] for d in days[i - 5 : i]):
            return {"SPY": 1}
        return None
    if not ends or ends[-1] != day:
        return None
    if arm in ("H1", "H2"):
        if len(ends) < months:
            return None
        assets = ["SPY"] if arm == "H1" else ASSETS
        weights: dict[str, float] = {}
        for s in assets:
            mean = fmean(bars[s][d][1] for d in ends[-months:])
            choice = s if bars[s][day][1] > mean else "BIL"
            weights[choice] = weights.get(choice, 0) + 1 / len(assets)
        return weights
    if arm == "H3":
        if len(ends) <= months:
            return None
        scores = {s: bars[s][day][1] / bars[s][ends[-1 - months]][1] - 1 for s in ("SPY", "EFA")}
        winner = max(scores, key=scores.__getitem__)
        return {winner if scores[winner] > 0 else "IEF": 1}
    if arm != "H4" or i < 20:
        return None
    closes = [bars["SPY"][d][1] for d in days[i - 20 : i + 1]]
    vol = stdev(b / a - 1 for a, b in itertools.pairwise(closes)) * math.sqrt(252)
    w = min(1, 0.12 / vol) if vol else 1.0
    return {"SPY": w, "BIL": 1 - w}


def simulate(
    arm: str,
    bars: Bars,
    days: list[date],
    lows: dict[date, float],
    ends: list[date],
    start: date,
    end: date,
    income: bool,
    fee: float,
    delay: int,
    months: int,
    mix: float = 0.0,
) -> dict[str, float]:
    holdings: dict[str, float] = {}
    cash = 0.995
    history: list[Day] = []
    exposures = []
    first_bill = min(bars["BIL"])
    for i, day in enumerate(days):
        if not start <= day <= end:
            continue
        j = i - 1 - delay
        target = None
        if arm == "mix":
            target = {"SPY": mix, "BIL": 1 - mix}
        elif arm == "SPY":
            target = None if history else {"SPY": 1.0}
        elif arm == "60/40":
            if not history or (j >= 0 and days[j].year != days[j + 1].year):
                target = {"SPY": 0.6, "IEF": 0.4}
        elif j >= 0:
            signal = days[j]
            target = allocation(
                arm,
                bars,
                days,
                lows,
                j,
                ends[: bisect_right(ends, signal)],
                bool(holdings.get("SPY")),
                months,
            )
        if not history and target is None:
            target = {"BIL": 1.0}
        cash_weight = 0.0
        if target is not None:
            target = {s: w for s, w in target.items() if w}
            # The extra sample holds uninvested USD in the defensive sleeve before BIL exists.
            if "BIL" in target and day < first_bill:
                cash_weight = target.pop("BIL")
        if income and i:
            prior = days[i - 1]
            cash += sum(
                q * bars[s][prior][1] * YIELD[s] * (day - prior).days / 365.2425
                for s, q in holdings.items()
            )
        trades, cost = 0, 0.0
        if target is not None:
            opening = cash + sum(q * bars[s][day][0] for s, q in holdings.items())
            holdings, cash, trades, cost = rebalance(holdings, cash, target, bars, day, fee)
            cash += cash_weight * (opening - cost)
        values = {s: q * bars[s][day][1] for s, q in holdings.items()}
        value = cash + sum(values.values())
        exposures.append(sum(v for s, v in values.items() if s in EQUITY) / value)
        history.append(
            Day(
                day,
                history[-1].after if history else 1.0,
                value,
                trades,
                cost,
                0.0 if history else 0.005,
            )
        )
    stats = metrics(history, (history[-1].day - history[0].day).days + 1)
    stats["equity"] = fmean(exposures)
    return stats


def passes(row: dict[str, float], spy: dict[str, float], mix: dict[str, float]) -> dict[str, bool]:
    return {
        "cagr": row["cagr"] >= spy["cagr"] - 0.02,
        "drawdown": row["drawdown"] >= -0.30,
        "ratio": row["cagr"] * abs(mix["drawdown"]) > mix["cagr"] * abs(row["drawdown"]),
        "fee_budget": row["commission"] <= 0.15,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("original", type=Path)
    parser.add_argument("additions", type=Path)
    parser.add_argument("split", choices=SPLITS)
    args = parser.parse_args()
    lows: dict[date, float] = {}
    bars = load(args.original, spy_lows=lows)
    bars.update(load(args.additions, ADDITIONS))
    days = sorted(bars["SPY"])
    ends = [a for a, b in itertools.pairwise(days) if month(a) != month(b)]
    start, end = map(date.fromisoformat, SPLITS[args.split])
    arms = ["H1", "H4", "H5"] if args.split == "extra" else ["H1", "H2", "H3", "H4", "H5"]
    for income in (False, True):
        for label, fee, delay in [
            ("base", 0.001, 0),
            ("cost", 0.002, 0),
            ("late", 0.001, 1),
            ("8m", 0.001, 0),
            ("12m", 0.001, 0),
        ]:

            def run(
                arm: str,
                months: int,
                mix: float = 0.0,
                income: bool = income,
                fee: float = fee,
                delay: int = delay,
            ) -> dict[str, float]:
                return simulate(
                    arm, bars, days, lows, ends, start, end, income, fee, delay, months, mix
                )

            spy = run("SPY", 10)
            for arm in arms:
                months = 12 if arm == "H3" else 10
                if label.endswith("m"):
                    if arm not in ("H1", "H2", "H3"):
                        continue
                    months = int(label[:-1])
                row = run(arm, months)
                mix = run("mix", months, row["equity"])
                print(
                    json.dumps(
                        {
                            "income": income,
                            "case": label,
                            "arm": arm,
                            "result": row,
                            "spy": spy,
                            "mix": mix,
                            "checks": passes(row, spy, mix),
                        }
                    )
                )
            if label == "base" and args.split != "extra":
                print(
                    json.dumps(
                        {
                            "income": income,
                            "case": label,
                            "arm": "60/40",
                            "result": run("60/40", 10),
                        }
                    )
                )


if __name__ == "__main__":
    main()
