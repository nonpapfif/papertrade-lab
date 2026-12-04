"""Run the registered W47 C1 KR foreign and institutional flow screen on cached KRX daily data."""

from __future__ import annotations

import argparse
import gzip
import importlib
import json
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from statistics import fmean
from typing import Any, NamedTuple

BENCHMARK = "069500"
CAPITAL = 1_000_000
MAX_POSITIONS = 5
TOP_RANKED = 30
MIN_CAP = 300_000_000_000
MA_DAYS = 20
FLOW_DAYS = 5
VOLUME_DAYS = 5
VOLUME_RATIO = 1.5
HOLD_OPENS = 5
COMMISSION = 0.00015
SELL_TAX = 0.002
SLIPPAGE = 0.001
STRESS_SLIPPAGE = 0.003
SPLITS = {"design": ("20160101", "20211231"), "holdout": ("20220101", "99991231")}
MARKETS = ("KOSPI", "KOSDAQ")
# KRX column and investor labels, written as escapes to keep the source ASCII.
OPEN, HIGH, LOW, CLOSE = "\uc2dc\uac00", "\uace0\uac00", "\uc800\uac00", "\uc885\uac00"
VOLUME, CAP = "\uac70\ub798\ub7c9", "\uc2dc\uac00\ucd1d\uc561"
NET_VALUE = "\uc21c\ub9e4\uc218\uac70\ub798\ub300\uae08"
INVESTORS = ("\uc678\uad6d\uc778", "\uae30\uad00\ud569\uacc4")
FIELDS = ("open", "high", "low", "close", "volume", "cap", "foreign", "inst")


class Row(NamedTuple):
    open: float
    high: float
    low: float
    close: float
    volume: float
    cap: float
    foreign: float
    inst: float


@dataclass
class Market:
    sessions: list[str]
    rows: dict[str, list[Row | None]]
    listed: list[frozenset[str]]
    bench: list[Row | None]


@dataclass(frozen=True)
class Variant:
    normalized: bool = False
    hold: int = HOLD_OPENS
    skip_unaffordable: bool = False
    extend: bool = False


VARIANTS = {
    "C1": Variant(),
    "C2": Variant(normalized=True, skip_unaffordable=True),
    "C3": Variant(hold=20, skip_unaffordable=True, extend=True),
}


@dataclass
class Costs:
    commission: float = COMMISSION
    tax: float = SELL_TAX
    slippage: float = SLIPPAGE


@dataclass
class Position:
    ticker: str
    shares: int
    entry_idx: int
    exit_idx: int
    cost: float


@dataclass
class Pending:
    ticker: str
    target: float
    signal_idx: int


@dataclass
class Trade:
    ticker: str
    entry: str
    exit: str
    shares: int
    ret: float


@dataclass
class Run:
    dates: list[str]
    equity: list[float]
    final: float
    trades: list[Trade] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    open_positions: int = 0
    buys: list[tuple[str, float]] = field(default_factory=list)


def day_dir(root: Path) -> Path:
    return root / "daily"


def is_common(ticker: str) -> bool:
    return len(ticker) == 6 and ticker.isdigit() and ticker.endswith("0")


def usable_open(row: Row | None) -> bool:
    return row is not None and row.open > 0 and row.volume > 0


def signals(market: Market, i: int) -> list[tuple[str, float]]:
    """Return the C1 candidates after close i: the top 5 that pass every filter."""
    return passing(market, i)[:MAX_POSITIONS]


def passing(market: Market, i: int, normalized: bool = False) -> list[tuple[str, float]]:
    """Return every ticker that passes steps 1-3 after close i, best score first."""
    if i < max(MA_DAYS - 1, FLOW_DAYS - 1, VOLUME_DAYS):
        return []
    scored: list[tuple[float, str]] = []
    for ticker in market.listed[i]:
        series = market.rows.get(ticker)
        if series is None or not is_common(ticker):
            continue
        today = series[i]
        if today is None or today.cap < MIN_CAP:
            continue
        flows = series[i - FLOW_DAYS + 1 : i + 1]
        if any(r is None for r in flows):
            continue
        flow = sum(r.foreign + r.inst for r in flows if r)
        scored.append((flow / today.cap if normalized else flow, ticker))
    scored.sort(key=lambda item: (-item[0], item[1]))
    passed = []
    for score, ticker in scored[:TOP_RANKED]:
        series = market.rows[ticker]
        today = series[i]
        closes = series[i - MA_DAYS + 1 : i + 1]
        prior = series[i - VOLUME_DAYS : i]
        if today is None or any(r is None or r.close <= 0 for r in closes):
            continue
        if any(r is None for r in prior):
            continue
        average = fmean(r.volume for r in prior if r)
        if average <= 0 or today.volume < VOLUME_RATIO * average:
            continue
        if today.close <= fmean(r.close for r in closes if r):
            continue
        passed.append((ticker, score))
    return passed


def last_close(series: list[Row | None], i: int) -> float:
    for j in range(i, -1, -1):
        row = series[j]
        if row is not None and row.close > 0:
            return row.close
    return 0.0


def simulate(
    market: Market,
    first: int,
    last: int,
    costs: Costs,
    variant: Variant = VARIANTS["C1"],
    delist_exit: bool = False,
) -> Run:
    """Run one variant. With delist_exit, orders and holdings in names with no later data end."""
    cash = float(CAPITAL)
    positions: list[Position] = []
    pending: list[Pending] = []
    run = Run([], [], 0.0)
    for i in range(first, last + 1):
        held = {p.ticker for p in positions} | {p.ticker for p in pending}
        if delist_exit:
            cash = settle_delisted(market, positions, pending, run, cash, i, costs)
        for pos in list(positions):
            if i < pos.exit_idx:
                continue
            if variant.extend and i == pos.exit_idx and i > first:
                top = [t for t, _ in passing(market, i - 1)[:MAX_POSITIONS]]
                if pos.ticker in top:
                    pos.exit_idx += variant.hold
                    run.events.append(event("extended", pos.ticker, market.sessions[i]))
                    continue
            row = market.rows[pos.ticker][i]
            if not usable_open(row):
                run.events.append(event("sell_failed", pos.ticker, market.sessions[i]))
                continue
            assert row is not None
            price = row.open * (1 - costs.slippage)
            proceeds = pos.shares * price * (1 - costs.commission - costs.tax)
            cash += proceeds
            positions.remove(pos)
            entry = market.sessions[pos.entry_idx]
            run.trades.append(
                Trade(pos.ticker, entry, market.sessions[i], pos.shares, proceeds / pos.cost - 1)
            )
        for order in list(pending):
            row = market.rows[order.ticker][i]
            if not usable_open(row):
                run.events.append(event("buy_failed", order.ticker, market.sessions[i]))
                continue
            pending.remove(order)
            assert row is not None
            cash = enter(market, positions, run, cash, order, row, i, costs, variant)
        if i > first:
            free = MAX_POSITIONS - len(positions) - len(pending)
            reserved = sum(p.target for p in pending)
            if free > 0:
                target = (cash - reserved) / free
                picks = choose(market, run, i, free, target, held, costs, variant)
                for ticker in picks:
                    order = Pending(ticker, target, i - 1)
                    row = market.rows[ticker][i]
                    if not usable_open(row):
                        run.events.append(event("buy_failed", ticker, market.sessions[i]))
                        pending.append(order)
                        continue
                    assert row is not None
                    cash = enter(market, positions, run, cash, order, row, i, costs, variant)
        value = cash + sum(p.shares * last_close(market.rows[p.ticker], i) for p in positions)
        run.dates.append(market.sessions[i])
        run.equity.append(value)
    run.open_positions = len(positions)
    run.final = cash + sum(
        p.shares
        * last_close(market.rows[p.ticker], last)
        * (1 - costs.slippage - costs.commission - costs.tax)
        for p in positions
    )
    return run


def settle_delisted(
    market: Market,
    positions: list[Position],
    pending: list[Pending],
    run: Run,
    cash: float,
    i: int,
    costs: Costs,
) -> float:
    """Cancel pending buys and sell holdings at the last close once a name has no later data."""

    def gone(ticker: str) -> bool:
        return all(r is None for r in market.rows[ticker][i:])

    for order in [o for o in pending if gone(o.ticker)]:
        pending.remove(order)
        run.events.append(event("buy_cancelled_delisted", order.ticker, market.sessions[i]))
    for pos in [p for p in positions if gone(p.ticker)]:
        price = last_close(market.rows[pos.ticker], i) * (1 - costs.slippage)
        proceeds = pos.shares * price * (1 - costs.commission - costs.tax)
        cash += proceeds
        positions.remove(pos)
        run.events.append(event("sold_delisted", pos.ticker, market.sessions[i]))
        entry = market.sessions[pos.entry_idx]
        trade = Trade(pos.ticker, entry, market.sessions[i], pos.shares, proceeds / pos.cost - 1)
        run.trades.append(trade)
    return cash


def choose(
    market: Market,
    run: Run,
    i: int,
    free: int,
    target: float,
    held: set[str],
    costs: Costs,
    variant: Variant,
) -> list[str]:
    """Pick the tickers to buy at open i from the signals of close i-1."""
    ranked = [t for t, _ in passing(market, i - 1, variant.normalized) if t not in held]
    wanted = [t for t, _ in passing(market, i - 1, variant.normalized)[:MAX_POSITIONS]]
    if not variant.skip_unaffordable:
        return [t for t in wanted if t not in held][:free]
    need = min(free, len([t for t in wanted if t not in held]))
    picks: list[str] = []
    for ticker in ranked:
        if len(picks) == need:
            break
        row = market.rows[ticker][i]
        if usable_open(row):
            assert row is not None
            if row.open * (1 + costs.slippage) * (1 + costs.commission) > target:
                run.events.append(event("skipped_unaffordable", ticker, market.sessions[i]))
                continue
        picks.append(ticker)
    return picks


def event(kind: str, ticker: str, day: str) -> dict[str, Any]:
    return {"kind": kind, "ticker": ticker, "date": day}


def enter(
    market: Market,
    positions: list[Position],
    run: Run,
    cash: float,
    order: Pending,
    row: Row,
    i: int,
    costs: Costs,
    variant: Variant,
) -> float:
    unit = row.open * (1 + costs.slippage) * (1 + costs.commission)
    shares = min(math.floor(order.target / unit), math.floor(cash / unit))
    if shares < 1:
        run.events.append(event("unaffordable", order.ticker, market.sessions[i]))
        return cash
    cost = shares * unit
    positions.append(Position(order.ticker, shares, i, i + variant.hold, cost))
    run.buys.append((market.sessions[i], cost))
    return cash - cost


def benchmark(market: Market, first: int, last: int, costs: Costs) -> Run:
    start = next((i for i in range(first, last + 1) if usable_open(market.bench[i])), None)
    run = Run([], [], float(CAPITAL))
    if start is None:
        return run
    open_row = market.bench[start]
    assert open_row is not None
    unit = open_row.open * (1 + costs.slippage) * (1 + costs.commission)
    shares = math.floor(CAPITAL / unit)
    cash = CAPITAL - shares * unit
    for i in range(first, last + 1):
        close = last_close(market.bench, i) if i >= start else 0.0
        run.dates.append(market.sessions[i])
        run.equity.append(cash + shares * close if i >= start else float(CAPITAL))
    sell = last_close(market.bench, last) * (1 - costs.slippage - costs.commission - costs.tax)
    run.final = cash + shares * sell
    return run


def window(market: Market, split: str) -> tuple[int, int]:
    begin, end = SPLITS[split]
    indexes = [i for i, d in enumerate(market.sessions) if begin <= d <= end]
    if not indexes:
        raise ValueError(f"No sessions in split {split}")
    return indexes[0], indexes[-1]


def max_drawdown(equity: list[float]) -> float:
    peak, worst = 0.0, 0.0
    for value in equity:
        peak = max(peak, value)
        if peak:
            worst = min(worst, value / peak - 1)
    return worst


def yearly(run: Run) -> dict[str, float]:
    ends: dict[str, float] = {}
    for day, value in zip(run.dates, run.equity, strict=True):
        ends[day[:4]] = value
    if run.dates:
        ends[run.dates[-1][:4]] = run.final
    result, previous = {}, float(CAPITAL)
    for year, value in ends.items():
        result[year] = value / previous - 1
        previous = value
    return result


def turnover(run: Run) -> dict[str, float]:
    """Buy value per calendar year divided by the average equity of that year."""
    result = {}
    for year in sorted({d[:4] for d in run.dates}):
        values = [v for d, v in zip(run.dates, run.equity, strict=True) if d[:4] == year]
        bought = sum(v for d, v in run.buys if d[:4] == year)
        result[year] = bought / fmean(values)
    return result


def metrics(run: Run) -> dict[str, Any]:
    total = run.final / CAPITAL - 1
    first = date.fromisoformat(f"{run.dates[0][:4]}-{run.dates[0][4:6]}-{run.dates[0][6:]}")
    end = date.fromisoformat(f"{run.dates[-1][:4]}-{run.dates[-1][4:6]}-{run.dates[-1][6:]}")
    years = max((end - first).days, 1) / 365.25
    returns = [t.ret for t in run.trades]
    return {
        "first": run.dates[0],
        "last": run.dates[-1],
        "final": run.final,
        "total_return": total,
        "cagr": (run.final / CAPITAL) ** (1 / years) - 1 if run.final > 0 else -1.0,
        "max_drawdown": max_drawdown(run.equity),
        "trades": len(returns),
        "hit_rate": sum(r > 0 for r in returns) / len(returns) if returns else None,
        "avg_trade_return": fmean(returns) if returns else None,
        "open_positions_at_end": run.open_positions,
        "events": len(run.events),
        "yearly": yearly(run),
        "turnover": turnover(run),
    }


def rejects(strategy: dict[str, Any], bench: dict[str, Any], stress: dict[str, Any]) -> list[str]:
    reasons = []
    if strategy["total_return"] <= 0:
        reasons.append("after-cost total return is not above zero")
    if strategy["total_return"] < bench["total_return"]:
        reasons.append("after-cost total return is below KODEX 200 buy and hold")
    if stress["total_return"] <= 0 or stress["total_return"] < bench["total_return"]:
        reasons.append("fails the 0.30% slippage stress")
    return reasons


def read_json(path: Path) -> Any:
    with gzip.open(path, "rt") as stream:
        return json.load(stream)


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    with gzip.open(temporary, "wt") as stream:
        json.dump(value, stream, separators=(",", ":"))
    temporary.replace(path)


def load_market(root: Path, begin: str, end: str) -> Market:
    """Load cached daily files for sessions listed in the manifest between begin and end."""
    manifest = json.loads((root / "manifest.json").read_text())
    sessions = sorted(d for d in manifest["sessions"] if begin <= d <= end)
    index = {d: i for i, d in enumerate(sessions)}
    cap_at = FIELDS.index("cap")
    big: set[str] = set()
    listed = []
    for d in sessions:
        data = read_json(day_dir(root) / f"{d}.json.gz")
        listed.append(frozenset(data["tickers"]))
        big.update(t for t, values in data["rows"].items() if values[cap_at] >= MIN_CAP)
    rows: dict[str, list[Row | None]] = {t: [None] * len(sessions) for t in big}
    for d in sessions:
        for ticker, values in read_json(day_dir(root) / f"{d}.json.gz")["rows"].items():
            if ticker in rows:
                rows[ticker][index[d]] = Row(*values)
    bench: list[Row | None] = [None] * len(sessions)
    for d, values in read_json(root / "benchmark.json.gz").items():
        if d in index:
            bench[index[d]] = Row(*values)
    return Market(sessions, rows, listed, bench)


def run_split(
    market: Market, split: str, slippage: float, variant: str = "C1", delist_exit: bool = False
) -> dict[str, Any]:
    first, last = window(market, split)
    costs = Costs(slippage=slippage)
    strategy = simulate(market, first, last, costs, VARIANTS[variant], delist_exit)
    held = benchmark(market, first, last, costs)
    cash = Run(strategy.dates, [float(CAPITAL)] * len(strategy.dates), float(CAPITAL))
    return {
        "variant": variant,
        "delist_exit": delist_exit,
        "split": split,
        "slippage": slippage,
        "strategy": metrics(strategy),
        "benchmark": metrics(held),
        "cash": metrics(cash),
        "events": strategy.events,
        "trades": [t.__dict__ for t in strategy.trades],
    }


def download(
    root: Path,
    begin: str,
    end: str,
    stock: Any,
    sleep: Callable[[float], None] = time.sleep,
    pause: float = 1.0,
) -> dict[str, Any]:
    """Cache KODEX 200 and one file per KODEX 200 session, recording every failure."""
    manifest_path = root / "manifest.json"
    manifest: dict[str, Any] = (
        json.loads(manifest_path.read_text())
        if manifest_path.exists()
        else {"sessions": [], "failures": {}}
    )
    frame = stock.get_etf_ohlcv_by_date(begin, end, BENCHMARK)
    sleep(pause)
    bench = {
        stamp.strftime("%Y%m%d"): [
            float(r[OPEN]),
            float(r[HIGH]),
            float(r[LOW]),
            float(r[CLOSE]),
            float(r[VOLUME]),
            0.0,
            0.0,
            0.0,
        ]
        for stamp, r in frame.iterrows()
    }
    write_json(root / "benchmark.json.gz", bench)
    for day in sorted(d for d, v in bench.items() if v[4] > 0):
        if day in manifest["sessions"] or day in manifest["failures"]:
            continue
        try:
            data = fetch_day(stock, day, sleep, pause)
        except (KeyError, ValueError, OSError) as error:
            manifest["failures"][day] = f"{type(error).__name__}: {error}"
            manifest_path.write_text(json.dumps(manifest, indent=1))
            continue
        if not data["rows"]:
            manifest["failures"][day] = "empty"
        else:
            write_json(day_dir(root) / f"{day}.json.gz", data)
            manifest["sessions"].append(day)
        manifest_path.write_text(json.dumps(manifest, indent=1))
    return manifest


def fetch_day(stock: Any, day: str, sleep: Callable[[float], None], pause: float) -> dict[str, Any]:
    tickers: list[str] = []
    rows: dict[str, list[float]] = {}
    for market in MARKETS:
        listed = list(stock.get_market_ticker_list(day, market=market))
        sleep(pause)
        ohlcv = stock.get_market_ohlcv(day, market=market)
        sleep(pause)
        caps = stock.get_market_cap(day, market=market)
        sleep(pause)
        flows = []
        for investor in INVESTORS:
            frame = stock.get_market_net_purchases_of_equities(day, day, market, investor)
            flows.append(frame)
            sleep(pause)
        tickers.extend(listed)
        for ticker in listed:
            if ticker not in ohlcv.index:
                continue
            bar, cap = ohlcv.loc[ticker], caps.loc[ticker] if ticker in caps.index else None
            net = [float(f.loc[ticker, NET_VALUE]) if ticker in f.index else 0.0 for f in flows]
            rows[ticker] = [
                float(bar[OPEN]),
                float(bar[HIGH]),
                float(bar[LOW]),
                float(bar[CLOSE]),
                float(bar[VOLUME]),
                float(cap[CAP]) if cap is not None else 0.0,
                net[0],
                net[1],
            ]
    return {"tickers": tickers, "rows": rows}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    pull = sub.add_parser("download")
    pull.add_argument("--root", type=Path, required=True)
    pull.add_argument("--begin", required=True)
    pull.add_argument("--end", required=True)
    run = sub.add_parser("run")
    run.add_argument("--root", type=Path, required=True)
    run.add_argument("--split", choices=sorted(SPLITS), required=True)
    run.add_argument("--variant", choices=sorted(VARIANTS), default="C1")
    run.add_argument("--delist-exit", action="store_true")
    run.add_argument("--slippage", type=float, default=SLIPPAGE)
    run.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "download":
        stock = importlib.import_module("pykrx.stock")
        manifest = download(args.root, args.begin, args.end, stock)
        print(json.dumps({"sessions": len(manifest["sessions"]), "failures": manifest["failures"]}))
        return
    lock = args.root / f"holdout-{args.variant}.lock"
    if args.split == "holdout" and args.slippage == SLIPPAGE and lock.exists():
        raise SystemExit("The holdout run was already made at the base slippage")
    end = SPLITS[args.split][1]
    market = load_market(args.root, "20150101", end)
    result = run_split(market, args.split, args.slippage, args.variant, args.delist_exit)
    args.out.write_text(json.dumps(result, indent=1))
    if args.split == "holdout" and args.slippage == SLIPPAGE:
        lock.write_text(args.out.name)
    print(json.dumps(result["strategy"], indent=1))


if __name__ == "__main__":
    main()
