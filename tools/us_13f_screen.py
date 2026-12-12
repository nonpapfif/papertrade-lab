"""Run the registered W48 F1 13F consensus screen on locally cached SEC, OpenFIGI and Toss data."""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import itertools
import json
import os
import re
import time
import urllib.error
import urllib.request
import zipfile
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from statistics import fmean
from typing import Any
from zoneinfo import ZoneInfo

CAPITAL = 700.0
TARGET_STOCKS = 10
TOP_POSITIONS = 10
MIN_FILER_VALUE = 500_000_000.0
MAX_FILER_POSITIONS = 40
DEADLINE_DAYS = 45
COMMISSION = 0.001
SLIPPAGE = 0.0005
STRESS_SLIPPAGE = 0.002
DOLLAR_VALUES_FROM = date(2023, 1, 3)
SPLITS = {"design": (date(2014, 1, 1), date(2019, 12, 31)), "holdout": (date(2020, 1, 1), date.max)}
PRICE_FLOOR = "2013-06-01"
EDGAR_INTERVAL = 0.2
FIGI_URL = "https://api.openfigi.com/v3/mapping"
DATASET_PAGE = "https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets"
COMMON_TYPES = frozenset({"Common Stock", "REIT"})
NOT_COMMON_TITLE = re.compile(
    r"\b(PFD|PREF\w*|NOTE\w*|WARR\w*|WT\w*|RIGHTS?|UNITS?|BOND\w*|DEBT\w*|CONV\w*|ETF|ETN|FUND)\b"
)
NY = ZoneInfo("America/New_York")
Bars = dict[str, dict[date, tuple[float, float]]]
Positions = dict[str, float]


@dataclass
class Costs:
    commission: float = COMMISSION
    slippage: float = SLIPPAGE


@dataclass
class Run:
    dates: list[date]
    equity: list[float]
    final: float
    events: list[dict[str, Any]] = field(default_factory=list)
    buys: list[tuple[date, float]] = field(default_factory=list)
    marks: list[date] = field(default_factory=list)
    unpriced: dict[str, float] = field(default_factory=dict)


def quarter_end(year: int, quarter: int) -> date:
    month = quarter * 3
    return date(year, month, [31, 30, 30, 31][quarter - 1])


def presidents_day(year: int) -> date:
    first = date(year, 2, 1)
    return first + timedelta(days=(7 - first.weekday()) % 7 + 14)


def deadline(period: date, roll: bool = False) -> date:
    """Return quarter end plus 45 days. With roll, move off weekends and Presidents' Day."""
    day = period + timedelta(days=DEADLINE_DAYS)
    while roll and (day.weekday() >= 5 or day == presidents_day(day.year)):
        day += timedelta(days=1)
    return day


def rebalance_day(period: date, sessions: list[date]) -> date | None:
    """Return the first session after the 13F deadline for the quarter."""
    limit = deadline(period)
    return next((d for d in sessions if d > limit), None)


def periods_between(begin: date, end: date) -> list[date]:
    """Return quarter ends whose rebalance can fall in [begin, end]."""
    result = []
    for year in range(begin.year - 1, end.year + 1):
        for quarter in (1, 2, 3, 4):
            period = quarter_end(year, quarter)
            if begin - timedelta(days=5) <= deadline(period) <= end:
                result.append(period)
    return result


def parse_date(text: str) -> date:
    return datetime.strptime(text.strip(), "%d-%b-%Y").date()


def is_common_title(title: str) -> bool:
    return NOT_COMMON_TITLE.search(title.upper()) is None


def zip_links(html: str) -> list[tuple[str, date, date]]:
    """Return (url, first filing date, last filing date) for each 13F data set zip."""
    found = []
    pattern = r"href=\"([^\"]*?/(\d{2}[a-z]{3}\d{4})-(\d{2}[a-z]{3}\d{4})_form13f\.zip)\""
    for url, start, end in re.findall(pattern, html, re.IGNORECASE):
        stamp = (datetime.strptime(start, "%d%b%Y").date(), datetime.strptime(end, "%d%b%Y").date())
        found.append((url, *stamp))
    for url, year, quarter in re.findall(r"href=\"([^\"]*?/(\d{4})q([1-4])_form13f\.zip)\"", html):
        first = date(int(year), int(quarter) * 3 - 2, 1)
        found.append((url, first, quarter_end(int(year), int(quarter))))
    return sorted(set(found), key=lambda item: item[1])


def table(archive: zipfile.ZipFile, name: str) -> Any:
    members = [m for m in archive.namelist() if m == name or m.endswith("/" + name)]
    if len(members) != 1:
        raise ValueError(f"Expected one {name} in the archive, found {members}")
    handle = archive.open(members[0])
    reader = csv.DictReader(io.TextIOWrapper(handle, encoding="utf-8", newline=""), delimiter="\t")
    if reader.fieldnames is None:
        raise ValueError(f"{name} has no header")
    reader.fieldnames = [f.strip().upper() for f in reader.fieldnames]
    return reader


def require(row: dict[str, str], *names: str) -> None:
    missing = [n for n in names if n not in row]
    if missing:
        raise ValueError(f"Missing columns {missing}; have {sorted(row)}")


def parse_dataset(
    path: Path, wanted: dict[date, date], names: dict[str, str] | None = None
) -> dict[date, dict[str, Positions]]:
    """Return qualifying filers per period from one data set zip.

    wanted maps a period end to its filing deadline. Only 13F-HR filings and restatement
    13F-HR/A filings with a filing date on or before the deadline count. The latest such filing
    per filer and period wins. Positions are common-stock rows summed by CUSIP in USD.
    """
    chosen: dict[tuple[str, date], tuple[date, str]] = {}
    with zipfile.ZipFile(path) as archive:
        cover = {r["ACCESSION_NUMBER"]: r for r in table(archive, "COVERPAGE.tsv")}
        for sub in table(archive, "SUBMISSION.tsv"):
            require(
                sub, "ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT"
            )
            kind, period = sub["SUBMISSIONTYPE"].strip(), parse_date(sub["PERIODOFREPORT"])
            filed = parse_date(sub["FILING_DATE"])
            if period not in wanted or filed > wanted[period] or kind not in ("13F-HR", "13F-HR/A"):
                continue
            if kind == "13F-HR/A":
                cp = cover.get(sub["ACCESSION_NUMBER"], {})
                if cp.get("AMENDMENTTYPE", "").strip().upper() != "RESTATEMENT":
                    continue
            key = (sub["CIK"].strip(), period)
            candidate = (filed, sub["ACCESSION_NUMBER"])
            if key not in chosen or candidate > chosen[key]:
                chosen[key] = candidate
        owner = {acc: (cik, period) for (cik, period), (_, acc) in chosen.items()}
        filed_on = {acc: filed for (filed, acc) in chosen.values()}
        holdings: dict[str, Positions] = {acc: {} for acc in owner}
        for row in table(archive, "INFOTABLE.tsv"):
            acc = row["ACCESSION_NUMBER"]
            if acc not in holdings:
                continue
            require(row, "CUSIP", "VALUE", "SSHPRNAMTTYPE", "PUTCALL", "TITLEOFCLASS")
            if row["SSHPRNAMTTYPE"].strip().upper() != "SH" or row["PUTCALL"].strip():
                continue
            if not is_common_title(row["TITLEOFCLASS"]):
                continue
            try:
                value = float(row["VALUE"])
            except ValueError:
                continue
            scale = 1.0 if filed_on[acc] >= DOLLAR_VALUES_FROM else 1000.0
            cusip = row["CUSIP"].strip().upper()
            holdings[acc][cusip] = holdings[acc].get(cusip, 0.0) + value * scale
            if names is not None:
                names.setdefault(cusip, row.get("NAMEOFISSUER", "").strip())
    result: dict[date, dict[str, Positions]] = {p: {} for p in wanted}
    for acc, positions in holdings.items():
        cik, period = owner[acc]
        if sum(positions.values()) >= MIN_FILER_VALUE and 0 < len(positions) <= MAX_FILER_POSITIONS:
            result[period][cik] = positions
    return result


def map_cusips(
    cusips: list[str],
    post: Callable[[list[dict[str, str]]], list[dict[str, Any]]],
    batch: int = 10,
    sleep: Callable[[float], None] = time.sleep,
    pause: float = 2.6,
) -> dict[str, dict[str, str] | None]:
    """Map CUSIPs to ticker and security type through OpenFIGI. Only CUSIPs are sent."""
    result: dict[str, dict[str, str] | None] = {}
    for start in range(0, len(cusips), batch):
        part = cusips[start : start + batch]
        jobs = [{"idType": "ID_CUSIP", "idValue": c, "exchCode": "US"} for c in part]
        answers = post(jobs)
        if len(answers) != len(part):
            raise ValueError("OpenFIGI answer count does not match the request")
        for cusip, answer in zip(part, answers, strict=True):
            data = answer.get("data") or []
            first = data[0] if data else None
            result[cusip] = (
                {"ticker": first["ticker"], "type": first.get("securityType2", "")}
                if first and first.get("ticker")
                else None
            )
        sleep(pause)
    return result


FUND_TYPES = frozenset({"Mutual Fund", "ETP", "Closed-End Fund", "Open-End Fund"})
LIST_NOT_COMMON = re.compile(
    r"\b(ETF|ETN|FUND|FD|INDEX|IDX|PFD|PREF\w*|WARR\w*|WT\w*|RIGHTS?|UNITS?|NOTE\w*"
    r"|CONV\w*|BOND\w*|DEBT\w*|CALL|PUT)\b"
)


def list_name(period: date) -> str:
    return f"{period.year}q{(period.month - 1) // 3 + 1}"


def excluded_cusips(
    official: dict[str, str], cusips: set[str], mapping: dict[str, dict[str, str] | None]
) -> set[str]:
    """CUSIPs that are funds or non-common instruments by the SEC 13(f) list or FIGI type."""
    result = set()
    for cusip in cusips:
        entry = mapping.get(cusip)
        if (
            LIST_NOT_COMMON.search(official.get(cusip, "").upper())
            or entry is not None
            and entry["type"] in FUND_TYPES
        ):
            result.add(cusip)
    return result


def cusip_targets(filers: dict[str, Positions], excluded: set[str]) -> list[tuple[str, int, float]]:
    """Rank CUSIPs by the number of filers holding them in their top 10 non-excluded positions."""
    count: dict[str, int] = {}
    value: dict[str, float] = {}
    for positions in filers.values():
        items = [(c, v) for c, v in positions.items() if c not in excluded]
        for cusip, amount in sorted(items, key=lambda item: (-item[1], item[0]))[:TOP_POSITIONS]:
            count[cusip] = count.get(cusip, 0) + 1
            value[cusip] = value.get(cusip, 0.0) + amount
    ranked = sorted(count, key=lambda c: (-count[c], -value[c], c))
    return [(c, count[c], value[c]) for c in ranked[:TARGET_STOCKS]]


def stock_key(
    mapping: dict[str, dict[str, str] | None], cusip: str, day: date | None = None
) -> str:
    """Return the price key for a CUSIP. An entry with a valid-from date is unpriced before it."""
    entry = mapping.get(cusip)
    if entry is None or entry["type"] in FUND_TYPES:
        return "CUSIP:" + cusip
    if day is not None and "from" in entry and day < date.fromisoformat(entry["from"]):
        return "CUSIP:" + cusip
    return entry["ticker"].replace("/", ".")


def load_mapping(root: Path) -> dict[str, dict[str, str] | None]:
    mapping: dict[str, dict[str, str] | None] = read_json(root / "figi.json")
    extra = root / "figi-extra.json"
    if extra.exists():
        mapping.update({c: v for c, v in read_json(extra).items() if v})
    return mapping


def common_ticker(mapping: dict[str, dict[str, str] | None], cusip: str) -> str | None:
    entry = mapping.get(cusip)
    if entry is None or entry["type"] not in COMMON_TYPES:
        return None
    return entry["ticker"].replace("/", ".")


def targets(
    filers: dict[str, Positions], mapping: dict[str, dict[str, str] | None]
) -> list[tuple[str, int, float]]:
    """Rank stocks by the number of filers holding them in their top 10 mapped common stocks."""
    count: dict[str, int] = {}
    value: dict[str, float] = {}
    for positions in filers.values():
        per_filer: dict[str, float] = {}
        ranked = sorted(positions.items(), key=lambda item: (-item[1], item[0]))
        for cusip, amount in ranked:
            ticker = common_ticker(mapping, cusip)
            if ticker is not None:
                per_filer[ticker] = per_filer.get(ticker, 0.0) + amount
        top = sorted(per_filer.items(), key=lambda item: (-item[1], item[0]))[:TOP_POSITIONS]
        for ticker, amount in top:
            count[ticker] = count.get(ticker, 0) + 1
            value[ticker] = value.get(ticker, 0.0) + amount
    ranked_stocks = sorted(count, key=lambda t: (-count[t], -value[t], t))
    return [(t, count[t], value[t]) for t in ranked_stocks[:TARGET_STOCKS]]


def usable(bars: Bars, ticker: str, day: date) -> tuple[float, float] | None:
    return bars.get(ticker, {}).get(day)


def last_close(bars: Bars, ticker: str, day: date) -> float:
    series = bars.get(ticker, {})
    past = [d for d in series if d <= day]
    return series[max(past)][1] if past else 0.0


def gone(bars: Bars, ticker: str, day: date) -> bool:
    return not any(d >= day for d in bars.get(ticker, {}))


def simulate(
    plan: list[tuple[date, list[str]]], bars: Bars, sessions: list[date], last: date, costs: Costs
) -> Run:
    """Rebalance to equal weights at each planned open and mark every session close."""
    cash = CAPITAL
    shares: dict[str, float] = {}
    run = Run([], [], 0.0)
    plan_by_day = dict(plan)
    start = plan[0][0]
    sell_factor = (1 - costs.slippage) * (1 - costs.commission)
    for day in (d for d in sessions if start <= d <= last):
        if day in plan_by_day:
            cash = rebalance(day, plan_by_day[day], bars, shares, cash, run, costs)
            run.marks.append(day)
        else:
            for ticker in [t for t in shares if usable(bars, t, day) is None]:
                if gone(bars, ticker, day):
                    cash += shares.pop(ticker) * last_close(bars, ticker, day) * sell_factor
                    run.events.append({"kind": "sold_delisted", "ticker": ticker, "date": day})
        run.dates.append(day)
        run.equity.append(cash + sum(q * last_close(bars, t, day) for t, q in shares.items()))
    run.final = cash + sum(q * last_close(bars, t, last) * sell_factor for t, q in shares.items())
    return run


def rebalance(
    day: date,
    wanted: list[str],
    bars: Bars,
    shares: dict[str, float],
    cash: float,
    run: Run,
    costs: Costs,
) -> float:
    sell_factor = (1 - costs.slippage) * (1 - costs.commission)
    buy_factor = (1 + costs.slippage) * (1 + costs.commission)
    priced = [t for t in wanted if usable(bars, t, day) is not None]
    missing = [t for t in wanted if t not in priced]
    run.unpriced[day.isoformat()] = len(missing) / len(wanted) if wanted else 0.0
    for ticker in missing:
        run.events.append({"kind": "unpriced_target", "ticker": ticker, "date": day})
    for ticker in list(shares):
        bar = usable(bars, ticker, day)
        if ticker in priced:
            continue
        price = last_close(bars, ticker, day) if bar is None else bar[0]
        cash += shares.pop(ticker) * price * sell_factor
        run.events.append({"kind": "sold", "ticker": ticker, "date": day})
    if not wanted:
        return cash
    equity = cash + sum(q * (usable(bars, t, day) or (0.0, 0.0))[0] for t, q in shares.items())
    slot = equity / len(wanted)
    wants: dict[str, float] = {}
    for ticker in priced:
        bar = usable(bars, ticker, day)
        assert bar is not None
        delta = slot - shares.get(ticker, 0.0) * bar[0]
        if delta < 0:
            sold = -delta / bar[0]
            shares[ticker] = shares.get(ticker, 0.0) - sold
            cash += sold * bar[0] * sell_factor
        elif delta > 0:
            wants[ticker] = delta
    available = cash - slot * len(missing)
    need = sum(wants.values())
    scale = min(1.0, available / need) if need > 0 else 0.0
    for ticker, delta in wants.items():
        bar = usable(bars, ticker, day)
        assert bar is not None
        spend = delta * scale
        shares[ticker] = shares.get(ticker, 0.0) + spend / (bar[0] * buy_factor)
        cash -= spend
        run.buys.append((day, spend))
    return cash


def benchmark(
    bars: Bars, sessions: list[date], first: date, last: date, costs: Costs, symbol: str = "SPY"
) -> Run:
    days = [d for d in sessions if first <= d <= last and d in bars[symbol]]
    unit = bars[symbol][days[0]][0] * (1 + costs.slippage) * (1 + costs.commission)
    held = CAPITAL / unit
    run = Run(days, [held * bars[symbol][d][1] for d in days], 0.0)
    run.final = held * bars[symbol][days[-1]][1] * (1 - costs.slippage) * (1 - costs.commission)
    return run


def period_returns(run: Run) -> list[float]:
    marks = set(run.marks)
    values = [v for d, v in zip(run.dates, run.equity, strict=True) if d in marks]
    values.append(run.final)
    return [b / a - 1 for a, b in itertools.pairwise(values)]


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
        ends[str(day.year)] = value
    ends[str(run.dates[-1].year)] = run.final
    result, previous = {}, CAPITAL
    for year, value in ends.items():
        result[year] = value / previous - 1
        previous = value
    return result


def turnover(run: Run) -> dict[str, float]:
    result = {}
    for year in sorted({d.year for d in run.dates}):
        values = [v for d, v in zip(run.dates, run.equity, strict=True) if d.year == year]
        result[str(year)] = sum(v for d, v in run.buys if d.year == year) / fmean(values)
    return result


def metrics(run: Run) -> dict[str, Any]:
    years = max((run.dates[-1] - run.dates[0]).days, 1) / 365.25
    periods = period_returns(run) if run.marks else []
    return {
        "first": run.dates[0].isoformat(),
        "last": run.dates[-1].isoformat(),
        "final": run.final,
        "total_return": run.final / CAPITAL - 1,
        "cagr": (run.final / CAPITAL) ** (1 / years) - 1 if run.final > 0 else -1.0,
        "max_drawdown": max_drawdown(run.equity),
        "turnover": turnover(run),
        "quarters": len(periods),
        "hit_rate": sum(r > 0 for r in periods) / len(periods) if periods else None,
        "yearly": yearly(run),
        "events": len(run.events),
    }


def rejects(
    strategy: dict[str, Any],
    bench: dict[str, Any],
    stress: dict[str, Any],
    unpriced: dict[str, float],
) -> list[str]:
    reasons = []
    if strategy["total_return"] <= 0:
        reasons.append("after-cost total return is not above zero")
    if strategy["total_return"] < bench["total_return"]:
        reasons.append("after-cost total return is below SPY buy and hold")
    if stress["total_return"] <= 0 or stress["total_return"] < bench["total_return"]:
        reasons.append("fails the 0.20% slippage stress")
    if any(share > 0.10 for share in unpriced.values()):
        reasons.append("inconclusive: unpriced target weight above 10% in a quarter")
    return reasons


def read_json(path: Path) -> Any:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt") as stream:
        return json.load(stream)


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(temporary, "wt") as stream:
        json.dump(value, stream, separators=(",", ":"))
    temporary.replace(path)


def load_bars(root: Path) -> Bars:
    bars: Bars = {}
    for path in sorted((root / "prices").glob("*.json.gz")):
        rows = read_json(path)
        bars[path.name.removesuffix(".json.gz")] = {
            date.fromisoformat(d): (o, c) for d, o, c in rows
        }
    return bars


def filers_dir(root: Path, roll: bool) -> Path:
    return root / ("filers-roll" if roll else "filers")


def build_plan(
    root: Path,
    mapping: dict[str, dict[str, str] | None],
    sessions: list[date],
    split: str,
    roll: bool = False,
    rank: str = "ticker",
) -> list[tuple[date, list[str]]]:
    begin, end = SPLITS[split]
    plan = []
    for path in sorted(filers_dir(root, roll).glob("*.json.gz")):
        record = read_json(path)
        period = date.fromisoformat(record["period"])
        limit = date.fromisoformat(record["deadline"])
        if not record["filers"]:
            continue
        day = next((d for d in sessions if d > limit), None)
        if day is None or not begin <= day <= end:
            continue
        if rank == "cusip":
            official = read_json(root / "sec13f-lists" / (list_name(period) + ".json.gz"))
            cusips = {c for p in record["filers"].values() for c in p}
            skip = excluded_cusips(official, cusips, mapping)
            top = cusip_targets(record["filers"], skip)
            plan.append((day, [stock_key(mapping, c, day) for c, _, _ in top]))
            continue
        chosen = targets(record["filers"], mapping)
        plan.append((day, [t for t, _, _ in chosen]))
    return sorted(plan)


def run_split(
    root: Path, split: str, slippage: float, roll: bool = False, rank: str = "ticker"
) -> dict[str, Any]:
    bars = load_bars(root)
    mapping = load_mapping(root)
    sessions = sorted(bars["SPY"])
    plan = build_plan(root, mapping, sessions, split, roll, rank)
    last = min(SPLITS[split][1], sessions[-1])
    costs = Costs(slippage=slippage)
    strategy = simulate(plan, bars, sessions, last, costs)
    held = benchmark(bars, sessions, plan[0][0], last, costs)
    cash = Run(strategy.dates, [CAPITAL] * len(strategy.dates), CAPITAL)
    return {
        "split": split,
        "slippage": slippage,
        "roll_deadline": roll,
        "rank": rank,
        "strategy": metrics(strategy),
        "benchmark": metrics(held),
        "cash": metrics(cash),
        "unpriced_share": strategy.unpriced,
        "plan": [(d.isoformat(), t) for d, t in plan],
        "events": [{**e, "date": e["date"].isoformat()} for e in strategy.events],
    }


class Edgar:
    """Rate-limited SEC fetcher. The User-Agent comes only from SEC_USER_AGENT."""

    def __init__(self, sleep: Callable[[float], None] = time.sleep) -> None:
        agent = os.environ.get("SEC_USER_AGENT", "").strip()
        if not agent:
            raise SystemExit("SEC_USER_AGENT is not set")
        self.agent = agent
        self.sleep = sleep
        self.last = 0.0

    def get(self, url: str) -> bytes:
        if not url.startswith("https://www.sec.gov/"):
            raise ValueError("Only www.sec.gov URLs are allowed")
        wait = EDGAR_INTERVAL - (time.monotonic() - self.last)
        if wait > 0:
            self.sleep(wait)
        self.last = time.monotonic()
        request = urllib.request.Request(url, headers={"User-Agent": self.agent})
        for attempt in range(4):
            try:
                with urllib.request.urlopen(request, timeout=120) as response:
                    return bytes(response.read())
            except urllib.error.HTTPError as error:
                if error.code < 500 or attempt == 3:
                    raise
                self.sleep(10.0 * (attempt + 1))
        raise RuntimeError("unreachable")


def figi_post(jobs: list[dict[str, str]]) -> list[dict[str, Any]]:
    headers = {"Content-Type": "application/json"}
    key = os.environ.get("OPENFIGI_API_KEY", "").strip()
    if key:
        headers["X-OPENFIGI-APIKEY"] = key
    body = json.dumps(jobs).encode()
    for attempt in range(6):
        request = urllib.request.Request(FIGI_URL, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                answers = json.load(response)
            if not isinstance(answers, list):
                raise TypeError("Unexpected OpenFIGI answer")
            return answers
        except urllib.error.HTTPError as error:
            if error.code != 429 or attempt == 5:
                raise
            time.sleep(float(error.headers.get("Retry-After", "10")) + 1)
    raise RuntimeError("unreachable")


def fetch_filers(
    root: Path, begin: date, end: date, edgar: Edgar, roll: bool = False
) -> dict[str, Any]:
    """Download the data sets that cover the filing windows and cache qualifying filers."""
    periods = periods_between(begin, end)
    wanted = {p: deadline(p, roll) for p in periods}
    html = edgar.get(DATASET_PAGE).decode("utf-8", "replace")
    links = zip_links(html)
    manifest: dict[str, Any] = {"zips": {}, "periods": {}}
    result: dict[date, dict[str, Positions]] = {p: {} for p in periods}
    names: dict[str, str] = {}
    for url, first, final in links:
        if not any(first <= wanted[p] and final > p for p in periods):
            continue
        path = root / "zips" / Path(url).name
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            absolute = url if url.startswith("http") else "https://www.sec.gov" + url
            path.write_bytes(edgar.get(absolute))
        manifest["zips"][path.name] = path.stat().st_size
        for period, filers in parse_dataset(path, wanted, names).items():
            result[period].update(filers)
    for period, filers in result.items():
        write_json(
            filers_dir(root, roll) / f"{period.isoformat()}.json.gz",
            {
                "period": period.isoformat(),
                "deadline": wanted[period].isoformat(),
                "filers": filers,
                "names": {c: names.get(c, "") for p in filers.values() for c in p},
            },
        )
        manifest["periods"][period.isoformat()] = len(filers)
    write_json(root / ("filers-roll-manifest.json" if roll else "filers-manifest.json"), manifest)
    return manifest


def fetch_figi(root: Path) -> dict[str, Any]:
    path = root / "figi.json"
    mapping: dict[str, dict[str, str] | None] = read_json(path) if path.exists() else {}
    seen: set[str] = set()
    for path_ in [*(root / "filers").glob("*.json.gz"), *(root / "filers-roll").glob("*.json.gz")]:
        for positions in read_json(path_)["filers"].values():
            seen.update(positions)
    wanted = sorted(seen - set(mapping))
    batch = 100 if os.environ.get("OPENFIGI_API_KEY") else 10
    pause = 0.3 if os.environ.get("OPENFIGI_API_KEY") else 2.6
    for start in range(0, len(wanted), 500):
        mapping.update(map_cusips(wanted[start : start + 500], figi_post, batch, time.sleep, pause))
        write_json(path, mapping)
    mapped = sum(1 for v in mapping.values() if v)
    common = sum(1 for v in mapping.values() if v and v["type"] in COMMON_TYPES)
    return {"cusips": len(mapping), "mapped": mapped, "common": common}


def fetch_prices(
    root: Path,
    settings_root: Path,
    tickers: list[str],
    floor: str = PRICE_FLOOR,
    deadline: float | None = None,
) -> dict[str, Any]:
    from papertrade.api import ApiError
    from papertrade.core import SafetyError, Settings
    from tools.download_client import DownloadAuthError, DownloadClient

    client = DownloadClient(Settings.load(settings_root))
    manifest_path = root / "prices-manifest.json"
    manifest = read_json(manifest_path) if manifest_path.exists() else {"done": [], "failed": {}}
    for ticker in tickers:
        if ticker in manifest["done"] or ticker in manifest["failed"]:
            continue
        rows: dict[str, tuple[float, float]] = {}
        before = datetime.now(NY).replace(microsecond=0).isoformat()
        tries = 0
        try:
            while before:
                try:
                    page = client.daily(ticker, before, adjusted=True)
                except ApiError as error:
                    limited = error.status == 429 or error.code == "cooldown"
                    pause = (error.retry_at - time.time()) if error.retry_at else 2.0**tries
                    pause = max(pause, 1.0)
                    if not limited or deadline is None or time.monotonic() + pause > deadline:
                        raise
                    tries += 1
                    time.sleep(pause)
                    continue
                tries = 0
                for row in page["candles"]:
                    day = datetime.fromisoformat(row["timestamp"]).astimezone(NY).date()
                    rows[day.isoformat()] = (float(row["openPrice"]), float(row["closePrice"]))
                oldest = min(rows) if rows else ""
                before = "" if oldest and oldest < floor else page.get("nextBefore") or ""
                time.sleep(0.3)
        except DownloadAuthError:
            raise
        except (ApiError, SafetyError) as error:
            manifest["failed"][ticker] = (
                type(error).__name__ + " " + str(getattr(error, "code", ""))
            )
        else:
            path = root / "prices" / f"{ticker}.json.gz"
            saved = read_json(path)[0][0] if path.exists() else None
            if not rows:
                manifest["failed"][ticker] = "empty"
            elif saved and min(rows) > max(floor, saved):
                manifest["failed"][ticker] = "shorter history than saved"
            else:
                write_json(path, [[d, o, c] for d, (o, c) in sorted(rows.items())])
                manifest["done"].append(ticker)
        write_json(manifest_path, manifest)
    return manifest


def needed_tickers(root: Path, begin: date, end: date, rank: str = "ticker") -> list[str]:
    mapping = load_mapping(root)
    tickers = {"SPY"}
    for path in [*(root / "filers").glob("*.json.gz"), *(root / "filers-roll").glob("*.json.gz")]:
        record = read_json(path)
        if record["filers"] and begin <= date.fromisoformat(record["period"]) <= end:
            period = date.fromisoformat(record["period"])
            if rank == "cusip":
                official = read_json(root / "sec13f-lists" / (list_name(period) + ".json.gz"))
                cusips = {c for p in record["filers"].values() for c in p}
                top = cusip_targets(record["filers"], excluded_cusips(official, cusips, mapping))
                tickers.update(
                    k for k in (stock_key(mapping, c) for c, _, _ in top) if ":" not in k
                )
            else:
                tickers.update(t for t, _, _ in targets(record["filers"], mapping))
    return sorted(tickers)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("edgar", "figi", "prices"):
        step = sub.add_parser(name)
        step.add_argument("--root", type=Path, required=True)
        if name == "prices":
            step.add_argument("--settings-root", type=Path, required=True)
            step.add_argument("--rank", choices=("ticker", "cusip"), default="ticker")
        if name != "figi":
            step.add_argument("--split", choices=sorted(SPLITS), default="design")
        if name == "edgar":
            step.add_argument("--roll-deadline", action="store_true")
    run = sub.add_parser("run")
    run.add_argument("--root", type=Path, required=True)
    run.add_argument("--split", choices=sorted(SPLITS), required=True)
    run.add_argument("--roll-deadline", action="store_true")
    run.add_argument("--rank", choices=("ticker", "cusip"), default="ticker")
    run.add_argument("--slippage", type=float, default=SLIPPAGE)
    run.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "figi":
        print(json.dumps(fetch_figi(args.root)))
        return
    if args.command in ("edgar", "prices"):
        begin, end = SPLITS[args.split]
        end = min(end, date.today())
        if args.command == "edgar":
            print(
                json.dumps(
                    fetch_filers(args.root, begin, end, Edgar(), args.roll_deadline)["periods"]
                )
            )
        else:
            tickers = needed_tickers(args.root, *periods_span(begin, end), args.rank)
            done = fetch_prices(args.root, args.settings_root, tickers)
            print(json.dumps({"done": len(done["done"]), "failed": done["failed"]}))
        return
    lock = args.root / ("holdout-roll.lock" if args.roll_deadline else "holdout.lock")
    if args.split == "holdout" and args.slippage == SLIPPAGE and lock.exists():
        raise SystemExit("The holdout run was already made at the base slippage")
    result = run_split(args.root, args.split, args.slippage, args.roll_deadline, args.rank)
    args.out.write_text(json.dumps(result, indent=1))
    if args.split == "holdout" and args.slippage == SLIPPAGE:
        lock.write_text(args.out.name)
    print(json.dumps(result["strategy"], indent=1))


def periods_span(begin: date, end: date) -> tuple[date, date]:
    periods = periods_between(begin, end)
    return min(periods), max(periods)


if __name__ == "__main__":
    main()
