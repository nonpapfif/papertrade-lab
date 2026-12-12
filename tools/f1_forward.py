from __future__ import annotations

import argparse
import json
import re
import shutil
import time
import urllib.error
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from tools.us_13f_screen import (
    CAPITAL,
    DOLLAR_VALUES_FROM,
    MAX_FILER_POSITIONS,
    MIN_FILER_VALUE,
    NY,
    Costs,
    Edgar,
    Positions,
    Run,
    benchmark,
    cusip_targets,
    deadline,
    excluded_cusips,
    fetch_figi,
    fetch_prices,
    is_common_title,
    list_name,
    load_bars,
    load_mapping,
    metrics,
    quarter_end,
    read_json,
    simulate,
    stock_key,
    write_json,
)

SEC = "https://www.sec.gov/"
PRICE_WAIT_SECONDS = 600
DELISTING_CONFIRM_SESSIONS = 5
FIRST_PERIOD = date(2026, 9, 30)
BENCHMARKS = ("SPY", "QQQ")
MAX_TABLE_ENTRIES = 1000
FX_SPREAD = 0.0005


def local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def field(node: ET.Element, name: str) -> str:
    for item in node.iter():
        if local(item.tag) == name:
            return (item.text or "").strip()
    return ""


def form_index(text: str, forms: tuple[str, ...], last: date) -> list[tuple[str, str, date, str]]:
    rows = []
    for line in text.splitlines():
        line = line.strip()
        match = re.match(r"(\S+)\s+(.*?)\s+(\d+)\s+(\d{4}-\d{2}-\d{2})\s+(\S+)$", line)
        if match and match[1] in forms:
            filed = date.fromisoformat(match[4])
            if filed <= last:
                rows.append((match[1], match[3], filed, match[5]))
    return rows


def cover(xml: bytes) -> dict[str, str]:
    root = ET.fromstring(xml)
    return {
        "period": field(root, "periodOfReport"),
        "amendment": field(root, "amendmentType").upper(),
        "entries": field(root, "tableEntryTotal"),
        "value": field(root, "tableValueTotal"),
    }


def positions(xml: bytes, filed: date) -> tuple[Positions, dict[str, str]]:
    held: Positions = {}
    names: dict[str, str] = {}
    scale = 1.0 if filed >= DOLLAR_VALUES_FROM else 1000.0
    for row in ET.fromstring(xml).iter():
        if local(row.tag) != "infoTable":
            continue
        kind, put_call = field(row, "sshPrnamtType").upper(), field(row, "putCall")
        if kind != "SH" or put_call or not is_common_title(field(row, "titleOfClass")):
            continue
        try:
            value = float(field(row, "value"))
        except ValueError:
            continue
        cusip = field(row, "cusip").upper()
        held[cusip] = held.get(cusip, 0.0) + value * scale
        names.setdefault(cusip, field(row, "nameOfIssuer"))
    return held, names


def period_quarters(period: date) -> list[str]:
    last = deadline(period)
    result = []
    day = period + timedelta(days=1)
    while day <= last:
        result.append(f"{day.year}/QTR{(day.month - 1) // 3 + 1}")
        day = quarter_end(day.year, (day.month - 1) // 3 + 1) + timedelta(days=1)
    return result


def edgar_filers(period: date, edgar: Edgar, cache: Path) -> dict[str, Any]:
    last = deadline(period)
    cache.parent.mkdir(parents=True, exist_ok=True)
    seen = {}
    if cache.exists():
        seen = {r["path"]: r["info"] for r in map(json.loads, cache.read_text().splitlines())}
    chosen: dict[str, tuple[date, str, str, dict[str, str]]] = {}
    for quarter in period_quarters(period):
        text = edgar.get(f"{SEC}Archives/edgar/full-index/{quarter}/form.idx").decode("latin-1")
        for kind, cik, filed, path in form_index(text, ("13F-HR", "13F-HR/A"), last):
            folder = f"{SEC}Archives/edgar/data/{cik}/{Path(path).stem.replace('-', '')}/"
            if path in seen:
                info = seen[path]
            else:
                try:
                    info = cover(edgar.get(folder + "primary_doc.xml"))
                except urllib.error.HTTPError:
                    info = cover(embedded(edgar.get(SEC + "Archives/" + path), "edgarSubmission"))
                with cache.open("a") as stream:
                    stream.write(json.dumps({"path": path, "info": info}) + "\n")
            if info["period"] != period.strftime("%m-%d-%Y"):
                continue
            if kind == "13F-HR/A" and info["amendment"] != "RESTATEMENT":
                continue
            if cik not in chosen or (filed, path) > chosen[cik][:2]:
                chosen[cik] = (filed, path, folder, info)
    filers: dict[str, Positions] = {}
    names: dict[str, str] = {}
    for cik, (filed, path, _, info) in sorted(chosen.items()):
        value = float(info["value"] or 0) * (1.0 if filed >= DOLLAR_VALUES_FROM else 1000.0)
        if value < MIN_FILER_VALUE or int(info["entries"] or 0) > MAX_TABLE_ENTRIES:
            continue
        submission = edgar.get(SEC + "Archives/" + path)
        held, found = positions(embedded(submission, "informationTable"), filed)
        if sum(held.values()) >= MIN_FILER_VALUE and 0 < len(held) <= MAX_FILER_POSITIONS:
            filers[cik] = held
            names.update({c: n for c, n in found.items() if c in held})
    return {"period": period.isoformat(), "deadline": last.isoformat(), "filers": filers,
            "names": names}


def embedded(submission: bytes, root: str) -> bytes:
    for block in re.findall(rb"(?s)<XML>\s*(.*?)\s*</XML>", submission):
        if re.search(rb"<(?:\w+:)?" + root.encode() + rb"[\s>]", block[:2000]):
            return bytes(block)
    raise ValueError(f"No {root} document in the submission")


def sec_list(text: str) -> dict[str, str]:
    result = {}
    for line in text.splitlines():
        if len(line) > 40 and re.fullmatch(r"[0-9A-Z]{9}", line[:9]):
            result[line[:9]] = " ".join(f for f in (line[10:40].strip(), line[40:79].strip()) if f)
    return result


def plan_for(
    root: Path, mapping: dict[str, dict[str, str] | None], sessions: list[date], start: date
) -> list[tuple[date, list[str]]]:
    plan = []
    for path in sorted((root / "filers").glob("*.json.gz")):
        record = read_json(path)
        period = date.fromisoformat(record["period"])
        day = next((d for d in sessions if d > date.fromisoformat(record["deadline"])), None)
        if day is None:
            continue
        day = next((d for d in sessions if d >= max(day, start)), None)
        if day is None:
            continue
        official = read_json(root / "sec13f-lists" / (list_name(period) + ".json.gz"))
        cusips = {c for p in record["filers"].values() for c in p}
        top = cusip_targets(record["filers"], excluded_cusips(official, cusips, mapping))
        plan.append((day, [stock_key(mapping, c, day) for c, _, _ in top]))
    return sorted(plan)


def update(root: Path, settings_root: Path, start: date, seed: Path | None) -> dict[str, Any]:
    from papertrade.api import MarketClient
    from papertrade.core import Settings

    edgar = Edgar()
    for name in ("figi.json", "figi-extra.json"):
        if seed and not (root / name).exists() and (seed / name).exists():
            root.mkdir(parents=True, exist_ok=True)
            shutil.copy2(seed / name, root / name)
    period = FIRST_PERIOD
    today = datetime.now(NY).date()
    while deadline(period) < today:
        target = root / "filers" / f"{period.isoformat()}.json.gz"
        if not target.exists():
            write_json(target, edgar_filers(period, edgar, root / "covers" / f"{period}.jsonl"))
        listing = root / "sec13f-lists" / (list_name(period) + ".json.gz")
        if not listing.exists():
            url = f"{SEC}files/investment/13flist{list_name(period)}.txt"
            write_json(listing, sec_list(edgar.get(url).decode("latin-1")))
        quarter = (period.month - 1) // 3 + 1
        period = quarter_end(period.year + quarter // 4, quarter % 4 + 1)
    fetch_figi(root)
    mapping = load_mapping(root)
    (root / "prices-manifest.json").unlink(missing_ok=True)
    MarketClient(Settings.load(settings_root)).access_token()
    probe = sorted({*BENCHMARKS})
    floor = (start - timedelta(days=10)).isoformat()
    wait_until = time.monotonic() + PRICE_WAIT_SECONDS
    manifest = fetch_prices(root, settings_root, probe, floor, wait_until)
    if manifest["failed"]:
        return report(root, [], start, manifest["failed"])
    sessions = sorted(d for d in load_bars(root)["SPY"] if d >= start)
    plan = plan_for(root, mapping, sessions, start)
    tickers = sorted({t for _, names in plan for t in names if ":" not in t} - set(probe))
    manifest = fetch_prices(root, settings_root, tickers, floor, wait_until)
    return report(root, plan, start, manifest["failed"])


def report(
    root: Path, plan: list[tuple[date, list[str]]], start: date, failed: dict[str, str]
) -> dict[str, Any]:
    result: dict[str, Any] = {"start": start.isoformat(), "capital_usd": CAPITAL, "failed": failed}
    if failed:
        result["state"] = "prices_incomplete"
        return result
    bars = load_bars(root)
    sessions = sorted(d for d in bars["SPY"] if d >= start)
    if not plan:
        result["state"] = "waiting_for_first_list"
        return result
    last, costs = sessions[-1], Costs()
    gaps = {s: "missing first or last session bar" for s in BENCHMARKS
            if plan[0][0] not in bars[s] or last not in bars[s]}
    if gaps:
        result.update(state="prices_incomplete", failed=gaps)
        return result
    strategy: Run = simulate(plan, bars, sessions, last, costs)
    recent = set(sessions[-DELISTING_CONFIRM_SESSIONS:])
    pending = sorted({e["ticker"] for e in strategy.events
                      if e["kind"] == "sold_delisted" and e["date"] in recent})
    if pending:
        result["unconfirmed_delisting"] = pending
    result.update(
        state="delisting_unconfirmed" if pending else "tracking",
        last_mark=last.isoformat(),
        strategy=metrics(strategy),
        benchmarks={s: metrics(benchmark(bars, sessions, plan[0][0], last, costs, s))
                    for s in BENCHMARKS},
        fx={"spread": FX_SPREAD, "entry_cost_usd": round(CAPITAL * FX_SPREAD, 4),
            "note": "Same KRW conversion for strategy and benchmarks; excluded from USD returns"},
        fills=[
            {"date": d.isoformat(), "symbol": t, "observed_open": bars.get(t, {}).get(d, (None,))[0],
             "assumed_buy": "open * 1.0005 * 1.001", "assumed_sell": "open * 0.9995 * 0.999",
             "source": "Toss adjusted daily bar open", "execution": "regular-session open"}
            for d, names in plan for t in names
        ],
        unpriced_share=strategy.unpriced,
        events=[{**e, "date": e["date"].isoformat()} for e in strategy.events],
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--settings-root", type=Path, required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--seed", type=Path)
    parser.add_argument("--compare-period", type=date.fromisoformat)
    args = parser.parse_args()
    if args.compare_period:
        record = edgar_filers(
            args.compare_period, Edgar(),
            args.root / "covers" / f"{args.compare_period}.jsonl",
        )
        write_json(args.root / "compare" / f"{args.compare_period.isoformat()}.json.gz", record)
        print(json.dumps({"filers": len(record["filers"])}))
        return
    result = update(args.root, args.settings_root, args.start, args.seed)
    write_json(args.root / "report.json", result)
    print(json.dumps({k: result.get(k) for k in ("state", "last_mark", "strategy", "benchmarks")}))


if __name__ == "__main__":
    main()
