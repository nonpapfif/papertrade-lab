from __future__ import annotations

import argparse
import html
import json
import re
import subprocess
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from tools.paper_market import US
from tools.us_13f_screen import Edgar

SEC = "https://www.sec.gov/"
UNIVERSE = (
    "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "AVGO", "TSLA", "BRK.B", "JPM", "LLY", "V",
    "MA", "XOM", "UNH", "COST", "WMT", "JNJ", "PG", "HD", "ORCL", "NFLX", "BAC", "ABBV", "KO",
    "CVX", "MRK", "AMD", "CRM", "PEP",
)
SLOTS = 5
CAPITAL = 700.0
COMMISSION = 0.001
BENCHMARKS = ("SPY", "QQQ")
MODEL = "claude-sonnet-5-5"
WEEKS = 26
STOP = -0.20
SYSTEM = (
    "You select stocks for a paper-trading experiment from SEC 8-K filings only. "
    "Reply with one JSON object and nothing else."
)
RULES = """Rules:
- Universe: {universe}.
- Hold at most {slots} names. A new pick must be a company with a filing below.
- Keep each held name unless the filings below show that its holding reason no longer applies.
- Prefer filings that point to better business results or outlook over the next few months.
- Use only the filing text. Do not use stock prices or events after the filing dates.

Current holdings: {holdings}

Reply format:
{{"hold": [{{"symbol": "...", "reason": "one sentence citing the filing"}}],
 "dropped": [{{"symbol": "...", "why": "one sentence"}}]}}
List every current holding in either "hold" or "dropped".

Filings:
"""


def feed(text: str) -> list[tuple[str, date, str]]:
    rows = []
    for entry in re.findall(r"(?s)<entry>(.*?)</entry>", text):
        kind = re.search(r"<filing-type>([^<]+)", entry)
        filed = re.search(r"<filing-date>([^<]+)", entry)
        number = re.search(r"<accession-number>([^<]+)", entry)
        if kind and filed and number and kind[1].strip() == "8-K":
            rows.append((number[1].strip(), date.fromisoformat(filed[1].strip()), kind[1]))
    return rows


def plain(markup: str) -> str:
    markup = re.sub(r"(?is)<(ix:header|style|script)\b.*?</\1>", " ", markup)
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup)).split())


def filing_text(submission: str) -> tuple[str, str]:
    items = " ".join(re.findall(r"ITEM INFORMATION:\s*(.+)", submission))
    parts = []
    for document in re.findall(r"(?s)<DOCUMENT>(.*?)</DOCUMENT>", submission):
        kind = re.search(r"<TYPE>([^\n<]+)", document)
        name = re.search(r"<FILENAME>([^\n<]+)", document)
        if not kind or not (kind[1].strip() == "8-K" or kind[1].strip().startswith("EX-99")):
            continue
        if name and not name[1].strip().lower().endswith((".htm", ".html", ".txt")):
            continue
        body = re.search(r"(?s)<TEXT>(.*?)</TEXT>", document)
        parts.append(f"[{kind[1].strip()}] " + plain(body[1] if body else ""))
    return items, "\n".join(parts)


def collect(edgar: Edgar, first: date, last: date) -> list[dict[str, str]]:
    table = json.loads(edgar.get(SEC + "files/company_tickers.json"))
    by_ticker = {row["ticker"]: str(row["cik_str"]) for row in table.values()}
    filings = []
    for symbol in UNIVERSE:
        cik = by_ticker[symbol.replace(".", "-")]
        url = (f"{SEC}cgi-bin/browse-edgar?action=getcompany&CIK={cik}&type=8-K&dateb="
               "&owner=include&count=40&output=atom")
        for number, filed, _ in feed(edgar.get(url).decode("utf-8", "replace")):
            if not first <= filed <= last:
                continue
            path = f"edgar/data/{cik}/{number}.txt"
            items, body = filing_text(edgar.get(SEC + "Archives/" + path).decode("utf-8", "replace"))
            filings.append({"symbol": symbol, "filed": filed.isoformat(), "path": path,
                            "items": items, "text": body})
    return sorted(filings, key=lambda f: (f["filed"], f["symbol"]))


def prompt(holdings: dict[str, dict[str, Any]], filings: list[dict[str, str]]) -> str:
    held = [{"symbol": s, "reason": h["reason"], "since": h["since"]} for s, h in holdings.items()]
    head = RULES.format(universe=" ".join(UNIVERSE), slots=SLOTS,
                        holdings=json.dumps(held) if held else "none")
    blocks = [f"=== {f['symbol']} 8-K filed {f['filed']} items: {f['items']} ===\n{f['text']}"
              for f in filings]
    return head + "\n\n".join(blocks)


def ask(text: str, folder: Path) -> str:
    command = ["claude", "-p", "--model", MODEL, "--tools", "", "--no-session-persistence",
               "--strict-mcp-config", "--system-prompt", SYSTEM, "--output-format", "json"]
    done = subprocess.run(command, input=text, capture_output=True, text=True, cwd=folder,
                          timeout=1800, check=True)
    return str(json.loads(done.stdout)["result"])


def validate(
    answer: str, holdings: dict[str, Any], filed: set[str]
) -> dict[str, str] | str:
    try:
        data = json.loads(re.sub(r"^```(?:json)?\s*|\s*```$", "", answer.strip()))
        hold = {row["symbol"]: str(row["reason"]) for row in data["hold"]}
        dropped = {row["symbol"] for row in data.get("dropped", [])}
    except (ValueError, KeyError, TypeError) as error:
        return f"unreadable: {error}"
    if len(hold) != len(data["hold"]) or len(hold) > SLOTS:
        return "bad count"
    if any(s not in UNIVERSE for s in hold):
        return "outside universe"
    if any(s not in holdings and s not in filed for s in hold):
        return "new pick without a filing"
    if set(holdings) - set(hold) - dropped:
        return "holding not accounted for"
    return hold


def quote(client: Any, symbol: str) -> dict[str, Any]:
    book = client.book(symbol)
    asks = [float(r["price"]) for r in book.get("asks", []) if float(r["price"]) > 0]
    bids = [float(r["price"]) for r in book.get("bids", []) if float(r["price"]) > 0]
    return {"symbol": symbol, "ask": min(asks) if asks else None,
            "bid": max(bids) if bids else None, "book_time": book.get("timestamp"),
            "received": datetime.now(UTC).isoformat()}


def value(state: dict[str, Any], quotes: dict[str, dict[str, Any]]) -> float:
    total = state["cash"]
    for symbol, held in state["holdings"].items():
        bid = quotes[symbol]["bid"] or held["mark"]
        held["mark"] = bid
        total += held["shares"] * bid * (1 - COMMISSION)
    return float(total)


def trade(
    state: dict[str, Any], hold: dict[str, str], quotes: dict[str, dict[str, Any]], today: str
) -> list[dict[str, Any]]:
    fills = []
    for symbol in [s for s in state["holdings"] if s not in hold]:
        bid = quotes[symbol]["bid"]
        if bid is None:
            fills.append({"symbol": symbol, "side": "sell", "skipped": "no bid"})
            continue
        held = state["holdings"].pop(symbol)
        state["cash"] += held["shares"] * bid * (1 - COMMISSION)
        fills.append({"symbol": symbol, "side": "sell", "observed_bid": bid,
                      "shares": held["shares"], **quotes[symbol]})
    new = [s for s in hold if s not in state["holdings"]]
    open_slots = SLOTS - len(state["holdings"])
    for symbol in new:
        ask_price = quotes[symbol]["ask"]
        if ask_price is None or open_slots <= 0:
            fills.append({"symbol": symbol, "side": "buy", "skipped": "no ask or slot"})
            continue
        spend = state["cash"] / open_slots
        shares = spend / (ask_price * (1 + COMMISSION))
        state["cash"] -= spend
        state["holdings"][symbol] = {"shares": shares, "reason": hold[symbol], "since": today,
                                     "mark": ask_price}
        open_slots -= 1
        fills.append({"symbol": symbol, "side": "buy", "spend": spend, "shares": shares,
                      **quotes[symbol]})
    for symbol, reason in hold.items():
        if symbol in state["holdings"]:
            state["holdings"][symbol]["reason"] = reason
    return fills


def run(root: Path, settings_root: Path) -> str:
    from papertrade.api import MarketClient
    from papertrade.core import Settings

    path = root / "state.json"
    state = json.loads(path.read_text()) if path.exists() else None
    if state and state["status"] != "active":
        return f"closed: {state['status']}"
    now = datetime.now(UTC)
    today = US.trading_date(now)
    year, number, _ = date.fromisoformat(today).isocalendar()
    week = f"{year}-W{number:02d}"
    if state and state["weeks"] and state["weeks"][-1]["week"] == week:
        return "already decided this week"
    client = MarketClient(Settings.load(settings_root))
    try:
        start, end = US.session(client.calendar("US", today), today)
    except ValueError:
        return "market closed"
    if not start <= now <= end - timedelta(hours=1):
        return "outside the fractional window"
    first = date.fromisoformat(state["cutoff"]) + timedelta(days=1) if state else (
        date.fromisoformat(today) - timedelta(days=7))
    last = date.fromisoformat(today) - timedelta(days=1)
    folder = root / "weeks" / week
    folder.mkdir(parents=True, exist_ok=True)
    holdings = state["holdings"] if state else {}
    filings = collect(Edgar(), first, last)
    record: dict[str, Any] = {"week": week, "date": today, "filings_from": first.isoformat(),
                              "filings_to": last.isoformat(), "filings": len(filings)}
    hold: dict[str, str] | str = {s: h["reason"] for s, h in holdings.items()}
    if filings:
        text = prompt(holdings, filings)
        (folder / "prompt.txt").write_text(text)
        answer = ask(text, folder)
        (folder / "answer.txt").write_text(answer)
        hold = validate(answer, holdings, {f["symbol"] for f in filings})
        record["model"] = MODEL
    if isinstance(hold, str):
        record["invalid"] = hold
        hold = {s: h["reason"] for s, h in holdings.items()}
    symbols = sorted({*hold, *holdings, *BENCHMARKS})
    quotes = {s: quote(client, s) for s in symbols}
    if state is None:
        bench = {s: CAPITAL / (quotes[s]["ask"] * (1 + COMMISSION)) for s in BENCHMARKS}
        state = {"status": "active", "start": today, "cash": CAPITAL, "holdings": {},
                 "benchmarks": bench, "weeks": []}
    record["fills"] = trade(state, hold, quotes, today)
    stale = sorted(s for s in state["holdings"] if quotes[s]["bid"] is None)
    equity = value(state, quotes)
    marks = {s: state["benchmarks"][s] * quotes[s]["bid"] * (1 - COMMISSION) for s in BENCHMARKS}
    record.update(equity=equity, benchmarks=marks, quotes=quotes, stale_marks=stale)
    state["cutoff"] = last.isoformat()
    state["weeks"].append({k: v for k, v in record.items() if k != "quotes"})
    if stale:
        pass
    elif equity <= CAPITAL * (1 + STOP):
        state["status"] = "failed: stop loss"
    elif len(state["weeks"]) >= WEEKS:
        beat = all(equity > m for m in marks.values())
        state["status"] = "passed" if beat else "failed: below a benchmark"
    (folder / "record.json").write_text(json.dumps(record, indent=1))
    path.write_text(json.dumps(state, indent=1))
    return f"{week} equity {equity:.2f} spy {marks['SPY']:.2f} qqq {marks['QQQ']:.2f}"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--settings-root", type=Path, required=True)
    args = parser.parse_args()
    print(run(args.root, args.settings_root))


if __name__ == "__main__":
    main()
