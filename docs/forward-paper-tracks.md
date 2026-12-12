# Forward paper tracks

User decision on 2026-12-09: run two forward paper tests. Paper only. No order path is used.
A pass never authorizes real orders. These rules are frozen before the first forward entry.

## Track 1: F1 forward tracking

- Code: [tools/f1_forward.py](../tools/f1_forward.py). Rules: W48 F1, unchanged, ranked by
  CUSIP with the SEC 13(f) list and FIGI fund exclusion, as in the W48 holdout.
- Start: the regular-session open of 2026-12-10. The first list is the 2026-09-30 period. Its
  rule date (2026-11-16) is before the start, so the first entry is a labelled late entry at
  the start open. Later lists trade on the first session after each 13F deadline.
- Source: EDGAR full-index 13F-HR and restatement 13F-HR/A filings dated on or before the
  deadline, read directly. The quarterly SEC data sets arrive too late for forward use.
  Filers with more than 1,000 table rows are not downloaded. This is a data-fetch bound, not a
  rule change; it was checked against the data-set filers for 2026-06-30 before the start.
- Prices: Toss adjusted daily bars. Each fill uses the observed open. Costs: 0.1% commission
  and 0.05% slippage per side.
- Benchmarks: SPY and QQQ bought at the same first open with the same costs. QQQ is new for this
  track and is registered here before the first entry.
- FX: KRW conversion in Seoul FX hours at a 0.05% spread (user report). Returns stay in USD.
  FX applies equally to the strategy and benchmarks and is shown separately.
- Reading: F1 has no proven edge unless it beats QQQ after costs. Report quarterly. Make no
  claim before several years of rebalances.

## Track 2: weekly 8-K selection (one frozen version)

- Code: [tools/filing_pick_forward.py](../tools/filing_pick_forward.py). The universe, slot
  count, prompt text and model ID in that file are the frozen version.
- Universe: 30 liquid US large caps listed in `UNIVERSE`. Up to 5 names. Capital 700 USD.
- Schedule: the first US trading day of each ISO week, inside the fractional window (regular
  open to one hour before close). The job checks Tuesday to Saturday at 00:30 KST.
- Source: EDGAR 8-K filings only, from each company's EDGAR feed. Plain 8-K documents and
  EX-99 exhibits in HTML or text. The window starts the day after the previous cutoff and ends
  the day before the decision. The first window is the previous 7 days.
- AI: `claude-sonnet-5-5` through the Claude CLI with no tools and a fixed system prompt. It is
  called only when new filings exist. Each prompt and answer is stored. Output is data.
  A new pick must have a filing in the input. A held name is kept unless its filing-based
  reason no longer applies. An invalid answer means no trade that week.
- Fills: Toss order book (market data only). Buys at the best ask, sells at the best bid, 0.1%
  commission per side. New names split the cash over the open slots. Kept names are not
  rebalanced.
- Benchmarks: SPY and QQQ bought at the first decision's ask with the same commission, marked at
  the bid.
- Pass: after 26 weekly decisions, the marked value is above both benchmarks. Fail: below either
  at that point, or -20% from the start at any weekly mark. No backtest: the model may know past
  outcomes. If it fails, close the track. A tuned second version needs a new user decision.

## Operation

- Runner: [tools/run_forward_tracks.sh](../tools/run_forward_tracks.sh), run by the launchd
  agent `com.nonpapfif.forward-tracks` from a fixed detached checkout under
  `state/runtime/forward-tracks-source`.
- F1 takes a quarterly filer snapshot only after the deadline date has passed in New York.
  The snapshot is cached.
- F1 waits and retries a price page after a Toss rate limit or cooldown. It waits until the
  retry time in the error, or 1, 2, 4 seconds and longer when none is given. All waits in one
  run stop at 600 seconds.
- F1 keeps the last saved price files when a download fails. A run with any failed price
  download reports `prices_incomplete` and no performance figures.
- F1 also reports `prices_incomplete` when SPY or QQQ lacks the first rebalance session or the
  last session, and when a download returns a shorter history than the saved file.
- F1 reports `delisting_unconfirmed` with the tickers when a `sold_delisted` event falls in the
  last 5 sessions. Missing recent bars can still arrive, so those figures can change.
- Track 2 stops at exactly -20%. A week with a held name that has no bid stores
  `stale_marks` and makes no pass, fail or stop decision.
- Data and logs: `~/Projects/finance/papertrade-lab/state/forward/` (ignored by Git).
  `filings/state.json` holds the track 2 book. `filings/weeks/<week>/` holds each prompt,
  answer and record. `f1/report.json` holds the track 1 report.
- SEC requests use `SEC_USER_AGENT`. Toss tokens are reused or issued by the market client.
