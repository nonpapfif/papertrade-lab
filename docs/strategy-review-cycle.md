# Paired strategy review

Run one dated paper comparison after reviewing a recorded loss. The command freezes the market
calendar, source tree, evidence hash, strategy settings, starting capital, and decision rule
before opening. It writes to a new output directory and leaves the original experiment records
available for replay.

| Market | Loss evidence | Incumbent and candidate |
| --- | --- | --- |
| KR | November 9 audited loss replay, `audited-snapshot-check.json` | Rebound with equal allocation. The candidate requires positive proceeds after entry and exit costs at the rebound target. |
| US | November 19 Day Trader comparison, `comparison.json` | Day Trader opening-range breakout with minimum reward/risk 1.0 versus 2.0. Both accounts use the same native target and scanner without research gating. |

Use the existing WebSocket environment and the market-data credentials. The US command also
uses the pinned Day Trader checkout and its existing Nasdaq and Yahoo premarket scanners.
Run the command before the specified market opens. It waits for the verified date and opening.
Keep the process and its checkout available through close.

```sh
python -m tools.strategy_review_cycle --market KR --day YYYY-MM-DD \
  --evidence /absolute/audited-snapshot-check.json --output /absolute/new-kr-experiment
python -m tools.strategy_review_cycle --market US --day YYYY-MM-DD \
  --evidence /absolute/comparison.json --source /absolute/day-trader-3d0f4ef \
  --output /absolute/new-us-experiment
```

Each new comparison uses two independent equally funded paper accounts. Account balances
and positions remain recorded in their own sessions. A later comparison is a separately
funded experiment with an explicit link to the prior decision.

`plan.json` records the setup. `decision.json` links the plan to the verified report and records
net results and the next action. The review reports the candidate's net result against starting equity, then its difference
from the incumbent in percentage points. It preserves the terminal marks in the account rows.

## Closing valuation

For a long-only account, a complete, eligible bid liquidation estimate supplies the point
return. When the account has no positions, its closing value is cash. A new report also records
a closing range at the observation cut.

- Low equals cash plus net proceeds from shares covered by remaining eligible bids. Unfilled
  shares contribute zero. KR walks the account's remaining bid levels in descending price.
- High assumes every share sells at the best displayed bid, even if its size has already been
  used. An empty or unusable bid contributes zero to low and leaves high unavailable. Stale or
  ineligible data still requires repair. Each position records the bid, shares matched and shares
  unfilled. Both ends include the normal sell-side costs, including KR sale tax and US fee minimums.
- These values describe the stated fill model. High assumes liquidity the account did not observe.
  It cannot establish achievable proceeds or bound the result of a corrected execution model.
  If fee rounding makes the bounds inconsistent, the report gives the reason and omits them.

US Day Trader has one displayed level. After a partial sale, its remaining quantity at any later
quote is uncertain. The remaining shares contribute zero to low and their net best-bid proceeds
to high. The existing US mark fields remain available for historical comparison. The decision uses
the range for this position. A position sold in several fills also makes the account's realized
cash uncertain. Its count is recorded once, including positions already closed. Candidate
profits in that case require human review. A modelled loss can still require revision. An
incumbent with this issue supplies no comparable value. Historical US reports without these
diagnostics cannot authorize a retest. US bid depletion across quotes remains unresolved.
Current US paper profits cannot qualify as strategy evidence.

## Decisions

| Eligible candidate evidence | Action |
| --- | --- |
| Incomplete or ineligible evidence, or no point and no recorded range | Repair evidence |
| No completed candidate round trip | Hold for human review |
| Point or upper return at or below zero | Revise |
| Lower return at or below zero with positive or unknown upper return | Hold for human review |
| Positive point or lower return, eligible fills and comparable incumbent | Retest the frozen pair on an unseen session |
| Positive result with uncertain fill eligibility or no comparable incumbent | Hold for human review |

A handoff can run only when both the saved terminal decision and the recomputed verdict
are `retest`. A disagreement records both verdicts and requires human review. The loader
checks the archived decision again before accepting an executable plan.

A comparable incumbent range yields a range for the gap. A missing incumbent valuation cannot
turn a known candidate loss into a repair. A single session cannot establish an edge or promote
a strategy.

## Linked comparisons

Use `--previous-decision /absolute/decision.json` only with the same market, capital and loss
evidence. Before opening the next session the CLI verifies the prior plan, resolves the canonical
terminal report within its run directory, checks its digest, and recomputes the decision with
the original runner exit and frozen profiles. A recorded host or container path is provenance.
A verified repair may continue only if the candidate's own complete eligible data does not
already establish a nonpositive net result. KR checks session completion, shared feed, starting
equity and candidate quote eligibility. US checks a closed observed session, starting capital
and candidate quote quality. Incomplete pairs can therefore still prove a candidate loss.

A missing or unverifiable report blocks the linked run. Review the earlier record before
explicitly starting a separate comparison with the original loss evidence. A fresh experiment
does not inherit or erase the earlier failure. The CLI cannot identify every deliberate fresh
rerun. No refusal starts one automatically.
