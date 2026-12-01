# Paired strategy review

Finished KR sessions can still be reviewed. Paired starts and executable next plans are on
hold because the recorded wall-clock receipt delay does not prove elapsed time. The hold
applies to fresh starts, previous decisions and frozen plans. It requires a reviewed code
change to lift. Direct scheduler and campaign runs remain subject to separate live-session
approval. The installed Docker cutover job uses a different checkout.

| Market | Loss evidence | Incumbent and candidate |
| --- | --- | --- |
| KR | November 9 audited loss replay, `audited-snapshot-check.json` | Rebound with equal allocation. The candidate requires positive proceeds after entry and exit costs at the rebound target. |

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
  unfilled. Both ends include the normal sell-side costs, including KR sale tax.
- These values describe the stated fill model. High assumes liquidity the account did not observe.
  It cannot establish achievable proceeds or bound the result of a corrected execution model.
  If fee rounding makes the bounds inconsistent, the report gives the reason and omits them.

## Decisions

| Eligible candidate evidence | Action |
| --- | --- |
| Incomplete or ineligible evidence, or no point and no recorded range | Repair evidence |
| No completed candidate round trip | Hold for human review |
| Point or upper return at or below zero | Revise |
| Lower return at or below zero with positive or unknown upper return | Hold for human review |
| Positive point or lower return, eligible fills and comparable incumbent | Retest the frozen pair on an unseen session |
| Positive result with uncertain fill eligibility or no comparable incumbent | Hold for human review |

A finished review can still record `retest`. Its next plan records `hold_paired_sessions`
unless the opening has elapsed, in which case `hold_elapsed` takes precedence. A disagreement records both verdicts and requires human review. The loader
checks the archived decision again before accepting an executable plan.

A comparable incumbent range yields a range for the gap. A missing incumbent valuation cannot
turn a known candidate loss into a repair. A single session cannot establish an edge or promote
a strategy.

## Linked comparisons

The following checks describe linked comparisons behind the hold. They require the same market, capital and loss evidence. Before opening the next session the CLI verifies the prior plan, resolves the canonical
terminal report within its run directory, checks its digest, and recomputes the decision with
the original runner exit and frozen profiles. A recorded host or container path is provenance.
Both the saved and recomputed decisions must be retest. A repair blocks the linked comparison.
An incomplete pair can still establish a candidate loss when its own evidence is eligible.

A missing or unverifiable report blocks a linked comparison. No refusal starts a fresh run.

A KR verdict requires exactly one rebound-entry-cost slot. Its offset-aware start must
precede the frozen plan end. A lineage or continued_from field disqualifies it, including
null and empty values. The standard scheduler waits for the planned start before submitting
the initial add. The slot records its processing time and does not enforce a session opening.
The verdict imposes no lower bound. The terminal report time and its expected end do not
replace the frozen cut.

New handoffs archive the exact reviewed terminal JSON as prior-result.json. Loading an
executable plan requires its digest, the saved retest, a qualified linked review and a
retest recomputed from that result. The two accounts must agree on starting and closing
equity, estimated bid liquidation, open positions, closed trades, realized net proceeds,
eligibility, input digest and the decision-relevant closing-range values. Realized fill
details are checked against the sealed journal during review. The portable loader cannot
verify individual fills again. These consistency checks assume the linked evidence is
intact. Someone able to replace the entire linked set can replace its claims.

Older executable handoffs lack the result copy and are refused unchanged. Inspect them
with the commit that ran them. A recorded lifecycle phase is historical status. The
loader must authorize a plan before it can run.
