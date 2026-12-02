# Finite asynchronous live integration validation

Run from the repository root with the optional WebSocket dependency:

```sh
uv run --no-project --with websockets==15.0.1 python -m tools.run_async_live_validation \
  --output state/validation/NEW_RUN/run --duration 1200 --capital 100
```

This starts a new isolated virtual account and terminates after the declared observation duration.
It never starts the legacy live bot or historical collector. Credentials must already be valid;
the cached-token client cannot issue or refresh tokens. Only market-data and stock-information
endpoints and market WebSocket topics are used. This default mode makes no AI calls.
See [constrained runtime profiles](constrained-runtime.md) for KR and US native-currency
operation, adaptive exploration, and scheduled recovery.

The runner requires a cached token valid through its planned cutoff plus five minutes, including
on restart. A retryable universe, stock-detail or US FX read increments its own
`rest_read_skips` count. The collector retains the last universe and FX observation, skips
unverified candidates and defers the affected read until eligible. A cycle without an initial
universe or FX observation waits for the next scan.

`chart_gaps.cycles` counts selected candidates per scan and chart failures by HTTP class or
local error code when no active account pair had a usable feature at the failure. The session
fraction divides these gaps by all candidate selections across scans. It is null before the
first selection. Protected-only symbols and chart failures with a usable prior feature do not
add to the numerator. Status and comparison reports use the same counters.

## Fixed-strategy comparison

Add `--candidate-policy` to run a candidate beside the existing `router` incumbent, using the
same live collector and two independent paper accounts:

```sh
uv run --no-project --with websockets==15.0.1 python -m tools.run_async_live_validation \
  --output state/validation/NEW_COMPARISON/run --duration 1200 --capital 100 \
  --candidate-policy trend
```

The shown policy is a usage example, not a validated recommendation. Supported candidates are
the existing `router`, `trend`, `breakout`, and `rebound` policies. Omitting the option keeps the
single-account path and its existing status shape. The comparison is descriptive; it does not
select, optimize, or automatically promote a strategy.

Before collector tasks start, `manifest.json` records both fixed configurations, equal starting
capital, matching fees/delay/allocation assumptions, and source hashes including execution
dependencies. Each accepted book and clock event has one common sequence/logical time.
Accounts use their own positions, pending requests and policy when counting candidates.
Comparison candidate features use the latest valid known book; shared subscription protection
is the union of both accounts' held and pending symbols. Accounts do not share cash or depth use.

In comparison mode, `status.json` adds a `comparison` section while `paper` still denotes the
incumbent. Intent/outcome log records identify the account. `comparison_observation` records
publication sequence, receipt/decision time and the common book-input digest.
Version 3 copies that observation's post-response or post-WebSocket-receive wall time to
`source_received_at` in the account submission and common hashed delivery. Recovery and loss
shadows reuse the journal event. Version 1 and 2 sessions require their original source.
Per-account delivery counts/hashes include accepted books and idle clock events. They detect
incomplete fanout; they are not a complete exact-live-replay trace format.

After recording files close, `comparison.json` saves both full summaries, configurations,
source/freeze checks, account input digests, interval, coverage/status information, and hashes
of the manifest, raw market recording and event log. Positions, fees, unrealized marks and
pending reservations remain visible without invented liquidation.
`complete` requires clean completion, present evidence, aligned inputs and unchanged source
and configuration. Interrupted/failed runs remain incomplete; missing book activity is reported
as inconclusive. `qualification=not_assessed` applies even when technical checks pass.
Start/end file hashes record source consistency; this runner does not load an immutable code
artifact or calibrate actual broker execution latency.

The new comparison path is covered by offline fixtures. A live comparison has not been run
as part of this implementation; a separate explicitly started campaign supplies that evidence.

## Operator-managed shared-feed slots

Use a new schedule output directory and add `--dynamic-slots --recover` to the finite scheduler.
The schedule fixes the market, source digest and observation window. Dynamic mode starts without
accounts. The scheduler's required capital argument does not create a slot. Each add command
sets the initial capital in the market's native currency for both accounts and supplies their
entry options. The incumbent stays fixed and the candidate has its own adaptive AI review.
Each slot starts on the shared feed at its admission point. Match the initial entry options
when comparing the effect of AI changes.

```sh
schedule_dir=state/validation/NEW_SHARED_FEED
python -m tools.slot_control --output "$schedule_dir" list
python -m tools.slot_control --output "$schedule_dir" add --command-id req-001 --slot-id small \
  --capital 100000 \
  --incumbent '{"policy":"trend","selection":"all","allocation":"equal"}' \
  --candidate '{"policy":"trend","selection":"all","allocation":"equal"}'
python -m tools.slot_control --output "$schedule_dir" stop --command-id req-002 --slot-id small
```

The examples use KRW 100,000 for a KR schedule. Run these commands after the worker starts.
Supported options are `trend` and `rebound` for `policy`, `all` and `active` for `selection`,
and `equal` and `priority` for `allocation`. Supply all three options per account.

Submitting a request records it in `slot-control.sqlite3`. The worker consumes requests in order
and records a disposition and evidence separately from the request. A null disposition means the
worker has yet to record its decision. `list` displays the latest slot snapshot and command history.
The same command ID and payload return the original request and any recorded result. A different
payload requires a new command ID. A stopped slot keeps its accumulated paper results and ID.
Use a new slot ID for a fresh comparison. Stopping cancels pending intents and releases
reservations. Held positions and their last observed marks stay in the frozen slot result.

The scheduler reuses the same command spool for a verified journal restart. Each worker attempt
uses its own output directory. The finite observation deadline still applies. Commands queued too
late to reach the worker remain visible with a null disposition. The CLI also allows `list` and
identical command retries after the schedule closes so the operator can retrieve recorded results.

## Selection and processing

Each REST sweep reads the active US universe in batches of 200. The first sweep establishes a
baseline. Subsequent sweeps rank absolute price changes between consecutive fresh observations.
A transient price-batch failure records a delay and honors the latest applicable retry time.
Missing, expired and non-finite retry times use a five-second wait, bounded by session cutoff.
Held quotes use the same market-data limiter. A shared cooldown can block both requests until
cutoff. The collector retries the failed batch first and refreshes every other batch before ranking.
KR price records retain individual receipt times. Their outer receipt time marks when the complete
sweep became available for selection. Adaptive account replay consumes committed account inputs.
KR and US status and comparison evidence report the delay count, elapsed wait, successful sweeps
with observations, and the last sweep outcome under `price_sweeps`. A normal cutoff after earlier
successful sweeps preserves coverage. A transient failure sets `replacement_pending` until the
whole replacement sweep finishes. Coverage is incomplete if that flag remains set at cutoff or
no sweep produced observations. Cancellation and failures retain their own outcome. Cancellation
at the session deadline is recorded as a cutoff.
Only verified active USD common shares priced within initial capital are considered. This is a
short-horizon integration hypothesis, not a validated profitability filter. Candidates refresh
every sweep, nominally once a minute; this intentionally exercises subscription replacement more
frequently than the baseline five-minute selection design.

One WebSocket connection monitors trade and book channels for up to 50 symbols, based on the
provider's 100-topic connection capacity. Held and pending symbols take priority over candidates.
All stream connections reject HTTP redirects. The receiver counts unknown frame types and records
the first occurrence without its payload. A server shutdown uses the disconnect backoff and
redeclares subscriptions. Revocation ends the run with a non-retryable authentication error.
A declaration carries a connection-independent request counter. Only its matching acknowledgement
can authorize data. A matching whole-declaration error restores the prior subscription. The
receiver waits for the next selection change before another attempt. Unidentified errors stop
the run. A protected symbol missing a channel after rejection ends the run with
`protected_subscription_rejected`. REST can recover stale held quotes, but it cannot establish
continuous exit monitoring or make a missed stream interval eligible for comparison.
Queued books and REST books can create an intent or holding while the receiver waits. Between
declarations it checks protection at loop entry and again before processing a received frame.

Session coverage requires a usable acknowledgement, authorized market traffic and no outstanding
coverage problem at cutoff. A first reconnect, disjoint replacement or empty desired selection
can end normally after earlier coverage. A recoverable opening failure, disconnect before a
usable acknowledgement, uncovered failed declaration, empty usable acknowledgement or expired
acknowledgement leaves coverage unresolved. A later usable acknowledgement clears it. The
acknowledgement expires strictly after 20 seconds, including when cancellation occurs at cutoff.
An HTTP handshake rejection keeps its existing fatal or cooldown disposition.

The November 12 KR frame was 85 bytes. Its SHA-256 was
`9fee915e221b08ede9710e7e9d6c4a50610ea73950d7f2b2ebe7eae70f4e714e`, matching the compact
`auth-revoked` example in Toss AsyncAPI 1.2.3. The source of the revocation is unknown. Recovery
requires a valid existing token supplied outside this process. The November 9 US cause remains
unconfirmed.

The unmonitored universe is observed by REST only. No claim of continuous whole-universe coverage
is made. Candidate candles, initial/resync books, and FX are fetched sequentially in worker threads
using one shared client and its rate controller. The WebSocket receive task keeps running during
these REST calls. No account mutation awaits REST or a future market observation.
A rate limit during a per-symbol candle or book request pauses REST until the client's retry
time or the observation deadline. Existing WebSocket subscriptions continue during the pause.
The failed request remains recorded; the sweep proceeds without filling in missing data.

A consumer preserves publication order and stamps the wall time when processing starts.
If that clock moves backwards, the runtime records both timestamps, holds account time steady,
and skips books and policy changes until wall time catches up. Replay uses the recorded decision
time and preserves the original provider timestamps.
Late REST snapshots cannot overwrite newer source timestamps. Feature receipt time is retained.
Queue and processing latency distributions are recorded globally and per symbol. The provisional
integration budget is queue-delay p95 below one second; this is not an exchange latency guarantee.

## Controlled faults and evidence

- The third sweep waits five seconds before requesting data. Book processing during this pause
  must continue for that check to pass.
- Halfway through the observation window, the client closes its own WebSocket, waits two seconds,
  reconnects, and redeclares the current desired subscriptions. An immediate REST sweep is requested.
- Network disconnects retry after the same backoff within the finite campaign. Authentication revocation stops the run with a sanitized failure. Provider faults are not induced.
- Every acknowledgement records the protected set. A missing protected subscription fails the check.

`status.json` contains runtime state, checks, account results, reservations, timing, and counters.
`events.jsonl` records selection, connection, intent, and outcome events. `market.jsonl.gz` preserves
accepted market frames, bounded diagnostics and REST prices, candles, metadata, FX, and books. `manifest.json` fixes source
hashes, selection assumptions, and the provider calendar. Missing activity or unexercised replacement
is inconclusive rather than a pass. Existing ledgers are untouched.

The end time is an observation deadline. The scheduler gives the worker 60 seconds to drain
after cutoff, then the job parent sends SIGTERM to its own child and escalates to SIGKILL if
the child has not exited after another 5 seconds. A forced stop or unverified exit leaves
the schedule incomplete and prevents another attempt. Open positions and reservations are
reported without invented liquidations. With durable recovery enabled, HTTP 429 or 503 at
WebSocket handshake follows the same journal and window checks as other recoverable API
failures. The scheduler honors a valid Retry-After and waits at least two seconds.
HTTP 401 and 403 remain terminal. Broker queue priority and multi-session generalization
remain unverified.


### Account times at a fixed close

Account clock advances and slot cancellations use the earlier of processing time and the
fixed end. The journal keeps the actual event time and sequence. An ordinary final marker
cancels remaining intents with `slot_stopped` and releases their reservations. A recurring
session close preserves pending intents. Books processed at or after the fixed end are
excluded. Runs without a fixed end retain their ordinary timing.

For version 2 worker evidence, a two-sided accepted mark contains `midpoint`. A held KR
position marked from a bids-only book contains `best_bid` instead. A valid observation can
have no mark. Capacity counts non-null marks. Historical evidence remains readable and
historical fills require the source that executed the session.

A malformed book rejected by the gateway publishes no account event. Its previous cached book
can still support marks until its own 60-second age limit. A later accepted book is required
to confirm an intent. The run counts REST invalid payloads and stream invalid responses
separately. Errors refused before account dispatch carry no new account mark or receipt.

In KR loss replay, decision ask and fill ask describe their own observations. A missing fill
ask makes the fill midpoint and quoted half-spread unavailable. A total that includes that
fill also has an unavailable spread and midpoint counterfactual. Bid execution, fees and
ledger reconciliation still use the observed bid. The diagnostic snapshot records ordered
confirmation touches as bid/ask pairs, with null for a missing ask. Historical results use
their executed source and retain their original schema.

### Fixed-end slot commands

For shared-slot campaigns the authenticated journal identity records the fixed end. After
sequence, command ID and payload validation, the worker compares the ordered processing time
with that end. At or after it, add (including continuation), branch, stop and park are recorded
as rejected with reason `session_ended`. Submission and queue times do not decide this result.
A backward processing-clock step retains the previous processing instant. Restore uses the
journaled processing instant and checks the disposition and checkpoints against the saved cut.
Retrying the same request returns its existing result. Historical sessions use their executed
source. A journal without a fixed-end contract, including a synthetic capacity workload, keeps
its original command handling.

A refused command leaves accounts and slots in place. Normal nonrecurring completion still
stops active slots at the final marker and caps account cancellation time at the end. Recurring
session close retains pending intents. Process shutdown and safety stops remain independent.

Startup validates each sealed predecessor before replaying it, including nested predecessors.
If a later predecessor is invalid, startup discards any earlier in-memory reconstruction and
reports failure. Source journals remain unchanged. A new current journal may have its normal
active header with zero events. It cannot serve as a completed predecessor. A permitted resume
rechecks the entire configured predecessor set.

Shared-slot subscription protection follows each active account's holdings and pending intents,
including buys with reserved cash. Readers see the last committed protection set while a cut is
in flight. Shared slots reject unknown ordered event kinds even when no slot is active.
Historical sessions use the source commit recorded for their run.
