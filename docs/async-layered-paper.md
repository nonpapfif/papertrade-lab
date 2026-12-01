# Asynchronous layered paper execution

`tools/async_layered_paper.py` separates decision-time intents from later quote confirmations.
The frozen recording runner uses this engine. It does not replace or start the legacy 59-policy
live service, and it has no broker order or account client.

## Data flow

A producer dispatches received market events in receipt order through `enqueue` or `submit`.
Each symbol has its own FIFO worker. No worker waits for a future quote: an intent remains in
`pending` until a later event arrives. A short shared account turn serializes immediate cash and
ledger mutations. It contains no network calls, sleeps, or future-confirmation waits.

The producer must keep synchronous REST calls outside these workers, for example with
`asyncio.to_thread`, as the existing stream validation collector does. Heavy CPU work is not
made parallel by asyncio and must not be placed inside the account turn.

An event contains an ID, symbol, receipt timestamp, observed book, available feature, eligibility,
entry-cadence flag, current candidate count, and observed FX with its receipt timestamp.
Inputs are copied on enqueue. Source times ahead of receipt, stale books, backward source updates,
and identical repeated book snapshots cannot execute. Changed books with the same source timestamp
arrive in delivery order and may update marks or decisions. Conflicting tracked liquidity still
cannot support a fill or bid estimate. An unusable latest book clears the usable observation.
A duplicate can carry a new feature, but cannot act as a new confirmation.

## Cash and execution

A buy request fixes integer quantity, initial ask limit, strategy ownership, and fee-inclusive
cash reservation using only observations available at the decision. Outstanding reservations
reduce spendable cash. Equal sizing divides currently unreserved cash by the supplied current
candidate count; priority sizing uses currently unreserved cash. Allocation follows receipt order,
not a future-ranked batch. A zero quantity does not become a pending request.

The first valid post-decision quote received after the configured delay evaluates the intent.
Existing fee, depth, tax, and partial-exit accounting is reused. The request limit and original
quantity are unchanged. An unfilled or partially filled remainder is released after that attempt.
Partial holdings retain their original strategy. The confirmation event cannot also create a new
request for the same symbol. Reusing released cash requires a new decision timestamp.

A missing confirmation expires after 30 seconds, preserving the earlier replay horizon. The live
producer must call `advance(receipt_time)` on its health timer even if no symbols update. `close`
drains queues and stops workers; it neither liquidates holdings nor pretends pending requests filled.
Pending reservations remain visible at recording end. Intent and outcome logs are included in results.

Layered summaries include `positions_as_of` and a `positions` mapping keyed by symbol ID.
Each remaining holding records its strategy, quantity, entry price, entry cost, remaining entry
fees, mark price and source time, mark age in seconds, market value, and unrealized P&L.
`entry_cost_usd` excludes fees. Fees are already expensed in account realized P&L;
`remaining_entry_fees_usd` is attribution evidence and must not be deducted again.
Position market values plus cash reconcile to mark equity. Position unrealized P&L sums to
account unrealized P&L. Partial sales report only the remaining quantity and entry cost.
A held position records its mark basis. Two-sided quotes use the midpoint. A fresh KR
bids-only quote uses the best bid. Without a usable bid, an existing mark keeps its source
time and ages. A mark alone cannot establish executable liquidation value.

## Validation

`tests/test_async_layered_paper.py` covers delayed-symbol independence, concurrent reservation,
future-book mutation, full-versus-truncated replay prefixes, missing confirmations, partial fills,
timeouts, duplicate/reconnected snapshots, FIFO ordering, invalid data, and partial-exit ownership.

The recording replay dispatches every observed book without looking ahead for a future confirmation.
Entry cadence is per symbol; confirmation and holding management continue between entry checks.
It preserves the existing 48 configurations and records the new execution source hash.
Old results are retained and are not directly interchangeable with the revised timing semantics.

This is an in-memory research engine. Durable crash recovery and dynamic whole-universe candidate
subscription remain separate integration work. Recorded-source replay does not measure live
production latency, actual broker queue position, or strategy generalization.

Additional adversarial coverage rejects features from another symbol or with nonfinite values before
queueing. Unexpected worker failures propagate to the corresponding caller without leaving an
unresolved acknowledgement. Cancelling an acknowledgement wait does not cancel or duplicate an
already accepted paper intent. Holding quote staleness uses elapsed seconds and the configured
quote-age threshold, including equivalent timestamps in different timezones. A fill time must represent the same timezone-aware instant as its execution frame.

### Receipt delay in recorded confirmations

Version 3 checks the same quote's local wall receipt against the intent's wall decision time.
A difference exactly equal to the configured delay passes. A smaller difference leaves the
intent pending until its normal expiry or another eligible quote. An otherwise valid early
book can still update marks and displayed liquidity. The source must be after the decision
and no later than receipt. Processing must be at or after receipt, within the quote age limit.

The stream stamps the frame after the WebSocket library returns it. Earlier arrival in the
library or operating system is unobservable. REST stamps the completed response before
dispatch. A gateway cache hit retains its original stamp and does not publish a new book.
Runtime carries that same stamp as `source_received_at` in account submissions and the
common delivery digest. The account event's `received_at` remains the processing time.
A direct synchronous producer using a single timestamp supplies the original receipt there.

This comparison measures the recorded host wall-clock difference. Forward and backward
steps remain possible, including across restart. A five-second forward step can pass the
one-second check even when less than a second passed in real time. Receipts of filtered
frames do not participate in execution. Queued transport deliveries can arrive out of
receipt order. Source ordering and processing-clock protections continue to apply.
These records alone cannot establish physical elapsed time or broker latency.

Version 2 used processing time in the live account path. Its queue wait could let a quote
received too early confirm an intent.

In the kr-1123 journal, candidate SELL sequence 412305 filled 42 shares. The quote arrived
0.999638 seconds after the decision and was processed after 1.000104 seconds. Two candidate
fills crossed the one-second threshold only by processing time: a three-share buy for
KRW 35,520 and this sale for KRW 83,034. Each account also had one affected unfilled
confirmation. The incumbent had no affected fills. All 1,338 incumbent and 754 candidate
recorded confirmation outcomes matched an intent and book. None of the matched fills had
a pre-decision receipt. A blocked confirmation can leave no outcome row. The journal also
contained 188 incumbent and 64 candidate expiries.

Those counts apply only to kr-1123. Deferring a fill could change later account state.
The recorded verdict remains revise. The recorded result does not establish compliance
with the documented receipt delay.

Stream replay reads the outer frame receipt from the recorded collector. The manifest must
identify a known revision of the historical `validate_toss_stream.py` collector. Its loop
stamped each message after WebSocket receive and JSON decoding. Fields inside provider data
cannot override that stamp. The recorded source hash identifies the collector claimed by the
manifest. It does not independently authenticate the recording or the host clock.
