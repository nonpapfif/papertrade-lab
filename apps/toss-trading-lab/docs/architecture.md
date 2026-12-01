# Architecture and execution contract

The laboratory runs automated paper accounts for KR and US stocks. Its execution boundary
accepts an explicit, timestamped intent. The project has no real order adapter. A future live
adapter and broker-reconciled ledger need a separate contract for uncertain submissions, partial
fills, cancel/replace, buying power, session legality and restart reconciliation.

| Module | Responsibility |
| --- | --- |
| Market data | One client per Toss credential, shared across markets and accounts. Own request coalescing, response interpretation and provider rate limits. |
| Evidence | Optional public filings and news. Admit calls under the provider entitlement, separate publication from collection time, and return dated records. |
| Research | Run the pinned TradingAgents decision graph against captured data. Use no upstream vendor tools. Produce one typed rating and a bundle of reports per input. |
| Session | Own calendars, shared observations, candidate admission and the versioned selection-to-intent rule. Favor held and pending symbols when capacity is limited. |
| Paper | Match whole-share limit intents against displayed book depth. Each account owns its cash, positions, reservation and fill records. |
| Reporting | Persist research bundles independently from account commits. Single report index plus one report per analyst and status for missing sources. |
| Error audit | Best-effort background error-only records and bounded in-memory overflow counters. Account commits do not wait on the audit writer. |
| Benchmark | Replay recorded Toss books read-only, using real paper methods and a temporary ledger. Scope and coverage are reported with timing. |

External acceptance is by market and source. Market prices, orderbooks, calendars, and in-flight data
are shared. No analyst has separate Toss credentials. Normal feed events and heartbeats are not
audit events. The fill and reservation ledger is the durable economic record. It uses its own
transaction and can run independently of research and reports. A paper book reads quotes with
provider and local receipt timestamps; execution requires a quote after the decision and within
the configured freshness window. A duplicate timestamp does not make new depth. Separate paper
accounts each model independent hypothetical use of display depth.

Entry fairness and reproducibility require the discovery timestamp, completion timestamp, execution
clock and source identity. Archived books are evidence of observed display depth, not executable
broker fills. The recorded feed may omit updates. A research rating never gives permission to use
a later observation at an earlier time.

KR/US cash, sizing, fee assumptions and sessions are separate. The first baseline is ordinary
stocks and whole shares in both markets. Fees are explicit simulation parameters. A US fractional
amount buy and fractional quantity sell need their own model. Holiday and irregular sessions
follow the provider calendar. Deployment on a new account never imports an old balance as profit.

## Evidence and API limits

- [Toss REST](https://openapi.tossinvest.com/openapi-docs/latest/openapi.json) and
  [streaming](https://openapi.tossinvest.com/openapi-docs/latest/asyncapi.json).
  Toss documents per-client per-group rates and dynamic headers. Its REST overview lists
  STOCK_ALL 1/s, STOCK 5/s, MARKET_INFO 3/s, MARKET_DATA 15/s, MARKET_DATA_CHART 20/s.
  These are published defaults, not a measured throughput or a daily allowance. The response
  headers and cooldown govern execution. One client token is valid at a time; minting another
  invalidates the previous one. Supply a separate valid token or coordinate shared ownership.
- [SEC EDGAR](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) needs a
  descriptive User-Agent and CIK mapping; its published access policy sets a
  [10 requests/second ceiling](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data).
- [OpenDART](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DE001&apiId=AE00001) needs a key and
  corporation code mapping. Error 020 is the documented quota breach, generally at more than
  20,000 requests with account-specific variation. Configure the verified entitlement.
- [Alpha Vantage](https://www.alphavantage.co/support/api-key/) needs a key. Its standard free limit
  is 25 requests per day, with entitlement-dependent endpoint availability. Check the subscribed
  plan before raising the budget.
- [NAVER API HUB](https://api.ncloud-docs.com/docs/naver-api-hub-search-news) and community sentiment
  require separately verified access, coverage and storage terms. No provider key or access is
  inferred from the presence of a role. A missing source is marked in its report.

## Acceptance

1. Replace Toss with fixture or recorded data at the market data seam. One scenario reaches
   discovery, research, selection, submission, subsequent valid book, fill, and session report.
2. Duplicate overlapping requests collapse to shared I/O. An exhausted news quota or blocked
   research does not delay held position handling. Fault and timeout reports carry a specific
   reason without exporting credentials.
3. Compare receipt-to-book processing and fill-to-durable-commit separately from model latency.
   Compare baseline to concurrent research/report/audit load on the same feed. Report sample size,
   p50/p95/p99, worst backlog, omissions, and whether the test actually drove fills. A microbenchmark
   alone cannot certify a complete session, network capacity or end-to-end delay.
4. A process restart retains cash, reservations, position owner and executed quantities. Replay
   cannot apply a committed fill twice. A real KR and US market-day run remains a separate gate.

## Recorded benchmark

On the development Mac, the busiest available minute in each archived market was replayed at
twice the recorded arrival rate. Each case used a new temporary SQLite ledger. Synthetic
one-share buy intents exercised the fill path, using the recorded books.

| Market | Observed books | Expected and observed fills per case | Receipt-to-processed p99, baseline / failed audit | Maximum queue depth, baseline / failed audit |
| --- | ---: | ---: | ---: | ---: |
| KR | 7,561 | 6,892 | 7.95 / 7.60 ms | 13 / 14 |
| US | 533 | 502 | 4.69 / 4.62 ms | 4 / 4 |

Both cases kept the same fill counts. The fault scenario stalled the audit writer, then forced
its writes to fail. Its dropped and failed counters accounted for all submitted error events.
These measurements cover the local matching and ledger path at the recorded load. Live
provider latency, a full session, model latency, and large live subscription changes need
separate measurements.
