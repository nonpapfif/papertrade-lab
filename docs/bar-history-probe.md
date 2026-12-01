# Approval-gated bar-history probe

From the checkout, print the plan without credentials, output files or network activity:

```sh
python3.12 -B -m tools.probe_bar_history --as-of 2026-12-02T00:00:00Z
```

Without an explicit reference instant the plan uses the current UTC date at midnight. Pin the
instant when submitting the plan for review. Before execution, cleanup must finish, the
operator must confirm an exclusive request window, the user must settle the expired-token
procedure, and the coordinator must approve the exact plan hash and source commit. A new
absolute directory under a private, user-owned parent is required. Each attempt needs new
approval. There is no authentication recovery or restart. This probe does not resume October's
retired collection or authorize a larger collection.

Before starting Python for an approved run, set `PYTHONPYCACHEPREFIX` to a newly created,
empty, owner-only directory (mode 0700) outside both the checkout and the output directory.
Set `PYTHONDONTWRITEBYTECODE=1` in the same environment. The prefix redirects bytecode lookups
away from the repository's normal `__pycache__` directories. The second setting prevents writes.

## Fixed requests

KR uses 005930/KRW/KOSPI and US uses AAPL/USD/NASDAQ. The saved October 30 listing snapshot
places those symbols in those exchange groups. Identity describes only the current response.
For each market, in order:

1. GET stocks with the one fixed symbol.
2. GET the calendar for the reference instant's market-local date and the documented minute
   history start (KR 2022-11-23, US 2021-12-01). The November 4 saved FAQ gives those start
   dates; it does not guarantee an individual symbol's history.
3. From the first calendar, select the latest completed day from today and previousBusinessDay.
   Use its last session end for the minute page and its local midnight for the daily page. Follow
   each with one page using the unchanged nextBefore. A missing continuation leaves the probe
   incomplete. The tool never picks a replacement date or symbol.
4. Request one minute page before the documented trading date (KR previous day 23:59:59 KST,
   US previous day 19:59:59 New York time). Then request one at the last session end of the start
   day, or of nextBusinessDay when the start day has no session. Missing calendar evidence leaves
   the boundary unresolved.
5. Request daily pages at local midnight on 2000-01-01 and 1990-01-01. These are inclusive
   civil-time upper bounds, with no assertion that either was a trading session.

All candle requests explicitly use 200 rows and adjusted=false. Old data may already be
adjusted. Minute timestamps are bar ends; daily timestamps represent market-local midnight.
The probe preserves numeric strings and counts out-of-window rows separately. An old page
establishes only availability of those particular returned observations. An empty page or
404 cannot identify a listing date. A failed identity or calendar prevents validating dependent
requests. All HTTP failures stop the run. No result measures survivorship, executable fills,
general coverage or strategy performance.

The normal plan uses 16 chart and six other attempts. Absolute ceilings are 16, eight and
24 total. There is one worker, a two-second minimum gap, stricter observed pacing, no retries
and no wait through a provider cooldown. The run's collection deadline is 180 seconds.
Eight MiB bounds stored evidence; the outer client's 64 MiB limit still applies. The
additional local parsed-result ceiling is 128 KiB. Filesystem operations, final synchronization
and process scheduling can delay return to the caller.

## Retention and verification

The saved OpenAPI 1.2.28 defines StockInfo and KrMarketDetail, Kr/UsMarketCalendarResponse,
CandlePageResponse, Candle and Currency. Exact keys and nested types are checked. With no
provider length bound on stock names, English names and ISIN text, the probe checks only
nonempty strings up to a local limit of 256 characters. It retains just the checked symbol,
currency and market; there is no identity response hash. Verification can recheck that
projection against the fixed constants but cannot inspect the discarded source row.

Calendar dates use ten characters. Session times and cursors use offset timestamps up to 32
characters with at most six fractional digits. Candles permit at most 200 rows with seven
required fields, up to 30 characters per decimal string, and KRW or USD. The narrow lexical
limits are local retention policy. Unknown fields or unsafe values withhold the entire result.
A safe market-data violation retains the parsed result with its rule code. Only the three
X-RateLimit response fields and Retry-After are retained. Numeric headers are limited to nine
digits; Retry-After also accepts an HTTP GMT date. Invalid header text becomes a fixed marker.
A value encoded as an otherwise valid number or timestamp cannot be identified as a secret by
format checking. Parsed-result hashes cover canonical JSON, never original response bytes.

An approved execution validates the checkout and the tracked source/configuration bytes listed
in the identity record before reading the cache. The list includes the probe, DownloadClient
and the transitive project imports including the lazy audit import. This checks working files
against local Git. Imports can run before this check, and ignored bytecode is outside it.
Matching source bytes cannot prove which code Python executed. The operator must trust the
interpreter, site startup files, environment and other import paths. The check also cannot attest
Git, libraries, timezone data, host, provider or a concurrent modification after verification.

The first file is identity.json. Each numbered JSON record chains to its predecessor. The
probe writes and fsyncs an admitted_outcome_unknown record, then calls DownloadClient's final
admission check, then the existing transport. Refusal after that write consumes an attempt.
An unanswered record does not establish that the provider received anything. The seal is
created last using an owner-only temporary file and macOS renamex_np with RENAME_EXCL.
File and directory os.fsync calls request filesystem synchronization. They do not establish
hardware-level persistence through every power failure. Output is never repaired in place.

```sh
python3.12 -B -m tools.probe_bar_history --verify /absolute/path/to/copied-evidence
```

Exit 0 means sealed complete. Exit 2 means sealed incomplete. Exit 3 denotes an unsealed
prefix whose tail cannot be verified or used for boundary evidence. Exit 4 denotes invalid
evidence. A malformed partial JSON file is invalid. Removing only the seal leaves an unsealed
prefix. A present malformed seal is invalid. A failed directory fsync may leave a valid seal
visible even though the original command failed; offline verification does not certify the
original exit status. The operator separately records the printed seal SHA-256 after an
approved run. Supply that value with --expected-seal to detect a missing or different seal.
Someone able to rewrite the entire directory can also regenerate its unanchored hashes.

### Evidence behind the plan

The saved 2026-11-04 capability audit contains OpenAPI 1.2.28, the FAQ and the overview.
The stock request uses `paths./api/v1/stocks.get` and `components.schemas.StockInfo`.
The 2026-10-30 historical-candle scope snapshot records 005930 under KOSPI and AAPL under
NASDAQ. Calendar parameters use each market's local date. The KR and US calendar endpoint
descriptions specify KST session timestamps. The FAQ supplies the start dates, New York
trading-day boundary and the daily local-midnight meaning. The candle endpoint and the
CandlePageResponse schema specify inclusive upper bounds, descending order and date-time
continuations. The two old daily anchors are local choices and have no trading-day assertion.
Actual session ends, presence of cursors, available rows and historical identities remain
unverified until separately authorized observations are available.

A zero remaining allowance or Retry-After stops further admissions. The wall clock must
stay nondecreasing and track monotonic elapsed time within two seconds. The output budget
counts logical file bytes, with additional free-space checks before writes. Use a checkout
containing the recorded Git objects when verifying a moved directory offline.
