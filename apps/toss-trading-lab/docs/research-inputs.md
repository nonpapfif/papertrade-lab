# Research inputs and reports

Install the `research` extra to use the pinned TradingAgents revision. The adapter runs
its LangGraph topology for the four analysts, research debate, trader, risk debate and
portfolio manager. The analyst adapters receive a supplied market snapshot and optional
news, fundamentals and sentiment evidence. The other roles keep the upstream prompts
and routing. The graph does not call the upstream data vendors or use its history log.

The optional Codex adapter uses the installed macOS Codex CLI and its existing
authentication. The default model is `gpt-6.1-sol` at medium reasoning effort. Configure
the executable, model, reasoning effort and per-role timeout through `CodexSettings`.
The CLI runs in a temporary directory with external tools disabled. Its schema-bound
responses are checked before use. Authentication is handled by the CLI and is outside
the analyst input.

## Market snapshot

`ResearchService.analyze(snapshot, inputs=None)` takes a JSON-compatible market snapshot.
Supply `market` (`KR` or `US`), `symbol`, and a timezone-aware ISO `as_of` cutoff.
Include only observations available by that cutoff. Use source timestamps for the
market events and retain receipt timestamps where they are known. Price-only samples
cannot establish OHLCV indicators, depth, or executable levels.

Supply ATR provenance when a valid bar history supports it. Include `status`,
`method`, `period`, `timeframe`, `timestamp`, `currency`, `value`, and any history
coverage. Attribute the actual calculation method used by the snapshot producer.
The adapter preserves ATR metadata in the downstream prompts, individual reports and
the original evidence file. If ATR is absent it reports the input as unavailable.

## Optional evidence

The Python API accepts a dictionary with `news`, `fundamentals`, and `sentiment`
lists. Each record includes a named `source`, timezone-aware ISO `published_at`,
and nonempty `data`. Add a canonical source URL and reporting period where applicable.
The caller supplies sources for the selected instrument and verifies the record's
point-in-time provenance. The adapter excludes records published after the
snapshot cutoff and records those exclusions by group.

Optional connectors in `tosslab.evidence.EvidenceSources` supply US news from
Alpha Vantage, US filing metadata from SEC EDGAR, and Korean disclosure metadata
from OpenDART. Alpha Vantage requires an API key and explicit news entitlement.
SEC EDGAR requires a symbol-to-CIK map and a contact User-Agent. OpenDART requires
an API key and a symbol-to-corporation-code map. The filing adapters supply
disclosure metadata with limited coverage. Social sentiment is unavailable.

The Python API accepts the connectors' role groups directly and records their
provider status in the evidence bundle. The session CLI integration is separate.
Groups without eligible records get a skipped role report. Their explicit missing
data status passes into the debate.

## Output

Each completed run publishes `report.md` with links to twelve role reports,
`evidence.json` with the supplied evidence, and `manifest.json` with the upstream
revision, model, rating and completed graph steps. Runs without eligible optional
evidence evaluate nine roles with the model and generate three skipped reports.

Identical inputs on one research service share the same in-flight analysis.
A completed bundle can be reused on later runs with the same evidence and model
configuration. The paper entry gate uses a fresh **Buy** or **Overweight** rating
when research is enabled. The entry also needs matching market evidence and a
valid paper account and quote. The rating does not establish a fill.

Runtime failures publish partial role reports under `failed/`. These attempts
retain the roles that completed and mark the rest as failed, skipped or unstarted.
The manifest records the error type and omits a rating for a failed run.
Closing a session cancels unfinished Codex work without publishing a rating.
