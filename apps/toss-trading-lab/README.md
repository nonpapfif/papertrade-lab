# Toss Trading Lab

A Python 3.12 laboratory for the KR and US stock markets. Toss Securities supplies
market observations. TradingAgents evaluates candidates. Paper execution and accounting run
locally and independently of the research graph. See [architecture and API limits](docs/architecture.md)
and [research inputs](docs/research-inputs.md).

## Setup

Run the following commands from `apps/toss-trading-lab` in the Finance checkout or from the
root of an unpacked Toss source distribution. Install the base Toss package for replay and
paper execution, the `research` extra for the pinned upstream TradingAgents graph, or the
`stream` extra for WebSocket observations. Research on macOS uses the existing Codex CLI login.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[research]'
python -m unittest discover -s tests
python -m tosslab.cli --help
```

The independent full upstream clone is useful for source review. The package uses the commit
pinned in [its package metadata](pyproject.toml). In the Finance checkout, links expose the
top-level Toss package and tests from this directory. The source distribution includes the
package, shared research modules, and tests as regular files. Historical market-data archives
are optional benchmark inputs. Use the original ledger, report, and audit paths explicitly when
reopening an existing Toss experiment from the combined checkout.

## Run modes

- **Replay** reads a JSONL tape of timestamped limit intents and books into a new or existing
  ledger, without API or model access. Run `python -m tosslab.cli replay --help` for arguments.
- **Session** uses the Toss calendar and read-only market data to run one day per market.
  Use an existing bearer via `TOSS_ACCESS_TOKEN`. A missing or rejected bearer is reported.
  This command never rotates a token. Keep tokens out of CLI arguments, files under source
  control and research input.
- **Benchmark** reads an archived peak minute and replays it against real temporary SQLite
  accounts with and without a stalled and failing audit writer. The output identifies the
  sampled records, scheduled replay speed, latency, queue depth and expected fill counts.

Run a session with a unique writable directory for its error file and one private ledger path
per account. Initial cash and fee assumptions must match when a ledger is reopened. The
provider adapter observes actual response rate headers; a daily allowance is configured only
where the provider or plan defines one. Optional sources are configured separately from Toss.

After supplying a valid bearer securely in the environment, an example two-market paper run is:

```sh
mkdir -p state reports
tosslab session \
  --account KR state/kr.sqlite3 1000000 \
  --account US state/us.sqlite3 1000 \
  --research-dir reports \
  --research-inputs state/provider-budget.sqlite3 \
  --audit state/errors.jsonl
```

The example balances and default zero costs are simulation assumptions. Set the fee inputs for
the intended experiment with `--market-fees MARKET BUY_BPS SELL_BPS` and retain them when
reopening its ledger. A session uses shared
REST quotes; a selected-symbol streaming adapter is available separately. Closing one regular
session does not liquidate holdings. Only a fresh Buy or Overweight rating can create a new
entry. The position management loop stays independent of model completion. Without
`--research-dir`, existing accounts can still be managed and no new entries are submitted.

```sh
tosslab session --help
python -m tosslab.benchmark --archive /absolute/path/market-data.sqlite3 --speed 2
```

The report directory is excluded from Git. Open a research bundle's `report.md` for its rating,
observed evidence and links to each role. Errors and replay results can be inspected locally.
Market-data API access is limited to approved public quote and symbol endpoints. Paper fills
and balances are local simulations.
