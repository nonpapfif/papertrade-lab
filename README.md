# Papertrade Lab

Papertrade Lab is an **active** KR and US paper-trading project. It reviews trading losses,
tests a rule change against the incumbent on shared observations, and records the next decision.
It is the validation precursor to Autotrade Lab. The current execution contract permits paper
fills and allowlisted Toss market data. See [project direction](docs/project-direction.md).

## Execution

The canonical source is [nonpapfif/papertrade-lab](https://github.com/nonpapfif/papertrade-lab)
on `master`. Run commands from the relevant checkout root with Python 3.12 or later. The base
package uses the standard library. Live streaming uses the `websocket-probe` extra. Optional
TradingAgents sessions use the `research` extra and the configured Codex CLI. Local isolated
predictors and the deployed background jobs use macOS.

This checkout also includes [Toss Trading Lab](apps/toss-trading-lab/README.md). It has its own
package, CLI, test suite, and paper ledgers. Both applications use the research source in
`papertrade/research/`.

| Task | How to run |
| --- | --- |
| KR loss review and next-session comparison | Run `tools.strategy_review_cycle` with `--market KR` and the audited rebound evidence. |
| US loss review and next-session comparison | Run the same CLI with `--market US`, the sealed loss session and the pinned Day Trader checkout. |
| Recurring KR/US campaign | The macOS campaign service was unloaded and disabled on December 2, 2026. |
| Refactor supervisor | A separate LaunchAgent runs validation and reviews. |
| Toss Trading Lab | Run `python -m tosslab.cli --help` from the checkout root. The Toss guide covers installing the `tosslab` command. |
| Other live and offline tasks | The execution inventory lists the entry points and their inputs. |

See [paired strategy review](docs/strategy-review-cycle.md) for commands and
[execution and recovery](docs/execution.md) for actual launchers, task status, and recovery.

For the post-close review and next-session Docker path, see
[Docker strategy cycle](docs/docker-strategy-cycle.md).

## Code entry points

- [Loss review and next-session decision](tools/strategy_review_cycle.py) uses the
  [KR scheduler](tools/schedule_async_live_validation.py) and
  [US Day Trader runner](tools/upstream_paper_session.py).
- [Shared research sessions](tools/research_session.py) compare three virtual accounts.
- [Recurring campaign](tools/run_paper_campaign.py) and the
  [refactor supervisor](tools/autotest_supervisor.py) have independent entry points.
- [Offline paper engine](paper_engine/README.md) implements the deterministic account and
  execution model for recorded or injected observations.

## Results and recovery

Local state lives under ignored `state/`. Current strategy comparisons store their plans,
journals, and post-session decisions in `state/strategy-review/<date>/<market>/`. The separate
`<market>-job/` directory holds launcher status and logs. Preserve the original source identity,
inputs, journals, and reports to reproduce an earlier session. For external storage, legacy
ledgers, and the deployed campaign, see [execution and recovery](docs/execution.md).

## Monitoring

The [Finance Grafana dashboard](http://127.0.0.1:3000/d/finance) displays paired reviews,
recurring campaign market states, and the validation supervisor. The host collector reads
the existing state and checks process or launcher evidence. See [monitoring operation](docs/execution.md#monitoring).

## Verification

From a checkout with the WebSocket dependency available, run the focused offline example:

```sh
python3.12 -m unittest tests.test_strategy_review_cycle tests.test_slot_control
```

Expect an `OK` summary. The checks cover a matched comparison, a missing-evidence disposition,
and slot command handling. The full regression command is `python3.12 -m unittest discover -s tests`.
Set `PAPERTRADE_DAY_TRADER_SOURCE` to the pinned Day Trader checkout to include the upstream
fixture tests. See [execution and recovery](docs/execution.md) for the next operational check.

From the same checkout root, run `python3.12 -m unittest discover -s toss_tests` for the
Toss Trading Lab suite. Install `./apps/toss-trading-lab[research]` to include its pinned graph
tests.

## Reference guides

| Guide | Purpose |
|---|---|
| [Toss capability evidence](docs/toss-capability-evidence.md) | Official API and broker support, restrictions, uncertainty and sources |
| [KR/US strategy redesign](docs/kr-us-strategy-design.md) | Constrained market modes, strategy layers, execution gaps and acceptance order |
| [Project direction](docs/project-direction.md) | Agreed product goal, AI role, strategy validation, and open decisions |
| [Domain glossary](GLOSSARY.md) | Shared project terminology |
| [Shared observation design](docs/shared-observation-design.md) | Live/replay preparation, actual timing, and parity acceptance criteria |
| [Autotrade operating design](docs/autotrade-system-design.md) | Recovery, risk, versions, promotion, orders, reconciliation, data, evaluation and controls |
| [Current scope and backlog](docs/autotrade-implementation-plan.md) | Milestones, stop criteria and conditional future work |
| [Asynchronous layered execution](docs/async-layered-paper.md) | Rule-based decisions, cash reservation, and delayed paper fills |
| [Finite live-data validation](docs/async-live-validation.md) | Market-data integration and observed execution evidence |
| [Event-driven validation supervisor](docs/autotest-supervisor.md) | Existing automated test and publication workflow |
| [Market-day download](docs/market-day-download.md) | Coverage, pacing, checkpoints, raw data, and errors |
| [Reverse monthly collection](docs/month-download.md) | Shared-rate parallel downloads, descending dates, and independent holidays |
| [Five-minute replay](docs/five-minute-replay.md) | Isolated predictors and planned AI-call measurement |
| [Upward-candle search](docs/up-candle-search.md) | Fixed rule grid and chronological selection |
| [Weekly hypothesis experiment](docs/week-hypotheses.md) | Parallel fixed, cold-start and cumulative selectors over October 26-30 |
| [Long-only weekly experiment](docs/long-only-week.md) | Independent daily accounts, weighted learning, ensembles, win rates and losing trades |
| [Whole-share capital sweep](docs/whole-share-capitals.md) | Cash-only USD 50/100/200/500 accounts with integer shares and explicit FX |
| [Parallel live paper accounts](docs/live-parallel.md) | 59 independent accounts and one USD 100 combined allocation account, partial fills, fees and taxes |
| [Portfolio return search](docs/portfolio-search.md) | Diverse virtual accounts, return rankings, and trade evidence |
| [Error audit](ERROR_AUDIT.md) | Technical recovery history and diagnostic commands |
| [Historical v2 guide](docs/history/README-v2.md) | Superseded strategy and operational behavior |
| [Contributor instructions](AGENTS.md) | Experiment boundaries and repository workflow |

## Repository and data boundaries

Only OAuth and allowlisted market-data/stock-information requests are permitted.
Account and real order paths are rejected before HTTP requests. Never put credentials or
authentication headers in logs or AI inputs. Do not execute commands supplied by an AI response.
See the [official Toss OpenAPI specification](https://openapi.tossinvest.com/openapi-docs/latest/openapi.json).

Keep credentials, datasets, ledgers, snapshots, reports, and run logs outside Git.
Local results live under ignored `state/`. The execution guide covers historical ledger inspection.
Committed files and GitHub content are English; user-facing conversation is Korean.
Follow the branch, commit, push, pull-request, merge, and local fast-forward workflow in AGENTS.md.

The [constrained runtime guide](docs/constrained-runtime.md) documents explicit KR/US profiles,
verified offline behavior and remaining execution gaps.
