# Papertrade Lab

Papertrade Lab is an **active** KR and US paper-trading project. It reviews trading losses,
tests a rule change against the incumbent on shared observations, and records the next decision.
It is the validation precursor to Autotrade Lab. The current execution contract permits paper
fills and allowlisted Toss market data. See [project direction](docs/project-direction.md).

## Execution

The canonical source is [nonpapfif/papertrade-lab](https://github.com/nonpapfif/papertrade-lab)
on `master`. Run commands from the relevant checkout root with Python 3.12 or later. The base
package uses the standard library. Live streaming uses the `websocket-probe` extra. Optional
TradingAgents research is retained as a library for a later stock-selection comparison.
Production AI calls for this purpose are prohibited. See [the core contract](docs/research-core.md).

| Task | How to run |
| --- | --- |
| KR loss review | Review finished sessions with `tools.strategy_review_handoff`. |
| Forward paper tracks | F1 13F tracking and weekly 8-K selection. See [forward paper tracks](docs/forward-paper-tracks.md). |
| Other live and offline tasks | The execution inventory lists the entry points and their inputs. |

Paired starts and executable next plans are on hold.
See [paired strategy review](docs/strategy-review-cycle.md) for the current hold and
[execution and recovery](docs/execution.md) for actual launchers, task status, and recovery.

For the post-close review and next-session Docker path, see
[Docker strategy cycle](docs/docker-strategy-cycle.md).

## Code entry points

- [Loss review and next-session decision](tools/strategy_review_cycle.py) is on hold for new KR
  sessions. Direct scheduler or campaign runs still require separate live-session approval.

## Results and recovery

Local state lives under ignored `state/`. Current strategy comparisons store their plans,
journals, and post-session decisions in `state/strategy-review/<date>/<market>/`. The separate
`<market>-job/` directory holds launcher status and logs. Preserve the original source identity,
inputs, journals, and reports to reproduce an earlier session. For external storage, legacy
ledgers, and archived campaign records, see [execution and recovery](docs/execution.md).

## Monitoring

The [Finance Grafana dashboard](http://127.0.0.1:3000/d/finance) displays paired reviews
and archived campaign and supervisor status. The host collector reads
the existing state and checks process or launcher evidence. See [monitoring operation](docs/execution.md#monitoring).

## Verification

From a checkout with the WebSocket dependency available, run the focused offline example:

```sh
python3.12 -m unittest tests.test_strategy_review_cycle tests.test_slot_control
```

Expect an `OK` summary. The checks cover a matched comparison, a missing-evidence disposition,
and slot command handling. The full regression command is `python3.12 -m unittest discover -s tests`.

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
| [Bar-history probe](docs/bar-history-probe.md) | Approval-gated historical availability check |
| [Market-day download](docs/market-day-download.md) | Coverage, pacing, checkpoints, raw data, and errors |
| [Reverse monthly collection](docs/month-download.md) | Shared-rate parallel downloads, descending dates, and independent holidays |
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
