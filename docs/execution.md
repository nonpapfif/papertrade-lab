# Execution and recovery

## Source and current deployment

The canonical source is [nonpapfif/papertrade-lab](https://github.com/nonpapfif/papertrade-lab)
on `master`. This is an active project. The table records observations on November 23, 2026
(KST), separately from the project status. Paths starting with `Finance/` or
`Finance-strategy-review/` are relative to `~/Projects/`. Use the task's checkout as its
working directory. The common data root on this Mac is `~/Projects/Finance/state/`.

| Task | Actual launcher, checkout, and Python runtime | Observed state and progress |
| --- | --- | --- |
| KR paired review | Detached `tools.autotest_jobs` job, `/usr/bin/caffeinate -i`, then `python -m tools.strategy_review_cycle --market KR`. Checkout `Finance-strategy-review/` at `4b0995b`. Runtime `Finance/state/runtime/research-session-venv/bin/python`. | Running and waiting for the November 23 continuous session. The plan and scheduler waiting state were saved at 01:38 KST. |
| US paired review | Separate detached job with the same checkout and runtime and `--market US`. Uses the Day Trader checkout at `Finance/state/runtime/day-trader-3d0f4ef/` at `3d0f4ef`. | Running and waiting for the US premarket scan. The universe was saved at 01:39 KST. Neither market had a decision at inspection. |

The ordinary `Finance/` checkout was on an unmerged development branch at inspection.
The local `master` worktree is `Finance/state/runtime/paper-repair-master/`. The running
tasks above use the specific checkouts and revisions in the table.

## Background operation

### KR and US paired reviews

Start an individual market with its [documented CLI command](strategy-review-cycle.md) from
the desired frozen checkout before its verified opening. Each invocation requires a fresh
output directory. The deployed detached runner stores the exact command and checkout in
`state/strategy-review/2026-11-23/{KR,US}-job/spec.json`.

- **Status and logs.** Read `plan.json` and the corresponding job's `target.json`, `exit.json`,
  `stdout.log`, and `stderr.log`. Check the recorded process and its command with
  `ps -p PID -o pid=,ppid=,stat=,command=`. The KR scheduler also writes
  `schedule/status.json`. The US runner writes `session/status.json` after launch.
- **Stop and restart.** Interrupt a foreground CLI with Ctrl-C. For a detached launch, check
  the target PID and its descendants against the job directory before signaling them with
  `TERM`. Check the scheduler or session worker as well because the launcher and the runner
  have separate processes. A detached job does not restart automatically. A claimed output
  is retained. A started session may be recoverable through its original runner and frozen
  inputs. The paired CLI itself requires a new output for another dated run.
- **Results.** `decision.json` is the decision linked to the frozen plan and observed result
  when the paired runner finishes. For KR keep the schedule journal, attempt status, and slot
  state. For US keep the session journal, watchlist, source configuration, and comparison.
  Pass the audited KR report or the archived US `comparison.json` as `--evidence`. Keep
  the US comparison beside its sealed `journal.sqlite3` for loss attribution. Retest or
  evidence-repair decisions can be linked with `--previous-decision`.

### Capacity and recovery

Before any new live paper session, measure the intended market and workload using
`python3.12 -m tools.paper_capacity --journal SEALED_JOURNAL --market MARKET --capital CAPITAL
--output REPORT` on the intended machine and source. Check the source and input digests,
machine, market, latency budget, measured slots and `real_orders=false`. Zero accepted slots
means the workload failed qualification. Use the recorded bound. Capacity evidence does not
authorize a new session.

The paired scheduler handles eligible transient failures with the same source. A journal
resume requires exact identity, including the source hashes and execution liquidity version.
The current source list excludes retired orchestration modules. Inspect earlier journals
with the read-only status reader. Reproduce an earlier execution with its recorded source.

The recurring campaign was unloaded and disabled on December 2, 2026 (KST).
Its retained KR/US state, plans and journals are under
`Finance/state/runtime/recurring-paper-20261112-recovery-source/state/campaign/`.
Historical supervisor logs and statuses are under
`Finance/state/validation/autotest-concurrent-refactor-20261110/`.
The last source revision before removal was `6c945544094ca98a599d0e88d4cfe93b5f837312`.
These records and frozen checkouts are historical evidence. Current reviews use the paired
review tools. The retired services have no supported restart path.

## Command-line inventory

All commands below use `python3.12 -m <module>` from the checkout root unless a guide
specifies a frozen historical checkout. WebSocket and optional research dependencies follow
the README. The input and saved result in each row give the success check. Use `--help` to
inspect parameters before any live invocation.
Reproduce retired one-off runners from their executed commits in Git.

| Task | Entry point | Representative input and saved evidence |
| --- | --- | --- |
| Post-close loss review and next plan | `tools.strategy_review_handoff` | Dated predecessor and verified next market calendar. Inspect review, next plan, and lifecycle. [Guide](docker-strategy-cycle.md) |
| Docker market cycle | `tools.docker_strategy_cycle` | Compose market service with a sealed predecessor and dedicated output. Check its lifecycle, dated session, and handoff. [Guide](docker-strategy-cycle.md) |
| Mac Docker cutover | `tools.start_docker_strategy_cycle` | Host launch command with previous job receipts, image environment and new results root. Check the cutover receipt and Compose state. [Guide](docker-strategy-cycle.md) |
| Paired loss review | `tools.strategy_review_cycle` | Audited loss evidence, market and future day. Check the frozen plan and linked decision. [Guide](strategy-review-cycle.md) |
| Shared-feed research | `tools.research_session` | Run with market and date or replay a saved session. Check `comparison.json` and replay evidence. [Guide](research-session.md) |
| US Day Trader | `tools.upstream_paper_session` | Run with source, calendar and watchlist or verify a sealed session. Check the comparison and journal hash. [Guide](upstream-paper-session.md) |
| Finite layered validation | `tools.run_async_live_validation` | Market/profile and finite duration. Check `status.json`, observations and comparison quality. [Guide](async-live-validation.md) |
| Schedule finite validation | `tools.schedule_async_live_validation` | A dated window and source identity. Check scheduler and worker status and sealed journal when configured. [Guide](async-live-validation.md) |
| Shared-slot operation | `tools.slot_control` | `--output /path/to/schedule list` reads the slot spool and prints command status. |
| Detached job launcher | `tools.autotest_jobs` | Internal `--child /path/to/job` uses an existing job specification and saves `exit.json`. Inspect existing jobs through their status files. |
| KR loss replay | `tools.replay_kr_layered_loss` | Sealed capture and frozen source. Check reconciled baseline and rule alternatives. [Guide](kr-loss-replay-20261109.md) |
| Layered stream replay | `tools.replay_layered_stream` | Recorded market stream. Inspect per-account results and recorded limitations. [Guide](async-live-validation.md) |
| TossTradingLab selection comparison | `tools.compare_research_selection` | Capture, freeze, FX history and completed research selection. Compare isolated output accounts. [Guide](research-selection-comparison.md) |
| Session capacity measurement | `tools.paper_capacity` | Sealed observed journal and measured workload. Check report and source identity. |
| Market-day download | `tools.download_market_day` | A date. `--status` checks an existing output's `market.sqlite3` and completion status. [Guide](market-day-download.md) |
| Reverse monthly download | `tools.download_market_month` | A month and seed. `--status` shows per-day progress from the collection output. [Guide](month-download.md) |
| WebSocket probe | `tools.probe_toss_websocket` | Explicit market, symbols and finite duration. Check acknowledgment and frame summary in its output. |
| Architecture report | `tools.check_architecture` | `--root .` inspects local imports, cycles and duplicate bodies and prints a JSON report. |

The historical one-off tasks above are available on demand. Their documented inputs and
artifacts can outlive the worker. At inspection, the reverse monthly downloader and three
older US parallel-service labels were disabled. No evidence of a live historical run was
available.

## Data and recovery

- **Original inputs.** Keep prior session journals, source/config manifests, and original
  inputs that remain available. On this Mac `state/{backups,datasets,experiments,portfolios,replays,searches}`
  link to `/Volumes/external/T7/finance/papertrade-lab/state/`. Five older validation records
  resolve under `/Volumes/external/Mac Archive/Finance/state/validation/`.
- **Reproducible outputs.** A new offline replay belongs in a separate directory and uses
  the matching source and surviving inputs. The removed October 19–30 raw market databases
  require reacquisition for a full replay. The retained `collection-audit.sqlite3` files hold
  collection records.
- **Resume state.** Retain the ledger and SQLite sidecars while a process may use them.
  Preserve journal, plan, source digest, status, and scheduler recovery records as a set.
  Resume through the owning runner with the same dated inputs. Treat a failed or incomplete
  session according to its recovery procedure. Confirm external volumes are mounted before
  restoring or reading their files. Credentials stay under the user's private secrets directory.

### Inspect a historical free ledger

Use the recorded execution commit when available. The final pre-removal revision is
`69823e11e12efb027c2cce4f24491f3c8a960c30`. Use a private directory (mode 0700)
and unpack that revision there with `git archive`. Copy its settings and a verified,
consistent offline database backup into a separate private inspection root as
`settings.toml` and `state/paper.sqlite3`. If using a snapshot with SQLite sidecars,
copy the entire consistent snapshot as a unit. Check that the copy is independent of
the original, including symlinks and hard links.

From the unpacked revision run `python3.12 -m papertrade --root "$inspection_root" status`
with the inspection root set to that private copy. The historical reader can write lock
files and initialize tables. Preserve the original and its backups. This procedure has
not been tested against a real historical ledger.

## Monitoring

The separate monitoring project should label campaign and supervisor rows as archived and
exclude them from active-service health and restart expectations. Retain the paired-review rows.

The Mac collector is deployed from `~/Projects/project-monitoring/finance_status.py` with
`~/.local/bin/python3.12`. Its LaunchAgent
`com.elsholtzia.project-monitoring.finance` runs at load and every 30 seconds. It reads the
Finance plans, statuses and launcher evidence, then atomically writes a limited snapshot to
`project-monitoring/.local/finance-source/status.json`. Prometheus scrapes the existing
exporter, which mounts the snapshot directory read-only. The Finance checkout, ledgers, and
credentials are outside the mount.

- **Start and stop.** From `~/Projects/project-monitoring`, use the existing Compose services.
  The collector is managed separately with `launchctl bootstrap "gui/$(id -u)"
  "$HOME/Library/LaunchAgents/com.elsholtzia.project-monitoring.finance.plist"` and
  `launchctl bootout "gui/$(id -u)/com.elsholtzia.project-monitoring.finance"`. Stopping
  monitoring leaves the experiment runners active. The next collector interval refreshes
  the snapshot after a failed invocation.
- **Status and logs.** Use `launchctl print "gui/$(id -u)/com.elsholtzia.project-monitoring.finance"`
  and the collector logs beside the snapshot. At
  [Grafana](http://127.0.0.1:3000/d/finance), phase, process state and last source update
  appear separately. A missing or stale collector snapshot reports source-down and omits
  runtime and phase values. A pre-open plan can legitimately have an old update timestamp.
- **Verification.** In [Prometheus](http://127.0.0.1:9090), query
  `project_status_source_up{project="finance"}` and
  `project_progress_phase_info{project="finance"}`. Compare the labels and timestamps with
  the Mac snapshot. The current paired runs have no known positive total for percentage
  progress. The original reports and journals remain the source for analysis and recovery.

## Next operational check

Verify the November 23 KR and US paired reviews through their saved decisions. Completion
requires a `decision.json` for each market linked to its plan and either a verified comparison
or a recorded reason to repair the evidence. A live comparison or promotion verdict remains
pending until its evidence is available.

## Retired October searches and November 2 parallel experiment

The implementation and commands through `ff9442e` are available in Git history. The October
reports and manifests remain historical records. Their input market databases were deleted,
so the searches cannot be reproduced from the available raw inputs.

The October returns used observed five-minute closing prices and zero costs. Some profiles
allowed leverage, fractional shares, short positions or compounding. The whole-share sweep
used different constraints. The October 30 split was chronological within one day. Full-day
leaders were selected on that day, and the fixed October 30 winners were also applied to
earlier dates in the week. These comparisons do not establish returns after trading costs.
The November 2 parallel experiment had separate quote and fee assumptions. Its existing
reports and checkpoints remain with the historical source. Current workers transfer positions
within a single running source version. Resume uses journal identity and recorded events.

Daily and monthly market-data collection remain available. Future bar research will require
chronological splits and the shared cost rules.
