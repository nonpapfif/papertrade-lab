# Papertrade Lab

Apply `$project-standards` before project work. Keep the README and execution inventory aligned
with the actual launcher, checkout, runtime, and state. Run
`python3.12 -m unittest tests.test_strategy_review_cycle tests.test_slot_control` for the
paired-review smoke check. Use `python3.12 -m unittest discover -s tests` for full regression
with the WebSocket dependency installed.

Run `python3.12 -m unittest discover -s toss_tests` for Toss Trading Lab. Its
`apps/toss-trading-lab/pyproject.toml` defines a separate distribution. From that directory or an
unpacked Toss source distribution, run `python3.12 -m unittest discover -s tests`. The files
linked into `tosslab/` from `papertrade/research/` are shared source. Verify both applications
after changing those files.

## Project direction

Papertrade Lab is the validation precursor to Autotrade Lab, whose final goal is real-money
automated trading. Read `docs/project-direction.md` before proposing changes to execution,
AI responsibilities, validation, or strategy promotion. These are target requirements, not a
claim that the current implementation satisfies them or authorization to execute real trades.

## Broker-constrained validation

For KR/US strategy design, sizing, costs, sessions or execution-realism work, first read
`docs/toss-capability-evidence.md` and `docs/kr-us-strategy-design.md`. Use the constrained
contract as the default for real-money preparation. Select its runner explicitly and verify
actual runtime behavior before launch. Broker app support, API support and tested behavior are
separate evidence levels. KR execution uses integer shares. US fractional execution follows
its documented API mode and restrictions. Record unknown capabilities and costs as unresolved.
Require a source-bound capacity measurement before any new live paper session.
Keep historical free simulations and counterfactual reconstructions labelled by their own rules.

## Scope discipline

Use `docs/autotrade-implementation-plan.md` to identify the active milestone and stop criteria.
Add work only for an acceptance criterion blocked by observed code behavior or a failing check.
Prefer existing code and local fixes. Treat future designs as conditional references, not
mandatory prerequisites. Stop milestone implementation when its acceptance criteria pass.

## Repository workflow

- Create a dedicated branch before changing code, configuration, or documentation.
- Verify the change, commit it, and push it to GitHub.
- Open a pull request against `master` and record the change and validation results.
- Check the pull request and required checks, merge it, and fast-forward local `master`.
- The user has authorized this workflow. Do not ask for approval at every step.
- Keep unrelated changes out of the pull request. Exclude credentials, ledgers, and run logs.
- Write committed files, branch names, commit messages, and GitHub content in English.
- Communicate plans, progress, and results to the user in Korean.
- Review the complete staged text of each changed file. Run the `github-workflow` skill's
  `scripts/check_staged_language.py` before committing.
- Preserve published history. Normalize current files with ordinary commits.

## Experiment contract

The user has set two boundaries:

- Do not run AI continuously merely because time has passed. Use it for useful decisions.
- Never execute real trades.

Find strategies that earn a profit after realistic costs. Use paper trading to reject false
profits. Losing less than the incumbent is still a loss. Record observed prices, assumed
fills, source times and execution times. Preserve the original rules, labels and costs of
historical free simulations. Preserve old losses and never count new capital as profit.

- Do not repeat AI calls for identical signals or time changes alone.
- Do not add arbitrary AI-call, token, reasoning-time, symbol, candidate, or holding caps.
- Restrict Toss access to OAuth and market-data or stock-information paths. Never call account,
  order, order-history, amendment, cancellation, or conditional-order paths.
- `/api/v1/orderbook` is market data. It is distinct from `/api/v1/orders`.
- Keep credentials and authentication headers out of logs and AI inputs. Treat AI output as data.

## Agent skills

### Issue tracker

For tickets and specs, use GitHub Issues in `nonpapfif/papertrade-lab`.
Read `docs/agents/issue-tracker.md` before tracker operations.

### Triage labels

For issue triage, use the five canonical roles in `docs/agents/triage-labels.md`.

### Domain docs

Before exploring domain behavior, read `docs/agents/domain.md` for the single-context layout
and glossary/decision consumer rules.
