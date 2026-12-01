# KR Docker strategy cycle

The KR service reviews sealed KR evidence and prepares a dated handoff. It uses the prior
exchange calendar, checks the saved and recomputed verdicts and launches a comparison only
for an eligible future session. A blocked handoff stops the cycle. A claimed output directory
cannot be reused. The market lock prevents concurrent cycles on the same output root.

Build inputs are the Dockerfile and a Finance bundle staged from the intended source:

```sh
mkdir -p state/docker-build
git bundle create state/docker-build/finance.bundle HEAD
```

Set FINANCE_COMMIT to the bundled revision. FINANCE_UID and FINANCE_GID identify the
runtime user. FINANCE_PRIOR_ROOT contains the read-only KR predecessor. Use a sealed, checkpointed database copy in SQLite
DELETE journal mode, as produced by the original cutover. Keep its source journal intact. FINANCE_RUN_ROOT
contains locks, lifecycle files, handoffs and dated outputs. FINANCE_TOSS_DIR is a private
writable token-cache directory with mode 0700. FINANCE_TOSS_ID_FILE and FINANCE_TOSS_SECRET_FILE
identify the existing credential files mounted read-only. The service uses a read-only root
filesystem and temporary scratch space. It does not restart on exit.

Inspect the Compose configuration with `docker compose --env-file PATH config --quiet`.
New sessions require capacity evidence and explicit approval. Preserve interrupted outputs.

The November 23 host cutover was a one-time deployment. Its installed LaunchAgent, receipts,
Docker containers and images are separate from this repository. Preserve the prior records.
Before removing that installed job, verify its owner, label, command, dependencies and receipts,
and obtain separate authorization. Monitoring should show the cutover and US cycle as historical.

The sealed US plans record Finance commit `4b0995b2db975032454916ead3e4878ae6780cf7`
on November 23 and `87881f216d818149aa8c9531ac3f6fee7960f9a8` on November 24.
Read historical reports with their execution source. The external Day Trader checkout,
sealed reports, journals and images remain preserved.

The detached handoff carries its verified prior-result.json alongside the prior plan
and decision. An old executable handoff without that copy is refused unchanged. Its
lifecycle.json can still show next_plan_ready. The Docker cycle records the current
failure in its separate KR-lifecycle.json and exits before launching the comparison.
Neither status file authorizes a run.
