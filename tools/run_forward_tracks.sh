#!/bin/zsh
set -u
source "$HOME/.zshenv"
export PATH="$HOME/.local/bin:/opt/homebrew/bin:/usr/bin:/bin"
cd "${0:A:h:h}" || exit 1
data="$HOME/Projects/finance/papertrade-lab/state/forward"
mkdir -p "$data/filings" "$data/f1"
date -u +%Y-%m-%dT%H:%M:%SZ >> "$data/filings.log"
python3.12 -m tools.filing_pick_forward --root "$data/filings" --settings-root . >> "$data/filings.log" 2>&1
date -u +%Y-%m-%dT%H:%M:%SZ >> "$data/f1.log"
python3.12 -m tools.f1_forward --root "$data/f1" --settings-root . --start 2026-12-10 \
  --seed "$HOME/Projects/finance/papertrade-lab/state/audit-20261202/work/w48-13f/data" >> "$data/f1.log" 2>&1
