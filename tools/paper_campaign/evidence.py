"""Select review metrics without exposing raw market, environment or credential files."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from tools.capacity_admission import finite_number as numeric


def account_eligible(account: dict[str, Any]) -> bool:
    if "comparison_eligible" in account:
        return account["comparison_eligible"] is True
    # Legacy checkpoints without open positions need no held quote.
    return type(account.get("open_positions")) is int and account["open_positions"] == 0


def _health_time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return stamp if stamp.utcoffset() is not None else None


def _live_quote_exclusion(account: dict[str, Any], as_of: datetime) -> str | None:
    cut = _health_time(account.get("quote_health_as_of"))
    if cut is None:
        return "missing_quote_health"
    if cut > as_of:
        return "future_quote_health"
    positions = account.get("open_positions")
    if type(positions) is not int or positions < 0:
        return "missing_quote_health"
    if positions == 0:
        return None
    expiry = _health_time(account.get("comparison_valid_until"))
    if expiry is None or expiry < cut:
        return "missing_quote_health"
    return "stale_quote_health" if as_of > expiry else None


def compact_rows(
    status: dict[str, Any], currency: str, *, as_of: datetime | None = None
) -> dict[str, Any]:
    slots = {}
    for row in status.get("shared_slots", []):
        accounts = {}
        for name, details in row.get("comparison", {}).get("accounts", {}).items():
            paper = details.get("paper") or {}
            account = paper.get("account", {})
            eligible = account_eligible(account)
            exclusions = account.get("comparison_exclusions", [])
            reason = (
                _live_quote_exclusion(account, as_of) if as_of is not None and eligible else None
            )
            if reason is not None or not eligible and not exclusions:
                exclusions = [
                    {
                        "symbol": None,
                        "reason": reason or "missing_quote_health",
                        "source_at": None,
                        "age_seconds": None,
                    }
                ]
            accounts[name] = {
                "equity": numeric(account.get("equity")),
                "initial_equity": numeric(account.get("initial_equity")),
                "fee_inclusive_return_pct": numeric(account.get("return_pct")),
                "closing_liquidation_range": account.get("closing_liquidation_range"),
                "estimated_bid_liquidation_equity": numeric(
                    account.get(f"bid_liquidation_equity_estimate_{currency.lower()}")
                ),
                "fees": numeric(account.get(f"fees_{currency.lower()}")),
                "closed_net_realized": numeric(
                    account.get(f"closed_net_realized_{currency.lower()}")
                ),
                "fills": sum(
                    outcome.get("status") in ("filled", "partial")
                    for outcome in paper.get("outcomes", ())
                ),
                "closed": account.get("closed", 0),
                "entries": account.get("entries", 0),
                "max_drawdown_pct": numeric(account.get("max_drawdown_pct")),
                "open_positions": account.get("open_positions"),
                "stale_open_positions": account.get("stale_open_positions"),
                "comparison_eligible": eligible and reason is None,
                "comparison_exclusions": exclusions,
                "quote_health_as_of": account.get("quote_health_as_of"),
                "comparison_valid_until": account.get("comparison_valid_until"),
                "pending_intents": paper.get("pending_intents"),
                "observations": details.get("observations", 0),
                "book_observations": details.get("book_observations", 0),
            }
        slots[row["slot_id"]] = accounts
    return slots
