"""Receive Toss trade and orderbook frames for a finite paper campaign."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import time
from collections.abc import Callable
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any, Protocol, TextIO

from papertrade.api import ApiError
from tools.probe_toss_websocket import (
    URL,
    connect_market_stream,
    declaration,
    error_details,
    subscription_topics,
)

if TYPE_CHECKING:
    from tools.market_data_gateway import MarketDataGateway
    from tools.runtime_audit import RuntimeAudit


class StreamTarget(Protocol):
    @property
    def desired(self) -> list[str]: ...

    def protected(self) -> set[str]: ...

    def publish(self, kind: str, payload: Any, *, received: str | None = None) -> None: ...


def websocket_retry_at(headers: list[str], now_epoch: float) -> float:
    retry_at = now_epoch + 2
    for header in headers:
        value = header.strip()
        try:
            if value.isascii() and value.isdecimal():
                candidate = now_epoch + float(value)
            else:
                stamp = parsedate_to_datetime(value)
                if stamp.utcoffset() is None:
                    continue
                candidate = stamp.timestamp()
        except (ValueError, TypeError, OSError, OverflowError):
            continue
        if math.isfinite(candidate):
            retry_at = max(retry_at, candidate)
    return retry_at


def acknowledgement(
    message: dict[str, Any], expected: set[str],
) -> tuple[set[str], dict[str, str]]:
    subscribed, rejected = message.get("subscribed"), message.get("rejected")
    if not isinstance(subscribed, list) or not isinstance(rejected, list):
        raise TypeError("invalid_subscription")
    if any(not isinstance(topic, str) for topic in subscribed):
        raise TypeError("invalid_subscription")
    accepted = set(subscribed)
    refused: dict[str, str] = {}
    reason_codes = ("stock-not-found", "symbol-market-mismatch", "account-not-found")
    for item in rejected:
        if not isinstance(item, dict) or not all(
            isinstance(item.get(key), str) for key in ("target", "code", "message")
        ):
            raise TypeError("invalid_subscription")
        topic = item["target"]
        if topic in refused:
            raise ValueError("subscription_mismatch")
        code = item["code"]
        refused[topic] = code if code in reason_codes else "other"
    if (
        len(accepted) != len(subscribed) or accepted & refused.keys()
        or accepted | refused.keys() != expected
    ):
        raise ValueError("subscription_mismatch")
    return accepted, refused


async def receive_market_stream(
    target: StreamTarget,
    gateway: MarketDataGateway,
    *,
    market: str,
    token: str,
    deadline: float,
    started: float,
    duration: float,
    adaptive: bool,
    raw: TextIO,
    stats: dict[str, Any],
    record: Callable[..., None],
    resync: asyncio.Event,
    audit: RuntimeAudit,
    clock: Callable[[], str],
) -> None:
    """Maintain the connection and forward valid orderbooks until the observation cutoff."""
    from websockets.exceptions import ConnectionClosed, InvalidStatus

    stream_market = market.lower()

    def rejected_frame(
        frame: str | bytes, received: str, code: str, provider_code: str | None = None,
    ) -> ValueError:
        data = (
            frame.encode("utf-8", errors="surrogatepass")
            if isinstance(frame, str)
            else frame
        )
        raw.write(
            json.dumps(
                {
                    "kind": "websocket_frame_failure",
                    "received_at": received,
                    "frame_type": "text" if isinstance(frame, str) else "binary",
                    "byte_length": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "code": code,
                    **({"provider_code": provider_code} if provider_code else {}),
                }
            )
            + "\n"
        )
        raw.flush()
        error = ValueError(f"Invalid WebSocket frame: {code}")
        if code != "server-shutdown":
            audit.report_exception("provider_adapter", code, error, {"market": market})
        return error

    def check_protection() -> None:
        if selected and pending is None:
            protected = set(selected) & target.protected()
            required = subscription_topics(stream_market, sorted(protected))
            if protected & suppressed or required - accepted:
                raise ApiError("Protected subscription unavailable",
                               code="protected_subscription_rejected")

    request_number = 0
    injected = False
    while time.monotonic() < deadline:
        if not target.desired:
            await asyncio.sleep(0.1)
            continue
        transport = True
        pending: str | None = None
        declaration_at = 0.0
        usable_on_connection = False
        try:
            async with connect_market_stream(URL, token) as ws:
                transport = False
                stats["connections"] += 1
                record("connected", connection=stats["connections"])
                for code in ("websocket_disconnected", "websocket_handshake_failed"):
                    audit.record(
                        "provider_adapter", code, {"market": market}, state="resolved",
                    )
                resync.set()
                protected_at_declaration: set[str] = set()
                selected: list[str] = []
                accepted: set[str] = set()
                expected: set[str] = set()
                known: set[str] = set()
                suppressed: set[str] = set()
                acknowledged = False
                stats["stream_symbols"] = 0
                next_ping = 0.0
                ping_at: float | None = None
                while time.monotonic() < deadline:
                    tick = time.monotonic()
                    if pending is not None and tick - declaration_at > 20:
                        stats["stream_coverage_problem"] = "ack_timeout"
                        transport = True
                        raise TimeoutError("Subscription acknowledgement timeout")
                    check_protection()
                    if not target.desired:
                        stats["stream_symbols"] = 0
                        pending = None
                        transport = True
                        await ws.close(code=1000, reason="No candidates or holdings")
                        break
                    if not adaptive and not injected and tick - started >= duration / 2:
                        injected = True
                        stats["faults"].append(
                            {"kind": "controlled_disconnect", "at": clock()}
                        )
                        transport = True
                        await ws.close(code=1000, reason="Controlled integration test")
                        transport = False
                        record("controlled_disconnect")
                        break
                    if (
                        target.desired != selected
                        and pending is None
                        and tick - declaration_at >= 1
                    ):
                        selected = list(target.desired)
                        protected_at_declaration = set(target.protected())
                        expected = subscription_topics(stream_market, selected)
                        request_number += 1
                        pending = f"req-{request_number}"
                        subscription = json.dumps([
                            {"id": pending}, *declaration(stream_market, selected),
                        ])
                        old_symbols = stats["stream_symbols"]
                        stats["stream_symbols"] = sum(
                            symbol not in suppressed
                            and f"orderbook:{stream_market}:{symbol}" in accepted
                            for symbol in selected
                        )
                        known.update(expected)
                        transport = True
                        declaration_at = tick
                        await ws.send(subscription)
                    transport = True
                    if ping_at is not None and tick - ping_at > 20:
                        raise TimeoutError("Application pong timeout")
                    if tick >= next_ping:
                        await ws.send("PING")
                        ping_at, next_ping = tick, tick + 60
                    try:
                        wire = await asyncio.wait_for(ws.recv(), 0.25)
                    except TimeoutError:
                        transport = False
                        continue
                    if time.monotonic() > deadline:
                        break
                    if pending is not None and time.monotonic() - declaration_at > 20:
                        stats["stream_coverage_problem"] = "ack_timeout"
                        raise TimeoutError("Subscription acknowledgement timeout")
                    transport = False
                    check_protection()
                    received = clock()
                    try:
                        message = json.loads(wire)
                    except (ValueError, RecursionError):
                        raise rejected_frame(wire, received, "invalid_json") from None
                    if not isinstance(message, dict):
                        raise rejected_frame(wire, received, "non_object")
                    kind = message.get("type")
                    if kind == "subscriptions":
                        if pending is None or message.get("id") != pending:
                            raise rejected_frame(wire, received, "subscription_id_mismatch")
                        try:
                            accepted, refused = acknowledgement(message, expected)
                        except (TypeError, ValueError) as error:
                            raise rejected_frame(wire, received, str(error)) from None
                        acknowledged, pending = True, None
                        suppressed.update(topic.rsplit(":", 1)[1] for topic in refused)
                        healthy = [symbol for symbol in selected if symbol not in suppressed]
                        stats["stream_symbols"] = len(healthy)
                        usable_on_connection = bool(healthy)
                        if healthy:
                            stats["stream_usable_ack_seen"] = True
                            stats["stream_coverage_problem"] = None
                        else:
                            stats["stream_coverage_problem"] = "no_usable_symbols"
                        if refused:
                            reasons = stats.setdefault("subscription_rejection_codes", {})
                            for reason in refused.values():
                                reasons[reason] = reasons.get(reason, 0) + 1
                            stats["rejected_topics"] = stats.get("rejected_topics", 0) + len(refused)
                        stats["acks"].append(
                            {
                                "at": clock(),
                                "connection": stats["connections"],
                                "symbols": healthy,
                                "protected": sorted(target.protected()),
                                "protected_at_declaration": sorted(protected_at_declaration),
                            }
                        )
                        record("subscription_ack", symbols=healthy)
                        try:
                            check_protection()
                        except ApiError:
                            rejected_frame(wire, received, "protected_subscription_rejected")
                            raise
                    elif kind == "pong":
                        ping_at = None
                    elif kind == "message":
                        # A rejected market message leaves the subscription state intact.
                        topic = message.get("topic")
                        reason = None
                        if not isinstance(topic, str) or topic not in known:
                            reason = "unexpected_topic"
                        elif not acknowledged:
                            reason = "before_first_ack"
                        elif pending is not None and topic in expected and topic not in accepted:
                            reason = "awaiting_topic_ack"
                        elif topic.rsplit(":", 1)[1] in suppressed:
                            reason = "rejected_symbol"
                        elif topic not in accepted or (
                            pending is not None and topic not in expected
                        ):
                            reason = "late_removed_topic"
                        if reason:
                            counts = stats.setdefault("ignored_market_frames", {})
                            counts[reason] = counts.get(reason, 0) + 1
                            if counts[reason] == 1:
                                rejected_frame(wire, received, reason)
                            continue
                        assert isinstance(topic, str)
                        frame: dict[str, Any] = {"received_at": received, "frame": message}
                        stats["market_messages"] = stats.get("market_messages", 0) + 1
                        if topic.startswith(f"orderbook:{stream_market}:"):
                            symbol = topic.rsplit(":", 1)[1]
                            data = message.get("data")
                            if not isinstance(data, dict):
                                rejected_frame(wire, received, "invalid_orderbook_data")
                                continue
                            try:
                                observation = gateway.ingest_book(
                                    market, symbol, data,
                                    received_time=received,
                                )
                            except ApiError as error:
                                record("stream_symbol_failure", symbol=symbol, code=error.code)
                            else:
                                frame["published_sequence"] = observation.published_sequence
                                frame["source_identity"] = observation.source_identity
                                target.publish(
                                    "book", (symbol, observation.payload), received=received
                                )
                        raw.write(json.dumps(frame) + "\n")
                    elif kind == "error":
                        detail = message.get("error")
                        provider_code = "other"
                        if (
                            isinstance(detail, dict)
                            and isinstance(detail.get("message"), str)
                            and isinstance(detail.get("code"), str)
                            and detail["code"] in (
                                "wrong-format", "no-type", "invalid-type", "no-codes",
                                "too-many-topics", "too-many", "rate-limit-exceeded",
                                "internal-error", "auth-revoked", "server-shutdown",
                            )
                            and ("id" not in message or isinstance(message["id"], str))
                        ):
                            provider_code = detail["code"]
                        if provider_code == "auth-revoked":
                            rejected_frame(wire, received, "auth-revoked", provider_code)
                            raise ApiError("Stream authorization revoked", code="auth-revoked")
                        if provider_code == "server-shutdown":
                            rejected_frame(wire, received, "server-shutdown", provider_code)
                            transport = True
                            raise ConnectionAbortedError("Provider shut down the stream")
                        if (pending is not None and message.get("id") == pending
                                and provider_code != "other"):
                            pending = None
                            stats["stream_symbols"] = old_symbols
                            record("declaration_failed", code=provider_code)
                            if expected - accepted or suppressed.intersection(selected):
                                stats["stream_coverage_problem"] = "declaration_failed"
                            check_protection()
                            continue
                        rejected_frame(wire, received, "provider_error", provider_code)
                        raise ApiError("Provider rejected stream request", code="provider_error")
                    elif not isinstance(kind, str) or not kind:
                        raise rejected_frame(wire, received, "unknown_type")
                    else:
                        count = stats.get("unknown_frames", 0) + 1
                        stats["unknown_frames"] = count
                        if count == 1:
                            rejected_frame(wire, received, "unknown_type")
                transport = True
        except InvalidStatus as error:
            status = error.response.status_code
            audit.report_exception(
                "provider_adapter", "websocket_handshake_failed", error,
                {"market": market, "http_status": status},
                severity="warning" if status in (429, 503) else "error",
            )
            if not adaptive or status not in (429, 503):
                raise
            record("connection_failure", **error_details(error, token))
            raise ApiError(
                "WebSocket handshake temporarily unavailable",
                status=status,
                code="cooldown",
                retry_at=websocket_retry_at(
                    error.response.headers.get_all("Retry-After"), time.time()
                ),
            ) from error
        except (ConnectionClosed, OSError) as error:
            # Storage, publication and evidence failures retain their local identity.
            if not transport:
                raise
            if (not usable_on_connection or pending is not None) and not stats.get(
                "stream_coverage_problem"
            ):
                stats["stream_coverage_problem"] = "connection_failed"
            audit.report_exception(
                "provider_adapter", "websocket_disconnected", error,
                {"market": market}, severity="warning",
            )
            record("connection_failure", **error_details(error, token))
        finally:
            stats["stream_symbols"] = 0
            if (
                pending is not None and time.monotonic() >= deadline
                and deadline - declaration_at > 20
            ):
                stats["stream_coverage_problem"] = "ack_timeout"
        if time.monotonic() < deadline:
            delay = min(2.0, max(0.0, deadline - time.monotonic()))
            record("reconnect_backoff", seconds=delay)
            await asyncio.sleep(delay)
