"""Shared market access, metadata and incident contracts."""
import gzip
import io
import json
import os
import sqlite3
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from datetime import UTC, datetime
from email.message import Message
from http.client import HTTPMessage
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock, PropertyMock, patch

from papertrade.ai import codex_environment, parse_codex_events, sandbox_profile
from papertrade.api import (
    BASE_URL,
    ApiError,
    MarketClient,
    NoRedirect,
    private_json,
    secret_file,
    validate_request,
)
from papertrade.audit import Audit
from papertrade.core import SafetyError, Settings, decimal
from tools.probe_toss_websocket import connect_market_stream

ROOT = Path(__file__).resolve().parents[1]
AT = datetime(2026, 11, 2, tzinfo=UTC)


class SharedChecks(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.settings = Settings(self.root, {"limits": {"minimum_request_interval": 0.01}})

    def audit_store(self) -> MagicMock:
        path = self.root / "fixture.sqlite3"
        db = sqlite3.connect(path)
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE incidents(id TEXT PRIMARY KEY, component, code, state, first_at,
                                   last_at, occurrences INTEGER, retry_at, data);
            CREATE TABLE rate_limits(name TEXT PRIMARY KEY, next_at REAL, interval REAL,
                                     failures INTEGER DEFAULT 0, data);
        """)
        return MagicMock(path=path, db=db, role="fixture", transaction=lambda **kwargs: db)

    def test_codex_environment_limits_inherited_variables(self) -> None:
        with patch.dict(os.environ, {"LANG": "C", "FIXTURE_PRIVATE": "private"}, clear=True):
            self.assertEqual(codex_environment(), {"LANG": "C"})

    def test_codex_metadata_is_not_misclassified_as_an_action(self) -> None:
        events = (
            '{"type":"item.completed","item":{"type":"plan","steps":[]}}\n'
            '{"type":"item.completed","item":{"type":"agent_message","text":"{}"}}\n'
            '{"type":"turn.completed","usage":{"input_tokens":100,"output_tokens":10}}'
        )
        usage, text, actions = parse_codex_events(events)
        self.assertEqual(text, "{}")
        assert usage is not None
        self.assertEqual(usage["input_tokens"], 100)
        self.assertEqual(actions, [])

    def test_codex_tool_actions_remain_rejected(self) -> None:
        _usage, _text, actions = parse_codex_events(
            '{"type":"item.completed","item":{"type":"command_execution"}}'
        )
        self.assertEqual(actions, ["command_execution"])

    def test_order_related_paths_are_rejected_before_any_network(self) -> None:
        client = MarketClient(self.settings)
        client.opener = MagicMock()
        for method, path in [
            ("GET", "/api/v1/accounts"),
            ("GET", "/api/v1/personal-events"),
            ("GET", "/api/v1/holdings"),
            ("GET", "/api/v1/orders"),
            ("POST", "/api/v1/orders"),
            ("DELETE", "/api/v1/orders/1"),
            ("GET", "/api/v1/conditional-orders"),
            ("GET", "/api/v1/order-info"),
            ("POST", "/api/v1/orderbook"),
            ("GET", "/api/v1/stocks/../orders/warnings"),
            ("GET", "/api/v1/stocks/%2e%2e/warnings"),
            ("GET", "https://another-host.example/api/v1/prices"),
            ("GET", "/api/v1/prices?redirect=/orders"),
        ]:
            with self.subTest(method=method, path=path), self.assertRaises(SafetyError):
                client._request(method, path)
        client.opener.open.assert_not_called()

    def test_only_auth_post_and_market_gets_are_allowed(self) -> None:
        self.assertEqual(BASE_URL, "https://openapi.tossinvest.com")
        for method, path in [
            ("POST", "/oauth2/token"),
            ("GET", "/api/v1/prices"),
            ("GET", "/api/v1/orderbook"),
            ("GET", "/api/v1/stocks/NVDA/warnings"),
            ("GET", "/api/v1/stocks/A005930/investor-trading"),
            ("GET", "/api/v1/stocks/NVDA/investor-trading"),
            ("GET", "/api/v1/stocks/BRK.B/investor-trading"),
            ("GET", "/api/v1/stocks/BRK.B/warnings"),
            ("GET", "/api/v1/stocks/.A/warnings"),
        ]:
            validate_request(method, path)

    def test_investor_trading_path_is_get_only_with_a_valid_symbol(self) -> None:
        for method, path in [
            ("POST", "/api/v1/stocks/A005930/investor-trading"),
            ("PUT", "/api/v1/stocks/A005930/investor-trading"),
            ("DELETE", "/api/v1/stocks/A005930/investor-trading"),
            ("GET", "/api/v1/stocks/A005930/investor-trading/extra"),
            ("GET", "/api/v1/stocks//investor-trading"),
            ("GET", "/api/v1/stocks/../orders/investor-trading"),
            ("GET", "/api/v1/stocks/%2e%2e/investor-trading"),
            ("GET", "/api/v1/stocks/A005930/orders"),
            ("GET", "/api/v1/stocks/./investor-trading"),
            ("GET", "/api/v1/stocks/../investor-trading"),
            ("GET", "/api/v1/stocks/.../investor-trading"),
            ("GET", "/api/v1/stocks/./warnings"),
            ("GET", "/api/v1/stocks/../warnings"),
            ("GET", "/api/v1/stocks/.../warnings"),
            ("GET", "/api/v1/stocks/" + "A" * 25 + "/investor-trading"),
            ("GET", "/api/v1/stocks/A005930/investor-trading?x=1"),
            ("GET", "/api/v1/accounts/investor-trading"),
            ("GET", "/api/v1/orders/investor-trading"),
        ]:
            with self.subTest(method=method, path=path), self.assertRaises(SafetyError):
                validate_request(method, path)

    def test_redirects_cannot_forward_credentials(self) -> None:
        handler: urllib.request.HTTPRedirectHandler = NoRedirect()
        request = urllib.request.Request("https://fixture.invalid")
        with io.BytesIO() as response:
            redirect = handler.redirect_request(
                request, response, 302, "", HTTPMessage(), "https://x"
            )
        self.assertIsNone(redirect)

    def test_secret_mode_and_symlink_checks(self) -> None:
        path = self.root / "secret"
        path.write_text("fixture-secret\n")
        path.chmod(0o600)
        self.assertEqual(secret_file(path), "fixture-secret")
        path.chmod(0o644)
        with self.assertRaises(SafetyError):
            secret_file(path)
        link = self.root / "link"
        link.symlink_to(path)
        with self.assertRaises(SafetyError):
            secret_file(link)

    def test_private_cache_has_mode_600(self) -> None:
        path = self.root / "token.json"
        private_json(path, {"access_token": "fixture"})
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_non_finite_numbers_are_rejected(self) -> None:
        for value in ("NaN", "Infinity", "-Infinity"):
            with self.assertRaises(SafetyError):
                decimal(value)

    def test_sandbox_protects_secret_and_state_paths(self) -> None:
        profile = sandbox_profile(
            Path("/usr/bin/true"), [self.root / "secrets", self.root / "state"]
        )
        self.assertIn("(deny process-exec)", profile)
        self.assertEqual(profile.count("(deny file-read*"), 2)

    def test_resource_caps_are_absent_from_configuration(self) -> None:
        loaded = Settings.load(ROOT)
        for key in (
            "daily_ai_calls",
            "daily_reported_tokens",
            "ai_timeout_seconds",
            "ai_input_bytes",
        ):
            self.assertNotIn(key, loaded.data["limits"])

    def test_incidents_recover_without_losing_original_history_or_secrets(self) -> None:
        self.store = self.audit_store()
        audit = Audit(self.store)
        key = audit.record(
            "http",
            "limit",
            {"group": "CHART", "authorization": "Bearer secret", "nested": {"api_key": "private"}},
            retry_at=AT.isoformat(),
        )
        audit.record("http", "limit", {"group": "CHART"})
        audit.recovered("http", group="CHART")
        row = self.store.db.execute("SELECT * FROM incidents").fetchone()
        self.assertEqual(row["id"], key)
        self.assertEqual(row["occurrences"], 2)
        self.assertEqual(row["state"], "recovered")
        events = str(self.store.event.call_args_list)
        self.assertEqual(self.store.event.call_count, 3)
        self.assertNotIn("secret", events)
        self.assertNotIn("private", events)

    def test_audit_falls_back_to_private_emergency_journal_when_db_fails(self) -> None:
        self.store = self.audit_store()
        self.store.db.close()
        Audit(self.store).record("db", "unavailable", {"symbol": "TEST"})
        path = self.root / "emergency-audit.jsonl"
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads(path.read_text())["code"], "unavailable")

    def test_429_cooldown_is_shared_and_success_recovers_incident(self) -> None:
        self.store = self.audit_store()
        client = MarketClient(self.settings, store=self.store)
        with (
            patch.object(client, "access_token", return_value="fixture"),
            patch("papertrade.api.time.sleep"),
        ):
            client.opener = MagicMock()
            headers = Message()
            headers["retry-after"] = "4"
            headers["x-ratelimit-limit"] = "1"
            client.opener.open.side_effect = urllib.error.HTTPError(
                "fixture",
                429,
                "limit",
                headers,
                io.BytesIO(b'{"error":{"code":"too-many-requests","requestId":"req-test"}}'),
            )
            with self.assertRaises(ApiError):
                client.get("/api/v1/candles", symbol="TEST")
            other = MarketClient(self.settings, store=self.store)
            with self.assertRaises(ApiError):
                other._reserve("MARKET_DATA_CHART")
            response = MagicMock()
            response.read.return_value = b'{"result":{"candles":[]}}'
            response.headers = {"X-RateLimit-Limit": "1", "X-RateLimit-Remaining": "1"}
            response.status = 200
            client.opener.open.side_effect = None
            client.opener.open.return_value.__enter__.return_value = response
            self.store.db.execute("UPDATE rate_limits SET next_at=0")
            client.get("/api/v1/candles", symbol="TEST")
        state = self.store.db.execute("SELECT state FROM incidents").fetchone()[0]
        self.assertEqual(state, "recovered")
        self.assertEqual(self.store.db.execute("SELECT failures FROM rate_limits").fetchone()[0], 0)

    def test_memory_token_expiry_and_401_trigger_one_refresh(self) -> None:
        directory = self.root / "secrets"
        directory.mkdir(mode=0o700)
        for key, value in (
            ("TOSS_CLIENT_ID", "fixture-id"),
            ("TOSS_CLIENT_SECRET", "fixture-secret"),
        ):
            path = directory / key
            path.write_text(value)
            path.chmod(0o600)
        client = MarketClient(self.settings)
        client.token = "expired"
        client.expires_at = time.time() - 1
        with (
            patch.object(
                Settings, "secrets_dir", new_callable=PropertyMock, return_value=directory
            ),
            patch.object(
                client, "_request", return_value={"access_token": "fresh", "expires_in": 3600}
            ) as request,
        ):
            self.assertEqual(client.access_token(), "fresh")
            self.assertEqual(client.access_token(), "fresh")
            request.assert_called_once()
        response = MagicMock()
        response.read.return_value = b'{"result":[]}'
        response.headers = {}
        response.status = 200
        client.opener = MagicMock()
        client.opener.open.side_effect = [
            urllib.error.HTTPError("fixture", 401, "unauthorized", Message(), io.BytesIO(b"{}")),
            MagicMock(__enter__=MagicMock(return_value=response)),
        ]
        with (
            patch.object(client, "access_token", side_effect=["old", "new"]) as access,
            patch.object(client, "_invalidate_token") as invalid,
            patch("papertrade.api.time.sleep"),
        ):
            client.get("/api/v1/prices", symbols="TEST")
        self.assertEqual(access.call_count, 2)
        invalid.assert_called_once()

    def test_gzip_market_response_is_decoded_before_validation(self) -> None:
        payload = MarketClient._payload(io.BytesIO(gzip.compress(b'{"result":[]}')))
        self.assertEqual(payload, {"result": []})

    def test_nonpositive_request_interval_is_rejected(self) -> None:
        (self.root / "settings.toml").write_text("[limits]\nminimum_request_interval = 0\n")
        with self.assertRaisesRegex(SafetyError, "pacing"):
            Settings.load(self.root)

    def test_stream_connection_explicitly_disables_proxies(self) -> None:
        options: dict[str, object] = {}

        class Connector:
            def __init__(self, url: str, **kwargs: object) -> None:
                options.update(kwargs)

        module = ModuleType("websockets.asyncio.client")
        vars(module)["connect"] = Connector
        with patch.dict("sys.modules", {"websockets.asyncio.client": module}):
            connect_market_stream("wss://fixture.invalid", "fixture")
        self.assertIn("proxy", options)
        self.assertIsNone(options["proxy"])
