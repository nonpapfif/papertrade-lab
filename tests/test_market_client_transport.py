"""Offline boundary and error-path checks for the shared REST client."""

import gzip
import http.client
import io
import os
import unittest
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path
from typing import ClassVar
from unittest.mock import Mock, patch

from papertrade import api
from papertrade.core import Settings


class Response(io.BytesIO):
    headers: ClassVar[dict[str, str]] = {}
    status = 200

    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.read_sizes: list[int | None] = []

    def read(self, size: int | None = -1) -> bytes:
        self.read_sizes.append(size)
        return super().read(size)


class TransportTests(unittest.TestCase):
    limit = 128

    def setUp(self) -> None:
        self.settings = Settings(Path("."), {"limits": {"minimum_request_interval": 0}})

    def test_production_limit(self) -> None:
        self.assertEqual(api.MAX_RESPONSE_BYTES, 67_108_864)

    def test_direct_opener(self) -> None:
        with (
            patch.dict(os.environ, {"HTTPS_PROXY": "http://env.invalid"}),
            patch(
                "urllib.request.getproxies", return_value={"https": "http://system.invalid"}
            ) as lookup,
        ):
            opener = api.MarketClient(self.settings).opener
            handlers = vars(opener)["handlers"]
        lookup.assert_not_called()
        self.assertFalse(any(isinstance(h, urllib.request.ProxyHandler) for h in handlers))
        self.assertTrue(any(isinstance(h, api.NoRedirect) for h in handlers))
        self.assertTrue(any(isinstance(h, urllib.request.HTTPSHandler) for h in handlers))

    def test_exact_boundaries_and_padding(self) -> None:
        plain = b"{}".ljust(self.limit)
        member = gzip.compress(b"{}")
        for data in (
            plain,
            gzip.compress(plain),
            member.ljust(self.limit, b"\0"),
            gzip.compress(b"{") + b"\0" * 5 + gzip.compress(plain[1:]),
        ):
            with (
                self.subTest(data=data),
                patch.object(api, "MAX_RESPONSE_BYTES", self.limit, create=True),
            ):
                response = Response(data)
                self.assertEqual(api.MarketClient._payload(response), {})
                self.assertEqual(response.read_sizes, [self.limit + 1])

    def test_oversized_success(self) -> None:
        plain = b'{"private":true}'.ljust(self.limit + 1)
        for data in (
            plain,
            gzip.compress(plain),
            gzip.compress(b"{}").ljust(self.limit + 1, b"\0"),
            gzip.compress(b"{") + gzip.compress(plain[1:]),
            gzip.compress(b"{}".ljust(8192)),
        ):
            for method, path in (("GET", "/api/v1/prices"), ("POST", "/oauth2/token")):
                with self.subTest(data=data, method=method):
                    response = Response(data)
                    client = api.MarketClient(self.settings)
                    opener = Mock()
                    opener.open.return_value = response
                    client.opener = opener
                    with (
                        patch.object(api, "MAX_RESPONSE_BYTES", self.limit, create=True),
                        patch.object(client, "access_token", return_value="fixture"),
                        patch.object(client, "_invalidate_token") as refresh,
                        self.assertRaises(api.ApiError) as caught,
                    ):
                        client._request(method, path)
                    error = caught.exception
                    self.assertEqual((error.status, error.code), (200, "invalid_response"))
                    self.assertFalse(api.retryable_feed_failure(error.status, error.code))
                    self.assertIsNone(error.retry_at)
                    self.assertNotIn("private", str(error))
                    self.assertTrue(response.closed)
                    self.assertEqual(response.read_sizes, [self.limit + 1])
                    opener.open.assert_called_once()
                    refresh.assert_not_called()

    def test_invalid_gzip(self) -> None:
        member = gzip.compress(b"{}".ljust(self.limit))
        bad_crc = bytearray(member)
        bad_crc[-8] ^= 1
        for data in (
            bad_crc,
            member[:-1],
            member + b"junk",
            member + b"\0junk",
            member + gzip.compress(b"")[:-1],
        ):
            with (
                self.subTest(data=data),
                patch.object(api, "MAX_RESPONSE_BYTES", self.limit, create=True),
                self.assertRaises((OSError, EOFError)),
            ):
                api.MarketClient._payload(Response(bytes(data)))

    def test_short_http_body_with_valid_json_prefix(self) -> None:
        socket = Mock()
        socket.makefile.return_value = io.BytesIO(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n{}")
        with http.client.HTTPResponse(socket) as response:
            response.begin()
            with self.assertRaises((EOFError, http.client.IncompleteRead)):
                api.MarketClient._payload(response)

    def test_oversized_http_errors(self) -> None:
        body = b'{"error":{"code":"private","requestId":"private"}}'.ljust(self.limit + 1)
        for status in (401, 403, 429, 500, 502, 503, 504):
            with self.subTest(status=status):
                audit = Mock()
                client = api.MarketClient(self.settings, audit)
                headers = Message()
                headers["Retry-After"] = "41"
                headers["X-Request-Id"] = "fixture"
                opener = Mock()
                count = 2 if status == 401 else 1
                bodies = [Response(body if i == 0 else gzip.compress(body)) for i in range(count)]
                opener.open.side_effect = [
                    urllib.error.HTTPError("https://fixture.invalid", status, "", headers, stream)
                    for stream in bodies
                ]
                client.opener = opener
                with (
                    patch.object(api, "MAX_RESPONSE_BYTES", self.limit, create=True),
                    patch.object(client, "access_token", return_value="fixture"),
                    patch.object(client, "_invalidate_token") as refresh,
                    patch.object(client, "_reserve"),
                    patch("papertrade.api.time.time", return_value=1000),
                    self.assertRaises(api.ApiError) as caught,
                ):
                    client._request("GET", "/api/v1/prices")
                error = caught.exception
                self.assertEqual((error.status, error.code), (status, "http_error"))
                self.assertEqual(opener.open.call_count, count)
                self.assertEqual(refresh.call_count, count - 1)
                self.assertNotIn("private", str(error))
                self.assertEqual(audit.call_args.args[0]["request_id"], "fixture")
                self.assertEqual(audit.call_args.args[0]["rate_limit"]["Retry-After"], "41")
                if status != 401:
                    self.assertEqual(error.retry_at, 1000.05 + (300 if status == 403 else 41))
                for stream in bodies:
                    self.assertEqual(stream.read_sizes, [self.limit + 1])
                    self.assertTrue(stream.closed)
