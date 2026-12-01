"""Offline transport checks for the public WebSocket specification."""

import io
import os
import unittest
import urllib.error
import urllib.request
from email.message import Message
from typing import Any
from unittest.mock import patch
from urllib.response import addinfourl

from tools import probe_toss_websocket as probe


class PublicSpecTests(unittest.TestCase):
    def setUp(self) -> None:
        self.requests: list[tuple[str, float]] = []
        self.stream = io.BytesIO()
        self.headers = Message()

    def serve(self, data: bytes, status: int = 200) -> bytes:
        self.stream = io.BytesIO(data)

        def receive(handler: Any, request: Any) -> Any:
            self.requests.append((request.full_url, request.timeout))
            self.assertFalse(request.has_proxy())
            self.assertFalse(request.has_header("Authorization"))
            response: Any = addinfourl(self.stream, self.headers, request.full_url, status)
            response.msg = "synthetic reason"
            return response

        with patch.object(urllib.request.HTTPSHandler, "https_open", receive):
            return probe.read_spec()

    def test_valid_direct_request_ignores_proxy_discovery(self) -> None:
        with (
            patch.dict(os.environ, {"HTTPS_PROXY": "http://proxy.invalid:8080"}),
            patch("urllib.request.getproxies", side_effect=AssertionError("proxy discovery")),
        ):
            self.assertEqual(self.serve(b'{"info":{}}'), b'{"info":{}}')
        self.assertEqual(self.requests, [(probe.SPEC, 15)])
        self.assertTrue(self.stream.closed)

    def test_exact_limit_and_bounded_oversize_read(self) -> None:
        limit = probe.SPEC_MAX_BYTES
        self.assertEqual(len(self.serve(b"x" * limit)), limit)
        with self.assertRaisesRegex(OSError, "size limit"):
            self.serve(b"x" * (limit + 1))
        self.assertTrue(self.stream.closed)
        with patch("urllib.request.OpenerDirector.open") as opened:
            response = opened.return_value.__enter__.return_value
            response.status = 200
            response.headers = {}
            response.read.return_value = b"ok"
            self.assertEqual(probe.read_spec(), b"ok")
            response.read.assert_called_once_with(limit + 1)

    def test_redirect_refused_before_second_request(self) -> None:
        self.headers["Location"] = "https://redirect.invalid/spec"
        with self.assertRaises(OSError) as failure:
            self.serve(b"private response body", 302)
        self.assertNotIn("private", str(failure.exception))
        self.assertEqual(self.requests, [(probe.SPEC, 15)])
        self.assertTrue(self.stream.closed)

    def test_failure_does_not_expose_response_or_return_partial_bytes(self) -> None:
        for status in (403, 500, 206):
            with self.subTest(status=status), self.assertRaises(OSError) as failure:
                self.serve(b"synthetic-private", status)
            self.assertNotIn("synthetic-private", str(failure.exception))
            self.assertTrue(self.stream.closed)
        self.headers["Content-Length"] = "30"
        with self.assertRaises(OSError):
            self.serve(b"short")
        self.assertTrue(self.stream.closed)
        with (
            patch("urllib.request.HTTPSHandler.https_open",
                  side_effect=urllib.error.URLError("synthetic-private")),
            self.assertRaises(OSError) as failure,
        ):
            probe.read_spec()
        self.assertNotIn("synthetic-private", str(failure.exception))
