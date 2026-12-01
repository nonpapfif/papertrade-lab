"""Read-only authentication and process-local dispatch admission for historical data."""

from __future__ import annotations

import hashlib
import json
import math
import os
import stat
import threading
import time
import urllib.error
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit
from urllib.request import Request

from papertrade.api import MarketClient, secret_file
from papertrade.core import SafetyError, Settings

CACHE_ERROR = "Existing download authentication cache is unusable"
PROVIDER_ERROR = "Download authentication refused by provider"


class DownloadAuthError(SafetyError):
    pass


class Admission:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reason: str | None = None

    def stop(self, reason: str) -> DownloadAuthError:
        with self.lock:
            self.reason = self.reason or reason
            return DownloadAuthError(self.reason)

    def check(self, expiry: float | None = None) -> None:
        with self.lock:
            if expiry is not None and expiry <= time.time() + 120:
                self.reason = self.reason or CACHE_ERROR
            if self.reason:
                raise DownloadAuthError(self.reason)


class DownloadClient(MarketClient):
    def __init__(
        self,
        settings: Settings,
        admission: Admission | None = None,
        audit: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        super().__init__(settings, audit=audit)
        self.admission = admission or Admission()
        self.open_transport = self.opener.open
        self.opener.open = self._open  # type: ignore[method-assign,assignment]

    @staticmethod
    def group(path: str) -> str:
        if path == "/oauth2/token":
            raise DownloadAuthError(PROVIDER_ERROR)
        return MarketClient.group(path)

    def _open(self, request: Request, timeout: float) -> Any:
        if request.get_method() != "GET" or urlsplit(request.full_url).path == "/oauth2/token":
            raise DownloadAuthError(PROVIDER_ERROR)
        self.admission.check(self.expires_at)
        try:
            return self.open_transport(request, timeout=timeout)
        except urllib.error.HTTPError as error:
            if error.code in (401, 403):
                refusal = self.admission.stop(PROVIDER_ERROR)
                try:
                    path = urlsplit(request.full_url).path
                    group = self.group(path)
                    headers = dict(error.headers.items())
                    if error.code == 403:
                        headers["retry-after"] = "300"
                    retry_at = self._rate_result(group, headers, error.code == 403)
                    self.audit(
                        {
                            "method": "GET",
                            "path": path,
                            "group": group,
                            "status": error.code,
                            "code": "authentication_refused",
                            "attempt": 1,
                            "rate_limit": {
                                key: error.headers.get(key)
                                for key in (
                                    "X-RateLimit-Limit",
                                    "X-RateLimit-Remaining",
                                    "X-RateLimit-Reset",
                                    "Retry-After",
                                )
                            },
                            "retry_at": retry_at,
                        }
                    )
                except (ValueError, OSError, KeyboardInterrupt):
                    raise refusal from None
                finally:
                    try:
                        error.close()
                    except (ValueError, OSError, KeyboardInterrupt):
                        raise refusal from None
                raise refusal from None
            raise

    def _token_lock(self) -> Any:
        # Inherited issuance and invalidation both enter this before touching files.
        raise DownloadAuthError(PROVIDER_ERROR)

    def _invalidate_token(self) -> None:
        raise self.admission.stop(PROVIDER_ERROR)

    def access_token(self) -> str:
        self.admission.check()
        try:
            directory = self.settings.secrets_dir
            info = directory.lstat()
            if (
                not stat.S_ISDIR(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o700
            ):
                raise ValueError
            client_id = secret_file(directory / "TOSS_CLIENT_ID")
            cached = json.loads(secret_file(directory / "TOSS_ACCESS_TOKEN.json"))
            if not isinstance(cached, dict):
                raise TypeError
            expiry = cached.get("expires_at")
            token = cached.get("access_token")
            if (
                cached.get("client_digest") != hashlib.sha256(client_id.encode()).hexdigest()
                or isinstance(expiry, bool)
                or not isinstance(expiry, (int, float))
                or not math.isfinite(expiry)
                or not isinstance(token, str)
                or not token.isascii()
                or not token.isprintable()
                or not token
                or " " in token
            ):
                raise ValueError
            self.admission.check(expiry)
            self.expires_at = expiry
            return token
        except (ValueError, TypeError, OSError, OverflowError, SafetyError, RecursionError):
            raise self.admission.stop(CACHE_ERROR) from None
