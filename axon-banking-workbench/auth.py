"""AWC token exchange and explicit direct-JWT authentication."""

import base64
import json
import math
import os
import ssl
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener

_lock = threading.Lock()
_cached_token = None
_cache_key = None
_expires_at = 0


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def access_token():
    mode = os.environ.get("AXON_AUTH_MODE", "access_key").lower()
    if mode == "jwt":
        token = os.environ.get("TRINO_TOKEN")
        if not token:
            raise ValueError("TRINO_TOKEN is required for JWT authentication")
        return token
    if mode != "access_key":
        raise ValueError("AXON_AUTH_MODE must be access_key or jwt")

    url = os.environ.get("AWC_CONSOLE_URL", "")
    client_id = os.environ.get("AWC_CLIENT_ID")
    client_secret = os.environ.get("AWC_CLIENT_SECRET")
    if not all((url, client_id, client_secret)):
        raise ValueError("AWC_CONSOLE_URL, AWC_CLIENT_ID and AWC_CLIENT_SECRET are required")
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password
            or parsed.path not in ("", "/") or parsed.query or parsed.fragment):
        raise ValueError("AWC_CONSOLE_URL must be an HTTPS console origin without a path")

    global _cached_token, _cache_key, _expires_at
    with _lock:
        cache_key = (url, client_id, client_secret, os.environ.get("AWC_CA_BUNDLE"))
        if _cached_token and _cache_key == cache_key and time.monotonic() < _expires_at:
            return _cached_token
        form = urlencode({"grant_type": "client_credentials"}).encode()
        basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
        request = Request(url.rstrip("/") + "/api/v1/auth/access-keys/token", data=form,
                          headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json",
                                   "Authorization": f"Basic {basic}"})
        context = ssl.create_default_context(cafile=os.environ.get("AWC_CA_BUNDLE") or None)
        opener = build_opener(HTTPSHandler(context=context), NoRedirect())
        try:
            with opener.open(request, timeout=30) as response:
                body = response.read(65537)
                if len(body) > 65536:
                    raise ValueError("Token response too large")
                payload = json.loads(body)
        except (HTTPError, URLError, TimeoutError, OSError, ValueError) as exc:
            raise RuntimeError("AWC token exchange failed; check console URL, credentials, network and CA trust") from exc
        if not isinstance(payload, dict):
            raise RuntimeError("AWC token exchange returned an invalid response")
        token, expires = payload.get("access_token"), payload.get("expires_in")
        if not isinstance(token, str) or not token or isinstance(expires, bool) or not isinstance(expires, (int, float)) or not math.isfinite(expires) or expires <= 0:
            raise RuntimeError("AWC token exchange returned an invalid response")
        _cached_token = token
        _cache_key = cache_key
        _expires_at = time.monotonic() + max(0, expires - 60)
        return token
