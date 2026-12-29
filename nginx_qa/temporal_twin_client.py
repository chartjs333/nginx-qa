"""Bounded authenticated clients; never follow redirects or environment proxies."""
from pathlib import Path
import json
import ssl
import urllib.error
import urllib.parse
import urllib.request

from .temporal_twin import MAX_SNAPSHOT, TwinError, decode, require


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Client:
    def __init__(self, base, token_file, *, allow_plaintext=False, ca_file=None):
        u = urllib.parse.urlsplit(base)
        require(u.scheme == "https" or (allow_plaintext and u.scheme == "http"),
                "TLS_ENDPOINT_REQUIRED")
        require(u.hostname and not u.username and not u.password and not u.query and not u.fragment
                and u.path in ("", "/"), "INVALID_ENDPOINT")
        self.base = base.rstrip("/")
        self.token_file = Path(token_file)
        require(self.token_file.is_absolute(), "CONFIGURATION_REQUIRED")
        tls = ssl.create_default_context(cafile=ca_file)
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}),
                                                  NoRedirect(), urllib.request.HTTPSHandler(context=tls))

    def call(self, method, path, body=None, *, content_type="application/json"):
        require(path.startswith("/") and not path.startswith("//"), "INVALID_ENDPOINT")
        try:
            with self.token_file.open("rb") as f:
                token = f.read(16385).decode("ascii").strip()
            require(32 <= len(token) <= 16384 and not any(c.isspace() for c in token),
                    "CONFIGURATION_REQUIRED")
            data = json.dumps(body, allow_nan=False, separators=(",", ":")).encode() if body is not None else None
            req = urllib.request.Request(self.base + path, data=data, method=method,
                                         headers={"Authorization": "Bearer " + token,
                                                  "Content-Type": content_type, "Accept": "application/json"})
            with self.opener.open(req, timeout=10) as response:
                return decode(response.read(MAX_SNAPSHOT + 257), MAX_SNAPSHOT + 256)
        except urllib.error.HTTPError as exc:
            # Never relay response bodies/URLs/authorization headers to logs.
            code = exc.code
            exc.close()
            raise TwinError("REMOTE_REQUEST_REJECTED", code) from None
        except (OSError, UnicodeError):
            raise TwinError("REMOTE_UNAVAILABLE", 503) from None
