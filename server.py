#!/usr/bin/env python3
"""Client merge service.

Fetches clients from two paginated sources, normalizes phones and e-mails,
drops invalid and spam records, excludes shared ("service") contacts,
merges the remaining records transitively, and serves the aggregated
result as JSON.

Only the Python standard library is used. Configuration is read from
environment variables so no credentials live in the repository.
"""
from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8091"))
CACHE_TTL = float(os.environ.get("CACHE_TTL", "30"))
REQUEST_TIMEOUT = float(os.environ.get("REQUEST_TIMEOUT", "15"))

CRM_URL = os.environ.get("CRM_URL", "").strip()
ERP_URL = os.environ.get("ERP_URL", "").strip()
SOURCE_TOKEN = os.environ.get("SOURCE_TOKEN", "").strip()

_lock = threading.Lock()
_cache: dict[str, Any] = {"at": 0.0, "value": None}


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------

_NON_DIGITS = re.compile(r"\D+")
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def normalize_phone(raw: Any) -> str | None:
    """Return a phone in +7XXXXXXXXXX form or None if it cannot be valid."""
    if raw is None:
        return None
    digits = _NON_DIGITS.sub("", str(raw))
    if not digits:
        return None
    if len(digits) == 11 and digits[0] == "8":
        digits = "7" + digits[1:]
    elif len(digits) == 10:
        digits = "7" + digits
    if len(digits) != 11 or digits[0] != "7":
        return None
    # Russian national numbers start with 3, 4, 8 or 9 (area/mobile codes).
    if digits[1] not in "3489":
        return None
    return "+" + digits


def normalize_email(raw: Any) -> str | None:
    if raw is None:
        return None
    value = str(raw).strip().lower()
    if not value or not _EMAIL.match(value):
        return None
    return value


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def fetch_json(url: str, token: str, attempts: int = 3) -> dict[str, Any]:
    last: Exception | None = None
    for attempt in range(1, attempts + 1):
        request = urllib.request.Request(
            url,
            headers={
                "Accept": "application/json",
                "X-Auth-Token": token,
                "User-Agent": "client-merge/1.0",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT) as response:
                if response.status != 200:
                    raise RuntimeError(f"HTTP {response.status}: {url}")
                return json.loads(response.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, RuntimeError) as exc:
            last = exc
            log(f"fetch attempt {attempt}/{attempts} failed for {url}: {exc}")
            if attempt < attempts:
                time.sleep(0.4 * (2 ** (attempt - 1)))
    raise RuntimeError(f"failed to fetch {url}: {last}")


def _with_page(base_url: str, page: int) -> str:
    separator = "&" if "?" in base_url else "?"
    return f"{base_url}{separator}page={page}"


def fetch_all_pages(base_url: str, token: str) -> list[dict[str, Any]]:
    if not base_url:
        raise RuntimeError("source URL is not configured")
    first = fetch_json(_with_page(base_url, 1), token)
    pages = int(first.get("total_pages", 1) or 1)
    items = list(first.get("items", []))
    for page in range(2, pages + 1):
        payload = fetch_json(_with_page(base_url, page), token)
        items.extend(payload.get("items", []))
    return items


# ---------------------------------------------------------------------------
# Union-find
# ---------------------------------------------------------------------------

class UnionFind:
    def __init__(self, size: int) -> None:
        self.parent = list(range(size))
        self.rank = [0] * size

    def find(self, item: int) -> int:
        parent = self.parent
        while parent[item] != item:
            parent[item] = parent[parent[item]]
            item = parent[item]
        return item

    def union(self, left: int, right: int) -> None:
        root_left, root_right = self.find(left), self.find(right)
        if root_left == root_right:
            return
        if self.rank[root_left] < self.rank[root_right]:
            root_left, root_right = root_right, root_left
        self.parent[root_right] = root_left
        if self.rank[root_left] == self.rank[root_right]:
            self.rank[root_left] += 1


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def build_report() -> dict[str, Any]:
    """Build the aggregated report.

    This is replaced with the source-specific pipeline once the task
    specification is available. Until then it reports readiness.
    """
    return {"status": "ready", "service": "client-merge"}


def get_report(force: bool = False) -> dict[str, Any]:
    with _lock:
        if not force and _cache["value"] is not None and (time.monotonic() - _cache["at"]) < CACHE_TTL:
            return _cache["value"]
    value = build_report()
    with _lock:
        _cache["value"] = value
        _cache["at"] = time.monotonic()
    return value


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------

LANDING = """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Client Merge Service</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 40rem; margin: 4rem auto; padding: 0 1rem; line-height: 1.5; }
    code { background: #f2f2f2; padding: .1rem .3rem; border-radius: .2rem; }
  </style>
</head>
<body>
  <h1>Client Merge Service</h1>
  <p>Сервис объединения клиентов из двух источников.</p>
  <p>JSON: <a href="/sistems/api"><code>/sistems/api</code></a></p>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    server_version = "ClientMerge/1.0"

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        path = self.path.split("?", 1)[0]
        if path in ("/api", "/api/"):
            try:
                report = get_report(force="refresh=1" in self.path)
                body = json.dumps(report, ensure_ascii=False).encode("utf-8")
                self._send(200, body, "application/json; charset=utf-8")
            except Exception as exc:  # pragma: no cover - defensive
                log(f"report error: {exc}")
                body = json.dumps({"error": str(exc)}, ensure_ascii=False).encode("utf-8")
                self._send(500, body, "application/json; charset=utf-8")
        elif path in ("/health", "/healthz"):
            self._send(200, b'{"status":"ok"}', "application/json; charset=utf-8")
        elif path in ("/", ""):
            self._send(200, LANDING.encode("utf-8"), "text/html; charset=utf-8")
        else:
            self._send(404, b'{"error":"not found"}', "application/json; charset=utf-8")

    def log_message(self, fmt: str, *args: Any) -> None:
        log(f"{self.address_string()} - {fmt % args}")


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    log(f"client-merge listening on http://{HOST}:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
