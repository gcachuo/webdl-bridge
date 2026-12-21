"""Shared HTTP, URL validation, encoding, formatting, and deadline helpers."""

import base64
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_UA = "webdl-bridge/1.0"
DIRECT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def fmt_size(n):
    try:
        n = int(n)
    except Exception:
        return ""
    if n <= 0:
        return ""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.1f} {unit}" if unit in ("GB", "TB") else f"{int(n)} {unit}"
        n /= 1024.0
    return ""


def b64e(s):
    return base64.urlsafe_b64encode(s.encode()).decode().rstrip("=")


def b64d(s):
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4)).decode()


def ext_of(name):
    p = urllib.parse.urlparse(name).path if "://" in name else name
    _, ext = os.path.splitext(p.lower())
    return ext


def host_of(url):
    try:
        return (urllib.parse.urlparse(url).hostname or "").lower().lstrip("www.")
    except Exception:
        return ""


def bad_url_chars(text):
    """True if text contains spaces, ASCII controls, DEL, or backslash."""
    return any(ord(c) < 0x21 or ord(c) == 0x7F or c == "\\" for c in text)


def safe_log_host(raw_url):
    """Sanitized hostname for logs (only [a-z0-9.-], <=128 chars, never raises)."""
    try:
        host = (urllib.parse.urlparse(raw_url).hostname or "").lower()
    except Exception:
        return "?"
    clean = re.sub(r"[^a-z0-9.-]", "?", host)[:128]
    return clean or "?"


def parse_https_url(url, *, allow_query=True, check_bad_chars=True):
    """Parse and validate a strict HTTPS URL (no userinfo, no fragment, port None/443)."""
    if not isinstance(url, str) or not url:
        return None
    if check_bad_chars and bad_url_chars(url):
        return None
    try:
        u = urllib.parse.urlparse(url)
        if (
            u.scheme != "https"
            or u.username
            or u.password
            or u.fragment
            or u.port not in (None, 443)
        ):
            return None
        if not allow_query and u.query:
            return None
        return u
    except Exception:
        return None


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a):
        return None


class DeadlineExceeded(Exception):
    """Raised when a cooperative deadline has already expired before I/O."""


def check_deadline(deadline, *, clock=time.monotonic):
    remaining = deadline - clock()
    if remaining <= 0:
        raise DeadlineExceeded()
    return remaining


def http_get_bounded(
    url,
    timeout,
    max_bytes,
    headers=None,
    *,
    ua=DIRECT_UA,
    opener_factory=None,
):
    """GET without redirects; returns (status, headers, body) with bounded read.
    Reads body only for 200 (no Range) or 206 (with Range); otherwise empty body."""
    op = (opener_factory or urllib.request.build_opener)(NoRedirect)
    req = urllib.request.Request(url, headers={"User-Agent": ua, **(headers or {})})
    want = 206 if any(k.lower() == "range" for k in (headers or {})) else 200
    try:
        r = op.open(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        try:
            return e.code, e.headers, b""
        finally:
            e.close()
    try:
        if r.status != want:
            return r.status, r.headers, b""
        body = r.read(max_bytes if want == 206 else max_bytes + 1)
        return r.status, r.headers, body
    finally:
        r.close()


def http_get_deadline(
    url,
    deadline,
    max_bytes,
    *,
    headers=None,
    cap_timeout=None,
    http_get_fn=http_get_bounded,
    clock=time.monotonic,
):
    """Execute bounded GET respecting cooperative deadline; raises DeadlineExceeded."""
    remaining = check_deadline(deadline, clock=clock)
    timeout = min(remaining, cap_timeout) if cap_timeout is not None else remaining
    return http_get_fn(url, timeout, max_bytes, headers=headers)


def http_get(url, timeout=30, headers=None, *, ua=DEFAULT_UA):
    req = urllib.request.Request(url, headers={"User-Agent": ua, **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def http_get_noredirect(url, timeout=30, *, ua=DEFAULT_UA):
    op = urllib.request.build_opener(NoRedirect)
    req = urllib.request.Request(url, headers={"User-Agent": ua})
    try:
        r = op.open(req, timeout=timeout)
        r.close()
        return None
    except urllib.error.HTTPError as e:
        if e.code in (301, 302, 303, 307, 308):
            return e.headers.get("Location")
        raise


def http_post_form(url, form, timeout=30, headers=None, *, ua=DEFAULT_UA):
    data = urllib.parse.urlencode(form).encode()
    hdrs = {
        "User-Agent": ua,
        "Content-Type": "application/x-www-form-urlencoded",
        **(headers or {}),
    }
    req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        body = e.read()
        log(f"HTTP {e.code} POST {url}: {body[:200]}")
        return e.code, body


def http_post_json(url, payload, timeout=30, headers=None, *, ua=DEFAULT_UA):
    data = json.dumps(payload).encode()
    hdrs = {
        "User-Agent": ua,
        "Content-Type": "application/json",
        **(headers or {}),
    }
    req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        body = e.read()
        log(f"HTTP {e.code} POST {url}: {body[:200]}")
        return e.code, body
