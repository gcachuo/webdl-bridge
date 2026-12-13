"""VOE direct embed extractor, rotating alias validator, and HLS playlist rewriter."""

import base64
import codecs
import json
import re
import socket
import time
import urllib.parse

from webdl_bridge.direct.net_guard import is_public_fqdn, is_public_host_dns
from webdl_bridge.http_utils import (
    DeadlineExceeded,
    check_deadline,
    http_get_bounded,
    http_get_deadline,
    log,
    parse_https_url,
    safe_log_host,
)

VOE_PATH_RE = re.compile(r"^/e/([a-z0-9]{12})/?$")
_VOE_SCRIPT_RE = re.compile(
    r"<script[^>]*\btype\s*=\s*(['\"])application/json\1[^>]*>(.*?)</script>",
    re.S,
)
_VOE_JUMP_RE = re.compile(
    r"(?:window\.)?location(?:\.href)?\s*=\s*(['\"])(https://[^'\"]+)\1"
)
_VOE_URI_ATTR_RE = re.compile(r"URI\s*=\s*(['\"])(.*?)\1")
_VOE_MARKERS = ("@$", "^^", "~@", "%?", "*~", "!!", "#&")


def decode_voe_config(html, video_id, max_bytes=512 * 1024):
    """Decoded VOE config dict (validated) or None."""
    if len(html) > max_bytes:
        return None
    try:
        text = html.decode("utf-8")
    except UnicodeDecodeError:
        return None
    m = _VOE_SCRIPT_RE.search(text)
    if not m:
        return None
    try:
        arr = json.loads(m.group(2))
    except ValueError:
        return None
    if not isinstance(arr, list) or not arr or not isinstance(arr[0], str):
        return None
    value = arr[0]
    if len(value) > max_bytes:
        return None
    value = codecs.decode(value, "rot_13")
    for marker in _VOE_MARKERS:
        value = value.replace(marker, "")
    try:
        shifted = base64.b64decode(value, validate=True).decode("utf-8")
        if len(shifted) > max_bytes:
            return None
        raw = "".join(chr(ord(c) - 3) for c in shifted)
        config = json.loads(base64.b64decode(raw[::-1], validate=True))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(config, dict):
        return None
    if config.get("file_code") != video_id or not isinstance(config.get("source"), str):
        return None
    return config


def voe_alias_allowed(url, video_id, settings):
    """True only for an allowed /e/<same-id> alias URL (pure, no I/O)."""
    u = parse_https_url(url, allow_query=False, check_bad_chars=True)
    if u is None:
        return False
    if u.path not in (f"/e/{video_id}", f"/e/{video_id}/"):
        return False
    host = (u.hostname or "").lower()
    if settings.voe_alias_hosts is not None:
        return host in settings.voe_alias_hosts
    return is_public_fqdn(host, settings.voe_hosts)


def voe_js_jump_raw(html, max_bytes=512 * 1024):
    """Unique literal window.location target URL from embed HTML, or None."""
    if len(html) > max_bytes:
        return None
    try:
        text = html.decode("utf-8")
    except UnicodeDecodeError:
        return None
    targets = {m.group(2) for m in _VOE_JUMP_RE.finditer(text)}
    if len(targets) != 1:
        return None
    return next(iter(targets))


def voe_js_jump(html, video_id, settings):
    """Literal window.location target if unique and allowed by alias policy."""
    target = voe_js_jump_raw(html, settings.direct_embed_max_bytes)
    return target if (target is not None and voe_alias_allowed(target, video_id, settings)) else None


def voe_source_allowed(url, settings):
    """True only for HTTPS master.m3u8 on VOE's observed signed CDN."""
    u = parse_https_url(url, allow_query=True, check_bad_chars=True)
    if u is None:
        return False
    host = (u.hostname or "").lower()
    if not any(r.match(host) for r in settings.voe_cdn_host_res):
        return False
    return u.path.endswith("/master.m3u8")


def voe_media_uri_allowed(uri, source_url, base_host):
    """True if playlist URI resolves on the same CDN host with .m3u8 path."""
    if not uri:
        return False
    resolved = urllib.parse.urljoin(source_url, uri)
    u = parse_https_url(resolved, allow_query=True, check_bad_chars=True)
    if u is None:
        return False
    return (u.hostname or "").lower() == base_host and u.path.endswith(".m3u8")


def voe_master_valid(body, source_url, max_bytes=256 * 1024):
    """True if HLS master is valid and all URIs resolve to the same CDN."""
    if len(body) > max_bytes:
        return False
    try:
        text = body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return False
    text = text.lstrip()
    if not text.startswith("#EXTM3U"):
        return False
    base_host = (urllib.parse.urlparse(source_url).hostname or "").lower()
    pending, found = False, False
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#"):
            if line.startswith("#EXT-X-STREAM-INF"):
                pending = True
            for m in _VOE_URI_ATTR_RE.finditer(line):
                if not voe_media_uri_allowed(m.group(2), source_url, base_host):
                    return False
            continue
        if not voe_media_uri_allowed(line, source_url, base_host):
            return False
        if pending:
            found = True
            pending = False
    return found and not pending


def extract_voe(
    link,
    deadline,
    settings,
    *,
    http_get_fn=http_get_bounded,
    clock=time,
    dns_resolver=socket.getaddrinfo,
    log_fn=log,
):
    """Extract signed master.m3u8 URL from VOE embed and validate master."""
    try:
        m = VOE_PATH_RE.match(urllib.parse.urlparse(link).path)
        if not m:
            return None
        video_id = m.group(1)
        status, _, body = http_get_deadline(
            link,
            deadline,
            settings.direct_embed_max_bytes,
            http_get_fn=http_get_fn,
            clock=clock.monotonic,
        )
        if status != 200:
            log_fn(f"voe miss: reason=embed_http_{status}")
            return None
        config = decode_voe_config(body, video_id, settings.direct_embed_max_bytes)
        if config is None:
            raw_target = voe_js_jump_raw(body, settings.direct_embed_max_bytes)
            if raw_target is None:
                log_fn("voe miss: reason=jump_none")
                return None
            if not voe_alias_allowed(raw_target, video_id, settings):
                log_fn(f"voe miss: reason=jump_rejected host={safe_log_host(raw_target)}")
                return None
            remaining = check_deadline(deadline, clock=clock.monotonic)
            alias_host = (urllib.parse.urlparse(raw_target).hostname or "").lower()
            if settings.voe_alias_hosts is None and not is_public_host_dns(
                alias_host, resolver=dns_resolver
            ):
                log_fn(f"voe miss: reason=dns_rejected host={safe_log_host(raw_target)}")
                return None
            status, _, body = http_get_fn(
                raw_target, remaining, settings.direct_embed_max_bytes
            )
            if status != 200:
                log_fn(f"voe miss: reason=alias_http_{status}")
                return None
            config = decode_voe_config(body, video_id, settings.direct_embed_max_bytes)
            if config is None:
                log_fn("voe miss: reason=decode_failed")
                return None
        source = config["source"]
        if not voe_source_allowed(source, settings):
            log_fn(f"voe miss: reason=source_rejected host={safe_log_host(source)}")
            return None
        status, _, master = http_get_deadline(
            source,
            deadline,
            settings.voe_master_max_bytes,
            http_get_fn=http_get_fn,
            clock=clock.monotonic,
        )
        if status != 200:
            log_fn(f"voe miss: reason=master_http_{status}")
            return None
        if not voe_master_valid(master, source, settings.voe_master_max_bytes):
            log_fn("voe miss: reason=master_invalid")
            return None
        expires = None
        em = re.search(r"[?&]e=(\d+)", source)
        if em:
            expires = clock.time() + int(em.group(1))
        return source, expires
    except DeadlineExceeded:
        log_fn("voe miss: reason=deadline")
        return None
    except Exception:
        return None


def fetch_hls_rewritten(
    url, max_bytes=256 * 1024, timeout=10, *, http_get_fn=http_get_bounded
):
    """Download an .m3u8 playlist and rewrite relative URIs to absolute."""
    if not urllib.parse.urlparse(url).path.lower().endswith(".m3u8"):
        return None
    try:
        status, _, body = http_get_fn(url, timeout, max_bytes)
    except Exception:
        return None
    if status != 200:
        return None
    text = body.decode("utf-8", "ignore")
    if not text.startswith("#EXTM3U"):
        return None

    def _abs_tag(m):
        return "URI=" + m.group(1) + urllib.parse.urljoin(url, m.group(2)) + m.group(1)

    out = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#"):
            out.append(_VOE_URI_ATTR_RE.sub(_abs_tag, line))
        elif "://" in line:
            out.append(line)
        else:
            out.append(urllib.parse.urljoin(url, line))
    return ("\n".join(out) + "\n").encode("utf-8")
