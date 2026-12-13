"""Streamtape direct embed extractor and CDN validator."""

import re
import time
import urllib.parse

from webdl_bridge.http_utils import (
    DeadlineExceeded,
    http_get_bounded,
    http_get_deadline,
    parse_https_url,
)

ST_PATH_RE = re.compile(r"^/(?:e|v)/([A-Za-z0-9]+)/?$")
_ST_EMBED_RE = re.compile(
    r"getElementById\(\s*(['\"])robotlink\1\s*\)\.innerHTML\s*=\s*"
    r"(['\"])(?P<prefix>[^'\"]*)\2\s*\+\s*(?:['\"][\'\"]\s*\+\s*)?"
    r"\(\s*(['\"])(?P<payload>[^'\"]*)\4\s*\)"
    r"(?P<subs>(?:\.substring\(\s*\d+\s*\))+)\s*;",
    re.S,
)
_ST_SUB_RE = re.compile(r"\.substring\(\s*(\d+)\s*\)")


def streamtape_cdn_allowed(url, embed_id, cdn_host_res):
    """True only for Streamtape's expected signed CDN (302 from get_video)."""
    u = parse_https_url(url, allow_query=True, check_bad_chars=False)
    if u is None:
        return False
    host = (u.hostname or "").lower()
    if not any(r.match(host) for r in cdn_host_res):
        return False
    path = u.path or ""
    prefix = f"/radosgw/{embed_id}/"
    if not path.startswith(prefix) or path == prefix:
        return False
    low = path.lower()
    if (
        any(ord(c) < 0x20 or c == " " for c in path)
        or "%2e" in low
        or "%2f" in low
        or "%5c" in low
        or "%20" in low
    ):
        return False
    return not any(seg in (".", "..") for seg in path.split("/"))


def extract_streamtape(
    link,
    deadline,
    settings,
    *,
    input_host_fn,
    host_family,
    http_get_fn=http_get_bounded,
    clock=time,
):
    """Extract signed get_video URL from embed and validate a Range sample.
    Returns (url, expires_epoch) or None."""
    try:
        if host_family.get(input_host_fn(link)) != "streamtape":
            return None
        u = urllib.parse.urlparse(link)
        m = ST_PATH_RE.match(u.path)
        if not m:
            return None
        embed_id = m.group(1)
        status, _h, body = http_get_deadline(
            link,
            deadline,
            settings.direct_embed_max_bytes,
            cap_timeout=10,
            http_get_fn=http_get_fn,
            clock=clock.monotonic,
        )
        if status != 200 or len(body) > settings.direct_embed_max_bytes:
            return None
        html = body.decode("utf-8", "ignore")
        mm = _ST_EMBED_RE.search(html)
        if not mm:
            return None
        payload = mm.group("payload")
        for n in _ST_SUB_RE.findall(mm.group("subs")):
            payload = payload[int(n):]
        raw = mm.group("prefix") + payload
        if raw.startswith("//"):
            raw = "https:" + raw
        vu = parse_https_url(raw, allow_query=True, check_bad_chars=False)
        if (
            vu is None
            or (vu.hostname or "").lower() not in settings.streamtape_hosts
            or vu.path != "/get_video"
        ):
            return None
        q = urllib.parse.parse_qs(vu.query)
        vid = (q.get("id") or [""])[0]
        tok = (q.get("token") or [""])[0]
        exp_s = (q.get("expires") or [""])[0]
        if vid != embed_id or not tok or not exp_s.isdigit():
            return None
        expires = int(exp_s)
        if expires <= clock.time():
            return None
        status, headers, body = http_get_deadline(
            raw,
            deadline,
            1024,
            headers={"Range": "bytes=0-1023"},
            cap_timeout=10,
            http_get_fn=http_get_fn,
            clock=clock.monotonic,
        )
        if status == 302:
            loc = headers.get("Location") or ""
            if not streamtape_cdn_allowed(loc, embed_id, settings.streamtape_cdn_host_res):
                return None
            status, headers, body = http_get_deadline(
                loc,
                deadline,
                1024,
                headers={"Range": "bytes=0-1023"},
                cap_timeout=10,
                http_get_fn=http_get_fn,
                clock=clock.monotonic,
            )
        crm = re.fullmatch(
            r"bytes 0-1023/(\d+)", headers.get("Content-Range") or ""
        )
        mime = (headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if (
            status != 206
            or len(body) != 1024
            or body[4:8] != b"ftyp"
            or mime != "video/mp4"
            or not crm
            or int(crm.group(1)) <= 1023
        ):
            return None
        return raw, expires
    except DeadlineExceeded:
        return None
    except Exception:
        return None
