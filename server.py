#!/usr/bin/env python3
"""webdl-bridge: Stremio addon that exposes Jackett torznab hoster links
resolved through the TorBox webdl API (with server-side rar/zip extraction).

Endpoints:
  GET /manifest.json
  GET /stream/<type>/<id>.json   (id = tt0115958 or tt1695360:4:1)
  GET /r/<b64url>                (302 -> hoster direct URL, TorBox CDN link or extracted file)
  GET /f/<web_id>                (serve extracted video, supports Range)
  GET /healthz

Hosters with a direct extractor (WEBDL_DIRECT_HOSTERS, default
streamtape.com,voe.sx; per-family host lists via WEBDL_STREAMTAPE_HOSTS /
WEBDL_VOE_HOSTS, VOE internals via WEBDL_VOE_ALIAS_HOSTS / WEBDL_VOE_CDN_HOST_RES)
are streamed straight from the hoster via 302 — no TorBox download, no byte
proxying. TorBox webdl remains the sequential fallback when extraction fails.

Latency budget: /stream answers within ~12-14s always (AIOStreams kills slow
addons). Torznab queries run with hard timeouts and results are cached 15min.
Hosters are resolved on demand via TorBox (optional background prefetch via
PREFETCH=true).
"""

import base64
import codecs
import concurrent.futures
import difflib
import hashlib
import http.cookiejar
import ipaddress
import json
import os
import re
import shutil
import socket
import subprocess
import threading
import time
import unicodedata
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "4700"))
TORBOX_API = os.environ["TORBOX_API"]
JACKETT_URL = os.environ.get("JACKETT_URL", "http://localhost:9118").rstrip("/")
JACKETT_APIKEY = os.environ["JACKETT_APIKEY"]
INDEXERS = [i.strip() for i in os.environ["INDEXERS"].split(",") if i.strip()]
PUBLIC_BASE = os.environ.get("PUBLIC_BASE", "http://localhost:4700").rstrip("/")
RESOLVE_TIMEOUT = int(os.environ.get("RESOLVE_TIMEOUT", "300"))
RESOLVE_FAILFAST = int(os.environ.get("RESOLVE_FAILFAST", "5"))
BG_RESOLVE_TIMEOUT = int(os.environ.get("BG_RESOLVE_TIMEOUT", str(max(RESOLVE_TIMEOUT, 900))))
DATA_DIR = os.environ.get("DATA_DIR", "/app/data")
SCRATCH_DIR = os.environ.get("SCRATCH_DIR", "").strip()
SCRATCH_MAX_BYTES = int(float(os.environ.get("SCRATCH_MAX_GB", "25")) * (1024 ** 3))
SCRATCH_MIN_FREE_BYTES = int(float(os.environ.get("SCRATCH_MIN_FREE_GB", "50")) * (1024 ** 3))
STATE_FILE = os.path.join(DATA_DIR, "links.json")
TORZNAB_TIMEOUT = int(os.environ.get("TORZNAB_TIMEOUT", "10"))
STREAM_TTL = int(os.environ.get("STREAM_TTL", "900"))
INDEXER_FAIL_THRESHOLD = int(os.environ.get("INDEXER_FAIL_THRESHOLD", "2"))
INDEXER_COOLDOWN = int(os.environ.get("INDEXER_COOLDOWN", "180"))
TORZNAB_ERR_TTL = int(os.environ.get("TORZNAB_ERR_TTL", "60"))
PREFETCH = os.environ.get("PREFETCH", "false").lower() == "true"
PREFETCH_NEXT = os.environ.get("PREFETCH_NEXT", "true").lower() == "true"
AIOSTREAMS_URL = os.environ.get("AIOSTREAMS_URL", "").rstrip("/")
META_UPSTREAM = os.environ.get("META_UPSTREAM", "http://localhost:4000").rstrip("/")
META_AUTO_MERGE_SHORT = os.environ.get("META_AUTO_MERGE_SHORT", "true").lower() == "true"
META_MERGE_SHORT_IDS = {x.strip().lower() for x in os.environ.get("META_MERGE_SHORT_IDS", "").split(",") if x.strip()}
META_NO_MERGE_SHORT_IDS = {x.strip().lower() for x in os.environ.get("META_NO_MERGE_SHORT_IDS", "").split(",") if x.strip()}
JELLYFIN_URL = os.environ.get("JELLYFIN_URL", "").rstrip("/")
JELLYFIN_API_KEY = os.environ.get("JELLYFIN_API_KEY", "").strip()
JELLYFIN_POLL_INTERVAL = int(os.environ.get("JELLYFIN_POLL_INTERVAL", "30"))
UA = "webdl-bridge/1.0"

PLAYABLE = (".mkv", ".mp4", ".avi", ".m4v", ".ts", ".mov", ".wmv", ".webm")
ARCHIVE = (".rar", ".zip", ".7z", ".tar", ".tar.gz", ".tgz", ".001")

# Link-gate domains resolved here instead of via TorBox allowlist.
# gate flow: countdown page -> POST /activity heartbeats -> /complete
RESOLVER_HOSTS = {h.strip().lower() for h in os.environ.get("RESOLVER_HOSTS", "").split(",") if h.strip()}
GATE_TIMEOUT = int(os.environ.get("GATE_TIMEOUT", "90"))
# passwords tried when bsdtar fails on an encrypted archive (unrar)
ARCHIVE_PASSWORDS = [p.strip() for p in os.environ.get("ARCHIVE_PASSWORDS", "").split(",") if p.strip()]
# keep extracted files ~as long as TorBox keeps the source (30d since last play)
EXTRACT_TTL = int(os.environ.get("EXTRACT_TTL", str(30 * 86400)))
FAILED_TTL = int(os.environ.get("FAILED_TTL", "21600"))

_links = {}          # link -> {"web_id": int, "file": name}
_jobs = {}           # link -> threading.Event (in-flight resolve)
_extract_locks = {}  # web_id -> threading.Lock (dedup download+extract)
_stream_cache = {}   # req_id -> (ts, streams)
_failed = {}         # link -> ts of permanent resolve failure
_meta_cache = {}     # (media_type, ext_id) -> (ts, meta)
_caps_cache = {}     # indexer -> (ts, {"tv_available": bool, "supports_ep": bool})
_torznab_cache = {}  # cache_key -> (ts, items, is_err)
_indexer_health = {}  # indexer -> {"fails": int, "cooldown_until": float}
_season_meta_cache = {}  # (tmdb_id, season) -> (ts, episodes)
_prefetched_next = {}  # next_id -> ts
_progress = {}         # link -> {"phase": str, "pct": int | None, "ts": float}
_ph_cache = {}         # (link, is_probe) -> (ts, bucket_key, path)
_active_req_ids = {}   # req_id -> link (in-flight foreground download)
_cm_videos_cache = {}  # imdb_id -> (ts, {season: [video, ...]})
_lock = threading.Lock()
_pool = concurrent.futures.ThreadPoolExecutor(max_workers=16)
_bg_pool = concurrent.futures.ThreadPoolExecutor(max_workers=8)
_prefetch_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def http_get(url, timeout=30, headers=None):
    req = urllib.request.Request(url, headers={"User-Agent": UA, **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def http_get_noredirect(url, timeout=30):
    class NoRedir(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a):
            return None

    op = urllib.request.build_opener(NoRedir)
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        r = op.open(req, timeout=timeout)
        r.close()
        return None
    except urllib.error.HTTPError as e:
        if e.code in (301, 302, 303, 307, 308):
            return e.headers.get("Location")
        raise


def http_post_form(url, fields, timeout=60):
    boundary = "----wdlb" + str(int(time.time() * 1000))
    body = b""
    for k, v in fields.items():
        body += f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
    body += f"--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "User-Agent": UA,
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Authorization": f"Bearer {TORBOX_API}",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        try:
            detail = e.read().decode()[:300]
        except Exception:
            detail = ""
        raise RuntimeError(f"HTTP {e.code}: {detail or e.reason}")


def load_links():
    global _links
    try:
        with open(STATE_FILE) as f:
            _links = json.load(f)
    except Exception:
        _links = {}


def save_links():
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(_links, f)
        os.replace(tmp, STATE_FILE)
    except Exception as e:
        log(f"save_links error: {e}")


def b64e(s):
    return base64.urlsafe_b64encode(s.encode()).decode().rstrip("=")


def b64d(s):
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4)).decode()


def ext_of(path):
    p = re.sub(r"[?#].*$", "", urllib.parse.urlparse(path).path.lower())
    for e in ARCHIVE + PLAYABLE:
        if p.endswith(e):
            return e
    return os.path.splitext(p)[1]


def _tmdb_meta_fields(r):
    name = r.get("name") or r.get("title") or ""
    orig = r.get("original_name") or r.get("original_title") or ""
    date = r.get("first_air_date") or r.get("release_date") or ""
    return {"name": name, "original_name": orig, "year": date[:4], "tmdb_id": r.get("id")}


def cinemeta_meta(media_type, ext_id):
    """Resolve title/year via TMDB (tmdb:<id> direct or tt<imdb> via /find)."""
    now = time.time()
    with _lock:
        cached = _meta_cache.get((media_type, ext_id))
        if cached and (now - cached[0] < 86400):
            return dict(cached[1])

    res = {}
    api = os.environ.get("TMDB_API", "")
    if api:
        if ext_id.startswith("tmdb:"):
            tmdb_id = ext_id.split(":", 1)[1]
            ep_type = "tv" if media_type == "series" else "movie"
            try:
                data = json.loads(http_get(
                    f"https://api.themoviedb.org/3/{ep_type}/{tmdb_id}?api_key={api}&language=es-MX",
                    timeout=8))
                if data:
                    res = _tmdb_meta_fields(data)
            except Exception as e:
                log(f"tmdb lookup failed for {ext_id}: {e}")
        else:
            try:
                data = json.loads(http_get(
                    f"https://api.themoviedb.org/3/find/{ext_id}?api_key={api}&external_source=imdb_id&language=es-MX",
                    timeout=8))
                results = (data.get("tv_results") or []) if media_type == "series" else (data.get("movie_results") or [])
                if results:
                    res = _tmdb_meta_fields(results[0])
            except Exception as e:
                log(f"tmdb find failed for {ext_id}: {e}")
    if not res:
        try:
            d = json.loads(http_get(
                f"https://v3-cinemeta.strem.io/meta/{'series' if media_type == 'series' else 'movie'}/{ext_id}.json",
                timeout=8))
            res = d.get("meta") or {}
        except Exception as e:
            log(f"cinemeta failed for {ext_id}: {e}")
            res = {}

    if res and (res.get("name") or res.get("title")):
        with _lock:
            _meta_cache[(media_type, ext_id)] = (time.time(), res)
            if len(_meta_cache) > 500:
                _meta_cache.clear()

    return res


def tmdb_season_episodes(tmdb_id, season):
    """Fetch and cache TMDB episode metadata (number, runtime, localized name) for a season."""
    api = os.environ.get("TMDB_API", "")
    if not (api and tmdb_id and season is not None):
        return []
    key = (int(tmdb_id), int(season))
    with _lock:
        hit = _season_meta_cache.get(key)
        if hit and time.time() - hit[0] < 86400:
            return hit[1]
    try:
        data = json.loads(http_get(
            f"https://api.themoviedb.org/3/tv/{tmdb_id}/season/{season}?api_key={api}&language=es-MX",
            timeout=5,
        ))
        eps = [
            {
                "episode_number": e.get("episode_number"),
                "runtime": e.get("runtime"),
                "name": e.get("name") or "",
                "air_date": (e.get("air_date") or "")[:10],
            }
            for e in (data.get("episodes") or [])
            if e.get("episode_number")
        ]
    except Exception as e:
        log(f"tmdb season lookup failed for {tmdb_id} S{season}: {e}")
        return []
    with _lock:
        _season_meta_cache[key] = (time.time(), eps)
        if len(_season_meta_cache) > 500:
            _season_meta_cache.clear()
    return eps


_GENERIC_EP_NAME_RE = re.compile(r"^(?:episodio|episode|cap[ií]tulo)\s+\d+$", re.I)


def _parse_runtime_min(val):
    if isinstance(val, (int, float)):
        return int(val)
    if isinstance(val, str):
        hm = re.search(r"(\d+)\s*h\s*(\d+)?", val, re.I)
        if hm:
            return int(hm.group(1)) * 60 + int(hm.group(2) or 0)
        m = re.search(r"\d+", val)
        if m:
            return int(m.group(0))
    return 0


def _episode_air_date(e):
    d = (e.get("air_date") or e.get("firstAired") or e.get("released") or "")
    return str(d).strip()[:10]


def _group_short_episodes(ordered):
    """Group short-segment episodes (<=15m) into combined ~22m broadcast episodes."""
    if not ordered:
        return []
    runtimes = [_parse_runtime_min(e.get("runtime")) for e in ordered]
    short_count = sum(1 for r in runtimes if 0 < r <= 15)
    if short_count < len(ordered) * 0.6:
        return []
    groups = []
    acc = 0
    for i, e in enumerate(ordered):
        rt = runtimes[i] or 11
        cur_d = _episode_air_date(e)
        prev_d = _episode_air_date(ordered[i - 1]) if i > 0 else ""
        next_d = _episode_air_date(ordered[i + 1]) if i + 1 < len(ordered) else ""
        date_boundary = bool(cur_d and prev_d and cur_d != prev_d and cur_d == next_d)
        if acc == 0 or acc + rt > 26 or date_boundary:
            groups.append([e])
            acc = rt
        else:
            groups[-1].append(e)
            acc += rt
    return groups


def _should_merge_short_season(ordered, *ids):
    norm_ids = {str(x).strip().lower() for x in ids if x}
    if norm_ids & META_NO_MERGE_SHORT_IDS:
        return False
    if norm_ids & META_MERGE_SHORT_IDS:
        return True
    if not META_AUTO_MERGE_SHORT or not ordered:
        return False
    if sum(1 for e in ordered if "/" in (e.get("name") or "")) >= len(ordered) * 0.5:
        return False
    counts = {}
    for e in ordered:
        d = _episode_air_date(e)
        if d:
            counts[d] = counts.get(d, 0) + 1
    if not counts:
        return False
    in_pairs = sum(c for c in counts.values() if 2 <= c <= 3)
    return (in_pairs / len(ordered)) >= 0.65


def _precombined_season_cutoff(ordered):
    """If ordered episodes pack combined 'A / B' titles into 1..K followed by a trailing
    block of untranslated 'Episodio N' placeholders (K+1..N), return K; else None."""
    raw_total = len(ordered)
    if raw_total < 6:
        return None
    non_gen = [
        i for i, e in enumerate(ordered)
        if (e.get("name") or "").strip() and not _GENERIC_EP_NAME_RE.match((e.get("name") or "").strip())
    ]
    if not non_gen:
        return None
    k = non_gen[-1] + 1
    head, tail = ordered[:k], ordered[k:]
    if (
        len(tail) >= max(3, int(raw_total * 0.35))
        and k <= int(raw_total * 0.70)
        and sum(1 for e in head if "/" in (e.get("name") or "")) >= len(head) * 0.5
    ):
        return k
    return None


def _cinemeta_season_videos(imdb_id):
    """Fetch and cache Cinemeta videos grouped by season (TTL 24h) for missing-episode backfill."""
    if not (imdb_id and str(imdb_id).startswith("tt")):
        return {}
    now = time.time()
    with _lock:
        hit = _cm_videos_cache.get(imdb_id)
        if hit and now - hit[0] < 86400:
            return hit[1]
    by_s = {}
    try:
        d = json.loads(http_get(f"https://v3-cinemeta.strem.io/meta/series/{imdb_id}.json", timeout=4))
        for v in (d.get("meta") or {}).get("videos") or []:
            s = v.get("season")
            if isinstance(s, int) and s > 0:
                by_s.setdefault(s, []).append(v)
        for s in by_s:
            by_s[s].sort(key=lambda x: x.get("episode") or x.get("number") or 0)
    except Exception:
        return {}
    with _lock:
        _cm_videos_cache[imdb_id] = (now, by_s)
        if len(_cm_videos_cache) > 500:
            _cm_videos_cache.clear()
    return by_s


def _split_long_merged_episodes(ordered_vids, season, id_base):
    """Split multi-part long episodes (e.g. 72min 'I / II / III') into individual episodes
    and renumber subsequent episodes in the season. Returns new list if changed, else None."""
    out = []
    changed = False
    ep_num = 1
    for v in ordered_vids:
        rt = _parse_runtime_min(v.get("runtime"))
        name = (v.get("name") or "").strip()
        parts = [p.strip() for p in name.split(" / ") if p.strip()] if " / " in name else []
        if rt >= 45 and len(parts) >= 2 and (rt / len(parts)) >= 18:
            changed = True
            part_rt = max(20, round(rt / len(parts)))
            for p_name in parts:
                nv = dict(v)
                if id_base:
                    nv["id"] = f"{id_base}:{season}:{ep_num}"
                nv["episode"] = ep_num
                nv["number"] = ep_num
                nv["name"] = p_name
                nv["runtime"] = f"{part_rt}min"
                out.append(nv)
                ep_num += 1
        else:
            nv = dict(v) if changed else v
            if changed:
                if id_base:
                    nv["id"] = f"{id_base}:{season}:{ep_num}"
                nv["episode"] = ep_num
                nv["number"] = ep_num
            out.append(nv)
            ep_num += 1
    return out if changed else None


def sanitize_series_meta_bytes(raw_bytes, req_id=None):
    """Prune trailing phantom 'Episodio N' placeholders from pre-combined es-MX seasons,
    auto-merge paired short-segment episodes (<=15m), split multi-part long episodes (>=45m),
    and backfill missing trailing episodes from Cinemeta when TMDB truncates a normal season."""
    try:
        doc = json.loads(raw_bytes)
    except Exception:
        return raw_bytes
    meta = doc.get("meta") if isinstance(doc, dict) else None
    videos = meta.get("videos") if isinstance(meta, dict) else None
    if not isinstance(videos, list) or not videos:
        return raw_bytes

    by_season = {}
    for idx, v in enumerate(videos):
        s = v.get("season") if isinstance(v, dict) else None
        if isinstance(s, int) and s > 0:
            by_season.setdefault(s, []).append((idx, v))

    series_ids = (req_id, meta.get("id"), meta.get("imdb_id"))
    imdb_id = next((str(x) for x in (meta.get("imdb_id"), req_id, meta.get("id")) if x and str(x).startswith("tt")), None)
    cm_by_s = None
    drop_indices = set()
    replace_first = {}
    changes = []
    for s, pairs in sorted(by_season.items()):
        ordered_pairs = sorted(
            pairs,
            key=lambda iv: iv[1].get("episode") or iv[1].get("number") or 0,
        )
        ordered_vids = [iv[1] for iv in ordered_pairs]
        k = _precombined_season_cutoff(ordered_vids)
        if k is not None:
            for orig_idx, _ in ordered_pairs[k:]:
                drop_indices.add(orig_idx)
            changes.append(f"S{s} {len(ordered_vids)}->{k}")
            continue
        if _should_merge_short_season(ordered_vids, *series_ids):
            groups = _group_short_episodes(ordered_vids)
            if 0 < len(groups) < len(ordered_vids):
                first_id = str(ordered_vids[0].get("id") or "")
                id_base = first_id.rsplit(":", 2)[0] if first_id.count(":") >= 2 else (meta.get("id") or req_id or "")
                merged = []
                for ep_num, grp in enumerate(groups, 1):
                    base = dict(grp[0])
                    if id_base:
                        base["id"] = f"{id_base}:{s}:{ep_num}"
                    base["episode"] = ep_num
                    base["number"] = ep_num
                    raw_names = [
                        (x.get("name") or "").strip()
                        for x in grp
                        if (x.get("name") or "").strip() and not _GENERIC_EP_NAME_RE.match((x.get("name") or "").strip())
                    ]
                    uniq_names = list(dict.fromkeys(raw_names))
                    base["name"] = " / ".join(uniq_names) if uniq_names else f"Episodio {ep_num}"
                    ovs = list(dict.fromkeys((x.get("overview") or "").strip() for x in grp if (x.get("overview") or "").strip()))
                    if ovs:
                        base["overview"] = "\n\n".join(ovs)
                    descs = list(dict.fromkeys((x.get("description") or "").strip() for x in grp if (x.get("description") or "").strip()))
                    if descs:
                        base["description"] = "\n\n".join(descs)
                    total_rt = sum(_parse_runtime_min(x.get("runtime")) or 11 for x in grp)
                    base["runtime"] = f"{total_rt}min"
                    merged.append(base)
                replace_first[ordered_pairs[0][0]] = merged
                for orig_idx, _ in ordered_pairs[1:]:
                    drop_indices.add(orig_idx)
                changes.append(f"S{s} {len(ordered_vids)}->{len(merged)}m")
                continue

        if not _group_short_episodes(ordered_vids):
            first_id = str(ordered_vids[0].get("id") or "")
            id_base = first_id.rsplit(":", 2)[0] if first_id.count(":") >= 2 else (meta.get("id") or req_id or "")
            split_vids = _split_long_merged_episodes(ordered_vids, s, id_base)
            cur_vids = split_vids or ordered_vids
            cur_nums = [v.get("episode") or v.get("number") or 0 for v in cur_vids]
            if (
                imdb_id
                and len(cur_vids) < 20
                and sorted(cur_nums) == list(range(1, len(cur_vids) + 1))
            ):
                if cm_by_s is None:
                    cm_by_s = _cinemeta_season_videos(imdb_id)
                cm_eps = sorted(
                    cm_by_s.get(s) or [],
                    key=lambda v: v.get("episode") or v.get("number") or 0,
                )
                cm_nums = [v.get("episode") or v.get("number") or 0 for v in cm_eps]
                if (
                    sorted(cm_nums) == list(range(1, len(cm_nums) + 1))
                    and 0 < len(cm_nums) - len(cur_vids) <= 4
                ):
                    cur_vids = list(cur_vids)
                    for cm_v in cm_eps[len(cur_vids):]:
                        ep_num = cm_v.get("episode") or cm_v.get("number")
                        nv = dict(cm_v)
                        if id_base:
                            nv["id"] = f"{id_base}:{s}:{ep_num}"
                        nv["season"] = s
                        nv["episode"] = ep_num
                        nv["number"] = ep_num
                        if not nv.get("name") and nv.get("title"):
                            nv["name"] = nv["title"]
                        cur_vids.append(nv)
            if cur_vids is not ordered_vids:
                replace_first[ordered_pairs[0][0]] = cur_vids
                for orig_idx, _ in ordered_pairs[1:]:
                    drop_indices.add(orig_idx)
                changes.append(f"S{s} {len(ordered_vids)}->{len(cur_vids)}s")

    if not drop_indices and not replace_first:
        return raw_bytes

    new_videos = []
    for idx, v in enumerate(videos):
        if idx in replace_first:
            new_videos.extend(replace_first[idx])
        elif idx not in drop_indices:
            new_videos.append(v)
    meta["videos"] = new_videos
    log(f"sanitized meta {meta.get('id') or meta.get('name')}: {', '.join(changes)}")
    return json.dumps(doc, ensure_ascii=False).encode("utf-8")


def build_paired_episode_map(episodes, series_ids=()):
    """Map short-segment episode numbers (<=15m) into combined ~22m broadcast episodes.
    Preserves 1:1 numbering for 1..K when localized metadata is pre-combined or auto-merged.
    Returns (ep_map, paired_total, raw_total); ep_map is empty if season is not short-segment."""
    if not episodes:
        return {}, 0, 0
    ordered = sorted(
        [e for e in episodes if e.get("episode_number")],
        key=lambda x: x["episode_number"],
    )
    if not ordered:
        return {}, 0, len(episodes)
    groups = _group_short_episodes(ordered)
    if not groups:
        return {}, 0, len(ordered)
    ep_map = {}
    for cur_ep, grp in enumerate(groups, 1):
        for e in grp:
            ep_map[e["episode_number"]] = cur_ep

    paired_total, raw_total = len(groups), len(ordered)
    k = _precombined_season_cutoff(ordered) if 0 < paired_total < raw_total else None
    if k is not None:
        head, tail = ordered[:k], ordered[k:]
        paired_total = head[-1]["episode_number"]
        for e in head:
            n = e["episode_number"]
            ep_map[n] = n
        for e in tail:
            n = e["episode_number"]
            ep_map[n] = min(paired_total, ep_map.get(n, paired_total))
    elif 0 < paired_total < raw_total and _should_merge_short_season(ordered, *series_ids):
        for e in ordered:
            n = e["episode_number"]
            ep_map[n] = n if n <= paired_total else min(paired_total, ep_map.get(n, paired_total))
    return ep_map, paired_total, raw_total


def indexer_caps(indexer):
    """Query Torznab t=caps to inspect indexer capabilities (e.g. tv-search & supportedParams)."""
    now = time.time()
    with _lock:
        cached = _caps_cache.get(indexer)
        if cached and (now - cached[0] < 21600):
            return dict(cached[1])
    url = f"{JACKETT_URL}/api/v2.0/indexers/{indexer}/results/torznab/api?apikey={JACKETT_APIKEY}&t=caps"
    caps = {"tv_available": True, "supports_ep": True}
    try:
        xml = http_get(url, timeout=4)
        root = ET.fromstring(xml)
        tv_el = root.find(".//searching/tv-search")
        if tv_el is not None:
            avail = (tv_el.attrib.get("available") or "yes").strip().lower()
            caps["tv_available"] = (avail != "no")
            params_str = tv_el.attrib.get("supportedParams") or ""
            params = {p.strip().lower() for p in params_str.split(",") if p.strip()}
            if params:
                caps["supports_ep"] = ("ep" in params)
        with _lock:
            _caps_cache[indexer] = (now, caps)
            if len(_caps_cache) > 100:
                _caps_cache.clear()
    except Exception as e:
        log(f"t=caps failed for {indexer}: {e}")
        with _lock:
            _caps_cache[indexer] = (now - 21600 + 60, caps)
    return dict(caps)


def _indexer_in_cooldown(indexer):
    now = time.time()
    with _lock:
        st = _indexer_health.get(indexer)
        if not st:
            return False
        if now < st.get("cooldown_until", 0):
            return True
        if st.get("cooldown_until", 0) > 0:
            st["cooldown_until"] = 0
            st["fails"] = 0
        return False


def _record_indexer_ok(indexer):
    with _lock:
        if indexer in _indexer_health:
            _indexer_health[indexer] = {"fails": 0, "cooldown_until": 0}


def _record_indexer_fail(indexer):
    now = time.time()
    with _lock:
        st = _indexer_health.setdefault(indexer, {"fails": 0, "cooldown_until": 0})
        st["fails"] += 1
        if st["fails"] >= INDEXER_FAIL_THRESHOLD and INDEXER_COOLDOWN > 0:
            st["cooldown_until"] = now + INDEXER_COOLDOWN
            log(f"indexer {indexer} entered cooldown for {INDEXER_COOLDOWN}s after {st['fails']} consecutive failures")


def torznab_items(indexer, params, errors=None, cache_key=None, net_events=None):
    now = time.time()
    if cache_key is not None:
        with _lock:
            cached = _torznab_cache.get(cache_key)
            if cached and (now - cached[0] < STREAM_TTL):
                is_err = cached[2] if len(cached) > 2 else False
                if is_err and errors is not None:
                    errors.append(indexer)
                return [dict(it) for it in cached[1]]

    qs = {"apikey": JACKETT_APIKEY, "extended": "1", "limit": "100", **params}
    url = f"{JACKETT_URL}/api/v2.0/indexers/{indexer}/results/torznab/api?{urllib.parse.urlencode(qs)}"
    try:
        xml = http_get(url, timeout=TORZNAB_TIMEOUT)
    except Exception as e:
        log(f"torznab {indexer} {params.get('q','')!r} failed: {e}")
        if errors is not None:
            errors.append(indexer)
        if net_events is not None:
            with _lock:
                net_events["fail"].add(indexer)
        if cache_key is not None and TORZNAB_ERR_TTL > 0:
            with _lock:
                _torznab_cache[cache_key] = (time.time() - STREAM_TTL + TORZNAB_ERR_TTL, [], True)
                if len(_torznab_cache) > 1000:
                    _torznab_cache.clear()
        return []
    try:
        root = ET.fromstring(xml)
    except ET.ParseError:
        return []
    if net_events is not None:
        with _lock:
            net_events["ok"].add(indexer)
    items = []
    for it in root.iter("item"):
        def tag(name):
            el = it.find(name)
            return (el.text or "").strip() if el is not None and el.text else ""

        enc_url = ""
        enc = it.find("enclosure")
        if enc is not None and "magnet:" not in (enc.get("url") or ""):
            enc_url = enc.get("url") or ""
        link = enc_url or tag("link")
        if not link.startswith("http") or "magnet:" in link:
            continue
        e = ext_of(link)
        if e in ARCHIVE:
            kind = "archive"
        elif e in PLAYABLE or not e:
            kind = "video"   # hoster page URLs without extension: let TorBox decide
        else:
            continue
        cats = [
            a.attrib.get("value", "")
            for a in it.findall("{http://torznab.com/schemas/2015/feed}attr")
            if a.attrib.get("name") == "category" and a.attrib.get("value")
        ]
        items.append({"title": tag("title"), "link": link, "size": tag("size"), "kind": kind, "indexer": indexer, "cats": cats})

    if cache_key is not None:
        with _lock:
            _torznab_cache[cache_key] = (time.time(), items, False)
            if len(_torznab_cache) > 1000:
                _torznab_cache.clear()

    return items


def host_of(url):
    h = urllib.parse.urlparse(url).netloc.lower()
    return h[4:] if h.startswith("www.") else h


_hosters = {"domains": set(), "ts": 0}


# ---------------- Direct hoster streaming ----------------
# Hosters con extractor propio se streamean directo (302 desde /r/) sin TorBox;
# TorBox queda como fallback secuencial si el extractor falla. Los tokens
# firmados viven solo en memoria (_direct_cache), nunca en links.json.

DIRECT_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
             "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
DIRECT_BUDGET_S = 4.0
DIRECT_CACHE_MAX = 500
DIRECT_CACHE_MIN_REMAINING_S = 60
DIRECT_EMBED_MAX_BYTES = 512 * 1024

_direct_cache = {}  # link -> {"url": str, "valid_until": float}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a):
        return None


def _http_get_bounded(url, timeout, max_bytes, headers=None):
    """GET sin redirects; devuelve (status, headers, body) con body acotado.
    Solo lee cuerpo para 200 (sin Range) o 206 (con Range); otro status -> body vacío."""
    op = urllib.request.build_opener(_NoRedirect)
    req = urllib.request.Request(url, headers={"User-Agent": DIRECT_UA, **(headers or {})})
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


_ST_EMBED_RE = re.compile(
    r"getElementById\(\s*(['\"])robotlink\1\s*\)\.innerHTML\s*=\s*"
    r"(['\"])(?P<prefix>[^'\"]*)\2\s*\+\s*(?:['\"][\'\"]\s*\+\s*)?"
    r"\(\s*(['\"])(?P<payload>[^'\"]*)\4\s*\)"
    r"(?P<subs>(?:\.substring\(\s*\d+\s*\))+)\s*;",
    re.S,
)
_ST_SUB_RE = re.compile(r"\.substring\(\s*(\d+)\s*\)")
_ST_PATH_RE = re.compile(r"^/(?:e|v)/([A-Za-z0-9]+)/?$")
_ST_CDN_HOST_RES = [
    re.compile(p) for p in os.environ.get(
        "WEBDL_STREAMTAPE_CDN_HOST_RES", r"^[0-9]+\.tapecontent\.net$"
    ).split(",") if p.strip()]
_VOE_PATH_RE = re.compile(r"^/e/([a-z0-9]{12})/?$")
# Hosts alias VOE rotan cada ~24-48h: "*" habilita cualquier host HTTPS público
# validado contra SSRF; un CSV explícito fija allowlist estricta ("" deshabilita).
_voe_alias_env = os.environ.get("WEBDL_VOE_ALIAS_HOSTS", "*").strip()
_VOE_ALIAS_HOSTS = (
    None if _voe_alias_env == "*"
    else {h.strip().lower() for h in _voe_alias_env.split(",") if h.strip()}
)
_PUBLIC_FQDN_RE = re.compile(
    r"^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+"
    r"(?:[a-z]{2,63}|xn--[a-z0-9-]{2,59})$"
)
_RESERVED_TLDS = frozenset({
    "local", "localhost", "internal", "lan", "home",
    "arpa", "example", "invalid", "test",
})
_VOE_CDN_HOST_RES = [
    re.compile(p) for p in os.environ.get(
        "WEBDL_VOE_CDN_HOST_RES",
        r"^usercontent-media-cdn-[a-z0-9]+\.latencywriter-uplink\.com$"
    ).split(",") if p.strip()]
_VOE_SCRIPT_RE = re.compile(
    r"<script[^>]*\btype\s*=\s*(['\"])application/json\1[^>]*>(.*?)</script>",
    re.S)
_VOE_JUMP_RE = re.compile(
    r"(?:window\.)?location(?:\.href)?\s*=\s*(['\"])(https://[^'\"]+)\1")
_VOE_URI_ATTR_RE = re.compile(r"URI\s*=\s*(['\"])(.*?)\1")
_VOE_MARKERS = ("@$", "^^", "~@", "%?", "*~", "!!", "#&")
_VOE_MASTER_MAX_BYTES = 256 * 1024


def _direct_input_host(link):
    """Host activo para streaming directo si la URL de entrada es válida; si no, None."""
    if not isinstance(link, str) or not link:
        return None
    try:
        u = urllib.parse.urlparse(link)
        if (u.scheme != "https" or u.username or u.password or u.fragment
                or u.port not in (None, 443)):
            return None
        host = (u.hostname or "").lower()
        if host not in _ACTIVE_DIRECT:
            return None
        spec = _DIRECT_HOST_SPEC.get(host)
        if spec is None or not spec["path_re"].match(u.path):
            return None
        if spec["strict_url"] and (_bad_url_chars(link) or u.query):
            return None
        return host
    except Exception:
        return None


def _streamtape_cdn_allowed(url, embed_id):
    """True solo para el CDN firmado esperado de Streamtape (302 de get_video)."""
    try:
        u = urllib.parse.urlparse(url)
        if (u.scheme != "https" or u.username or u.password or u.fragment
                or u.port not in (None, 443)):
            return False
        host = (u.hostname or "").lower()
        if not any(r.match(host) for r in _ST_CDN_HOST_RES):
            return False
        path = u.path or ""
    except Exception:
        return False
    prefix = f"/radosgw/{embed_id}/"
    if not path.startswith(prefix) or path == prefix:
        return False
    low = path.lower()
    if (any(ord(c) < 0x20 or c == " " for c in path)
            or "%2e" in low or "%2f" in low or "%5c" in low or "%20" in low):
        return False
    return not any(seg in (".", "..") for seg in path.split("/"))


def _extract_streamtape(link, deadline):
    """Extrae la URL firmada get_video del embed y valida una muestra Range.
    Devuelve (url, expires_epoch) o None."""
    try:
        if _DIRECT_HOST_FAMILY.get(_direct_input_host(link)) != "streamtape":
            return None
        u = urllib.parse.urlparse(link)
        m = _ST_PATH_RE.match(u.path)
        if not m:
            return None
        embed_id = m.group(1)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        status, _h, body = _http_get_bounded(link, min(remaining, 10), DIRECT_EMBED_MAX_BYTES)
        if status != 200 or len(body) > DIRECT_EMBED_MAX_BYTES:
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
        vu = urllib.parse.urlparse(raw)
        if (vu.scheme != "https"
                or (vu.hostname or "").lower() not in _STREAMTAPE_HOSTS
                or vu.username or vu.password or vu.port not in (None, 443)
                or vu.path != "/get_video"):
            return None
        q = urllib.parse.parse_qs(vu.query)
        vid = (q.get("id") or [""])[0]
        tok = (q.get("token") or [""])[0]
        exp_s = (q.get("expires") or [""])[0]
        if vid != embed_id or not tok or not exp_s.isdigit():
            return None
        expires = int(exp_s)
        if expires <= time.time():
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        status, headers, body = _http_get_bounded(
            raw, min(remaining, 10), 1024,
            headers={"Range": "bytes=0-1023"})
        if status == 302:
            loc = headers.get("Location") or ""
            if not _streamtape_cdn_allowed(loc, embed_id):
                return None
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            status, headers, body = _http_get_bounded(
                loc, min(remaining, 10), 1024,
                headers={"Range": "bytes=0-1023"})
        crm = re.fullmatch(r"bytes 0-1023/(\d+)",
                           headers.get("Content-Range") or "")
        mime = (headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if (status != 206 or len(body) != 1024 or body[4:8] != b"ftyp"
                or mime != "video/mp4"
                or not crm or int(crm.group(1)) <= 1023):
            return None
        return raw, expires
    except Exception:
        return None


def _bad_url_chars(text):
    """True si la URL contiene espacios, controles ASCII, DEL o backslash."""
    return any(ord(c) < 0x21 or ord(c) == 0x7f or c == "\\" for c in text)


def _decode_voe_config(html, video_id):
    """Config VOE decodificada (dict validado) o None. html: bytes del embed/alias."""
    if len(html) > DIRECT_EMBED_MAX_BYTES:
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
    if len(value) > DIRECT_EMBED_MAX_BYTES:
        return None
    value = codecs.decode(value, "rot_13")
    for marker in _VOE_MARKERS:
        value = value.replace(marker, "")
    try:
        shifted = base64.b64decode(value, validate=True).decode("utf-8")
        if len(shifted) > DIRECT_EMBED_MAX_BYTES:
            return None
        raw = "".join(chr(ord(c) - 3) for c in shifted)
        config = json.loads(base64.b64decode(raw[::-1], validate=True))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(config, dict):
        return None
    if (config.get("file_code") != video_id
            or not isinstance(config.get("source"), str)):
        return None
    return config


def _safe_log_host(raw_url):
    """Hostname sanitizado para logs (solo [a-z0-9.-], <=128 chars, sin excepciones)."""
    try:
        host = (urllib.parse.urlparse(raw_url).hostname or "").lower()
    except Exception:
        return "?"
    clean = re.sub(r"[^a-z0-9.-]", "?", host)[:128]
    return clean or "?"


def _is_public_fqdn(host):
    """Validación sintáctica pura de FQDN público (sin I/O, sin IPs ni TLDs reservados)."""
    if not host or len(host) > 253 or not _PUBLIC_FQDN_RE.match(host):
        return False
    if host.rsplit(".", 1)[-1] in _RESERVED_TLDS:
        return False
    return host not in _VOE_HOSTS


def _is_public_host_dns(host):
    """I/O DNS fail-closed: True solo si TODAS las IPs resueltas son globalmente enrutables."""
    try:
        infos = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    except OSError:
        return False
    if not infos:
        return False
    for info in infos:
        try:
            ip = ipaddress.ip_address(info[4][0])
        except ValueError:
            return False
        eff = getattr(ip, "ipv4_mapped", None) or ip
        if not (eff.is_global and not (
                eff.is_private or eff.is_loopback or eff.is_link_local
                or eff.is_multicast or eff.is_reserved or eff.is_unspecified)):
            return False
    return True


def _voe_alias_allowed(url, video_id):
    """True solo para el alias literal /e/<mismo-id> permitido (puro, sin I/O)."""
    if not isinstance(url, str) or not url or _bad_url_chars(url):
        return False
    try:
        u = urllib.parse.urlparse(url)
        if (u.scheme != "https" or u.username or u.password or u.fragment
                or u.query or u.port not in (None, 443)):
            return False
        if u.path not in (f"/e/{video_id}", f"/e/{video_id}/"):
            return False
        host = (u.hostname or "").lower()
        if _VOE_ALIAS_HOSTS is not None:
            return host in _VOE_ALIAS_HOSTS
        return _is_public_fqdn(host)
    except Exception:
        return False


def _voe_js_jump_raw(html):
    """URL literal única de window.location del embed, o None."""
    if len(html) > DIRECT_EMBED_MAX_BYTES:
        return None
    try:
        text = html.decode("utf-8")
    except UnicodeDecodeError:
        return None
    targets = {m.group(2) for m in _VOE_JUMP_RE.finditer(text)}
    if len(targets) != 1:
        return None
    return next(iter(targets))


def _voe_js_jump(html, video_id):
    """URL del salto literal window.location del embed, o None si no hay un único
    destino idéntico que cumpla la política de alias."""
    target = _voe_js_jump_raw(html)
    return target if (target is not None and _voe_alias_allowed(target, video_id)) else None


def _voe_source_allowed(url):
    """True solo para master.m3u8 HTTPS en el CDN firmado observado de VOE."""
    if not isinstance(url, str) or not url or _bad_url_chars(url):
        return False
    try:
        u = urllib.parse.urlparse(url)
        if (u.scheme != "https" or u.username or u.password or u.fragment
                or u.port not in (None, 443)):
            return False
        host = (u.hostname or "").lower()
        if not any(r.match(host) for r in _VOE_CDN_HOST_RES):
            return False
        return u.path.endswith("/master.m3u8")
    except Exception:
        return False


def _voe_media_uri_allowed(uri, source_url, base_host):
    """True si la URI de playlist resuelve en el mismo host CDN con path .m3u8."""
    if not uri or _bad_url_chars(uri):
        return False
    try:
        u = urllib.parse.urlparse(urllib.parse.urljoin(source_url, uri))
        if (u.scheme != "https" or u.username or u.password or u.fragment
                or u.port not in (None, 443)):
            return False
        return (u.hostname or "").lower() == base_host and u.path.endswith(".m3u8")
    except Exception:
        return False


def _voe_master_valid(body, source_url):
    """True si el master HLS es válido y todas sus URIs resuelven al mismo CDN."""
    if len(body) > _VOE_MASTER_MAX_BYTES:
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
                if not _voe_media_uri_allowed(m.group(2), source_url, base_host):
                    return False
            continue
        if not _voe_media_uri_allowed(line, source_url, base_host):
            return False
        if pending:
            found = True
            pending = False
    return found and not pending


def _extract_voe(link, deadline):
    """Extrae la URL master.m3u8 firmada del embed VOE y valida el master.
    Devuelve (url, None) — expiry no demostrado: éxito sin caché — o None."""
    try:
        m = _VOE_PATH_RE.match(urllib.parse.urlparse(link).path)
        if not m:
            return None
        video_id = m.group(1)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            log("voe miss: reason=deadline")
            return None
        status, _, body = _http_get_bounded(
            link, remaining, DIRECT_EMBED_MAX_BYTES)
        if status != 200:
            log(f"voe miss: reason=embed_http_{status}")
            return None
        config = _decode_voe_config(body, video_id)
        if config is None:
            raw_target = _voe_js_jump_raw(body)
            if raw_target is None:
                log("voe miss: reason=jump_none")
                return None
            if not _voe_alias_allowed(raw_target, video_id):
                log(f"voe miss: reason=jump_rejected host={_safe_log_host(raw_target)}")
                return None
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                log("voe miss: reason=deadline")
                return None
            alias_host = (urllib.parse.urlparse(raw_target).hostname or "").lower()
            if _VOE_ALIAS_HOSTS is None and not _is_public_host_dns(alias_host):
                log(f"voe miss: reason=dns_rejected host={_safe_log_host(raw_target)}")
                return None
            status, _, body = _http_get_bounded(
                raw_target, remaining, DIRECT_EMBED_MAX_BYTES)
            if status != 200:
                log(f"voe miss: reason=alias_http_{status}")
                return None
            config = _decode_voe_config(body, video_id)
            if config is None:
                log("voe miss: reason=decode_failed")
                return None
        source = config["source"]
        if not _voe_source_allowed(source):
            log(f"voe miss: reason=source_rejected host={_safe_log_host(source)}")
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            log("voe miss: reason=deadline")
            return None
        status, _, master = _http_get_bounded(
            source, remaining, _VOE_MASTER_MAX_BYTES)
        if status != 200:
            log(f"voe miss: reason=master_http_{status}")
            return None
        if not _voe_master_valid(master, source):
            log("voe miss: reason=master_invalid")
            return None
        expires = None
        em = re.search(r"[?&]e=(\d+)", source)
        if em:
            expires = time.time() + int(em.group(1))
        return source, expires
    except Exception:
        return None


def _env_hosts(name, default):
    """Conjunto de hosts (lower) desde una lista CSV en env, con default."""
    return {h.strip().lower() for h in os.environ.get(name, default).split(",")
            if h.strip()}


# Familias de hosters con extractor directo. Los dominios rotan: los hosts de
# entrada de cada familia se definen por env (defaults = dominios observados).
_STREAMTAPE_HOSTS = _env_hosts("WEBDL_STREAMTAPE_HOSTS", "streamtape.com")
_VOE_HOSTS = _env_hosts("WEBDL_VOE_HOSTS", "voe.sx")
# Spec declarativa por familia: dominios que rota el sitio via env; la forma de
# URL (path_re / strict_url) es intrinseca del hoster y vive en la spec.
_DIRECT_FAMILIES = {
    "streamtape": {
        "hosts": _STREAMTAPE_HOSTS,
        "path_re": _ST_PATH_RE,
        "strict_url": False,
        "extract": _extract_streamtape,
    },
    "voe": {
        "hosts": _VOE_HOSTS,
        "path_re": _VOE_PATH_RE,
        "strict_url": True,
        "extract": _extract_voe,
    },
}
def _fetch_hls_rewritten(url, max_bytes=_VOE_MASTER_MAX_BYTES, timeout=10):
    """Descarga un playlist .m3u8 y reescribe sus URIs a absolutas contra su
    propia URL. Necesario porque algunos clientes resuelven URIs relativas
    contra la URL pre-redirect de /r/ en vez del destino del 302.
    Devuelve el cuerpo reescrito o None si no es playlist valida o falla."""
    if not urllib.parse.urlparse(url).path.lower().endswith(".m3u8"):
        return None
    try:
        status, _, body = _http_get_bounded(url, timeout, max_bytes)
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


_DIRECT_EXTRACTORS = {
    h: spec["extract"] for spec in _DIRECT_FAMILIES.values()
    for h in spec["hosts"]}
_DIRECT_HOST_SPEC = {
    h: spec for spec in _DIRECT_FAMILIES.values() for h in spec["hosts"]}
_DIRECT_HOST_FAMILY = {
    h: name for name, spec in _DIRECT_FAMILIES.items()
    for h in spec["hosts"]}

_direct_env = os.environ.get("WEBDL_DIRECT_HOSTERS", "streamtape.com,voe.sx").strip()
if _direct_env == "*":
    _ACTIVE_DIRECT = set(_DIRECT_EXTRACTORS)
else:
    _ACTIVE_DIRECT = {
        h.strip().lower() for h in _direct_env.split(",") if h.strip()
    } & set(_DIRECT_EXTRACTORS)


def _try_direct(link):
    """URL firmada del hoster para streaming directo, o None (fallback TorBox).
    Extractores devuelven (url, expires_epoch) cacheable o (url, None) sin caché."""
    host = _direct_input_host(link)
    if host is None:
        return None
    t0 = time.monotonic()
    deadline = t0 + DIRECT_BUDGET_S
    try:
        with _lock:
            ent = _direct_cache.get(link)
        if ent and ent["valid_until"] > time.time() + DIRECT_CACHE_MIN_REMAINING_S:
            log(f"direct resolve host={host} result=cache-hit "
                f"elapsed_ms={int((time.monotonic() - t0) * 1000)}")
            return ent["url"]
        res = _DIRECT_EXTRACTORS[host](link, deadline)
        if not res:
            log(f"direct resolve host={host} result=miss "
                f"elapsed_ms={int((time.monotonic() - t0) * 1000)}")
            return None
        url, expires = res
        if expires is not None:
            with _lock:
                _direct_cache[link] = {
                    "url": url,
                    "valid_until": min(expires - 300, time.time() + 600),
                }
                if len(_direct_cache) > DIRECT_CACHE_MAX:
                    now = time.time()
                    for k in [k for k, v in _direct_cache.items()
                              if v["valid_until"] <= now]:
                        _direct_cache.pop(k, None)
                    if len(_direct_cache) > DIRECT_CACHE_MAX:
                        k = min(_direct_cache,
                                key=lambda kk: _direct_cache[kk]["valid_until"])
                        _direct_cache.pop(k, None)
        log(f"direct resolve host={host} result=ok "
            f"elapsed_ms={int((time.monotonic() - t0) * 1000)}")
        return url
    except Exception as e:
        log(f"direct resolve host={host} result=miss "
            f"elapsed_ms={int((time.monotonic() - t0) * 1000)} err={type(e).__name__}")
        return None


def supported_host(url):
    """Only emit hosters TorBox can actually resolve (allowlist, 6h cache)."""
    if _direct_input_host(url) is not None:
        return True
    if time.time() - _hosters["ts"] > 21600 or not _hosters["domains"]:
        try:
            data = json.loads(
                http_get(
                    "https://api.torbox.app/v1/api/webdl/hosters",
                    timeout=15,
                    headers={"Authorization": f"Bearer {TORBOX_API}"},
                )
            )
            domains = set()
            for h in data.get("data") or []:
                if h.get("status"):
                    for d in h.get("domains") or []:
                        domains.add(d.lower().lstrip("www."))
            _hosters["domains"] = domains
            _hosters["ts"] = time.time()
            log(f"hosters allowlist: {len(domains)} domains")
        except Exception as e:
            log(f"hosters fetch failed: {e}")
            if not _hosters["domains"]:
                return True  # fail open
    host = host_of(url)
    return any(host == d or host.endswith("." + d) for d in _hosters["domains"])


def is_resolver(url):
    host = host_of(url)
    return any(host == d or host.endswith("." + d) for d in RESOLVER_HOSTS)


def resolve_gate(url):
    """Emulate a link-gate countdown (/go/<id>) -> real destination URL."""
    cj = http.cookiejar.CookieJar()
    op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))

    def greq(u, data=None, headers=None):
        r = urllib.request.Request(u, data=data, headers={"User-Agent": UA, **(headers or {})})
        return op.open(r, timeout=30)

    html = greq(url).read().decode("utf8", "replace")
    tok = re.search(r'session_token":"([0-9A-Za-z]{64})"', html)
    csrf = re.search(r'csrf-token" content="([^"]+)"', html)
    act = re.search(r'endpoint = "([^"]+activity)"', html)
    comp = re.search(r'completeUrl="([^"]+)"', html)
    if not (tok and csrf and act and comp):
        raise RuntimeError("gate page format not recognized")
    tok, csrf = tok.group(1), csrf.group(1)
    act = act.group(1).replace("\\/", "/")
    comp = comp.group(1).replace("\\/", "/")
    headers = {
        "Content-Type": "application/json",
        "X-CSRF-TOKEN": csrf,
        "X-Requested-With": "XMLHttpRequest",
    }
    deadline = time.time() + GATE_TIMEOUT
    while time.time() < deadline:
        body = json.dumps({"session_token": tok, "event": "heartbeat", "active_delta": 4}).encode()
        res = json.loads(greq(act, data=body, headers=headers).read())
        if res.get("can_complete"):
            out = json.loads(greq(comp, data=json.dumps({"session_token": tok}).encode(), headers=headers).read())
            dest = (out or {}).get("destination_url")
            if dest and dest.startswith("http"):
                log(f"gate resolved -> {dest[:80]}")
                return dest
            raise RuntimeError(f"gate complete rejected: {str(out)[:120]}")
        time.sleep(4)
    raise RuntimeError("gate timeout")


def fmt_size(n):
    try:
        n = int(n)
    except Exception:
        return ""
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or u == "TB":
            return f"{n}B" if u == "B" else f"{n:.1f}{u}"
        n /= 1024
    return ""


def create_webdl(link):
    """createwebdownload with 429 backoff."""
    for wait in (0, 10, 30, 60):
        if wait:
            time.sleep(wait)
        try:
            return http_post_form("https://api.torbox.app/v1/api/webdl/createwebdownload", {"link": link})
        except RuntimeError as e:
            if "HTTP 429" not in str(e):
                raise
    raise RuntimeError("HTTP 429 after retries")


def _is_permanent_resolve_error(msg):
    low = (msg or "").lower()
    return any(tok in low for tok in (
        "not a valid link",
        "download_server_error",
        "invalid_link",
        "file not found",
        "http 400:",
        "http 404:",
        "http 410:",
        "http 422:",
        "torbox-state:",
        "no-video-in-archive",
        "unsupported",
        "extraction failed",
    ))


def is_failed(link):
    if not link:
        return False
    with _lock:
        ts = _failed.get(link)
        if ts is None:
            return False
        if time.time() - ts < FAILED_TTL:
            return True
        _failed.pop(link, None)
        return False


def mark_failed(link):
    if not link:
        return
    now = time.time()
    with _lock:
        _failed[link] = now
        real = (_links.get(link) or {}).get("gate_to")
        if real:
            _failed[real] = now
        if len(_failed) > 2000:
            _failed.clear()


def prefetch(link):
    """Optional background warm (gate -> webdl -> extraction) when PREFETCH=true."""
    if is_failed(link):
        return
    start_resolve(link)


def _set_progress(link, phase, pct=None):
    """Store user-facing progress for link (clean phase + optional 0-100 pct)."""
    if not link:
        return
    val = max(0, min(100, int(pct))) if pct is not None else None
    with _lock:
        _progress[link] = {"phase": phase, "pct": val, "ts": time.time()}
        if len(_progress) > 500:
            _progress.clear()


def _render_placeholder(link, is_probe=False):
    """Return path to a user-facing MP4 placeholder showing current progress (cached 10s).
    Probe requests get 45s (<60s Gelato ShortClip); client playback gets 600s (avoids EOF/nextTrack)."""
    fallback = os.path.join(DATA_DIR, "downloading.mp4")
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return fallback if os.path.exists(fallback) else None

    cache_key = (link, bool(is_probe))
    with _lock:
        info = dict(_progress.get(link) or {})
        cached = _ph_cache.get(cache_key)

    phase = info.get("phase") or "Preparando tu video..."
    pct = info.get("pct")
    bucket = (phase, pct if pct is not None else -1)
    now = time.time()
    if cached and os.path.exists(cached[2]):
        if now - cached[0] < 10 or (cached[1] == bucket and now - cached[0] < 30):
            return cached[2]

    ph_dir = "/tmp/webdl-ph"
    os.makedirs(ph_dir, exist_ok=True)
    h = hashlib.sha1((link or "default").encode("utf-8", "ignore")).hexdigest()[:12]
    tag = "p" if is_probe else "c"
    out_path = os.path.join(ph_dir, f"ph-{tag}-{h}-{int(now * 1000)}.mp4")

    title_txt = f"{phase} {pct}%" if pct is not None else phase
    title_esc = title_txt.replace("\\", "\\\\").replace(":", "\\:").replace("'", "\\'")
    sub_esc = "Sal y vuelve a reproducir en unos momentos"
    vf = [
        f"drawtext=expansion=none:text='{title_esc}':fontcolor=white:fontsize=42:x=(w-text_w)/2:y=300",
        f"drawtext=expansion=none:text='{sub_esc}':fontcolor=0x9ca3af:fontsize=24:x=(w-text_w)/2:y=435",
    ]
    if pct is not None:
        fill_w = max(8, int(600 * pct / 100))
        vf.insert(1, "drawbox=x=340:y=380:w=600:h=16:color=0x374151:t=fill")
        vf.insert(2, f"drawbox=x=340:y=380:w={fill_w}:h=16:color=0x38bdf8:t=fill")

    fps, dur = ("0.2", "45") if is_probe else ("0.2", "600")
    cmd = [
        ffmpeg, "-y", "-v", "error",
        "-f", "lavfi", "-i", f"color=c=0x111827:s=1280x720:r={fps}:d={dur}",
        "-f", "lavfi", "-i", f"anullsrc=r=24000:cl=stereo:d={dur}",
        "-vf", ",".join(vf),
        "-c:v", "libx264", "-preset", "ultrafast", "-tune", "stillimage", "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", "24k", "-shortest", "-movflags", "+faststart",
        out_path,
    ]
    try:
        r = subprocess.run(cmd, timeout=12, capture_output=True)
        if r.returncode == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0:
            with _lock:
                _ph_cache[cache_key] = (now, bucket, out_path)
                if len(_ph_cache) > 200:
                    _ph_cache.clear()
            try:
                for fn in os.listdir(ph_dir):
                    fp = os.path.join(ph_dir, fn)
                    if fp != out_path and os.path.isfile(fp) and (now - os.path.getmtime(fp) > 120):
                        os.remove(fp)
            except Exception:
                pass
            return out_path
    except Exception as e:
        log(f"placeholder render failed: {e}")

    return fallback if os.path.exists(fallback) else None


def resolve_next_episode_id(req_id):
    """Resolve the next episode id (S:E+1 or S+1:1 at season end) from req_id."""
    clean_id = (req_id or "").split("~", 1)[0].strip()
    m = re.match(r"^(tt\d+|tmdb:\d+):(\d+):(\d+)$", clean_id)
    if not m:
        return None
    ext_id, season, episode = m.group(1), int(m.group(2)), int(m.group(3))

    meta = cinemeta_meta("series", ext_id)
    tmdb_id = meta.get("tmdb_id") if meta else None
    if tmdb_id:
        eps = tmdb_season_episodes(tmdb_id, season)
        if eps:
            ordered = sorted([e for e in eps if e.get("episode_number")], key=lambda x: x["episode_number"])
            if ordered:
                k = _precombined_season_cutoff(ordered)
                if k is not None:
                    max_ep = ordered[k - 1]["episode_number"]
                elif _should_merge_short_season(ordered, ext_id, f"tmdb:{tmdb_id}"):
                    groups = _group_short_episodes(ordered)
                    max_ep = len(groups) if groups else ordered[-1]["episode_number"]
                else:
                    split_vids = _split_long_merged_episodes(ordered, season, "") if not _group_short_episodes(ordered) else None
                    max_ep = len(split_vids) if split_vids else ordered[-1]["episode_number"]
                    if ext_id.startswith("tt") and not _group_short_episodes(ordered) and max_ep < 20:
                        cm_len = len(_cinemeta_season_videos(ext_id).get(season) or [])
                        if cm_len > max_ep and cm_len - max_ep <= 4:
                            max_ep = cm_len
                if episode > max_ep:
                    return None
                if episode == max_ep:
                    next_eps = tmdb_season_episodes(tmdb_id, season + 1)
                    if any(e.get("episode_number") == 1 for e in next_eps):
                        return f"{ext_id}:{season + 1}:1"
                    return None

    return f"{ext_id}:{season}:{episode + 1}"


def _extract_bridge_link(stream_url):
    """Return hoster/resolver link if stream_url belongs to webdl-bridge, else None."""
    m = re.search(r"/r/([A-Za-z0-9_-]+)(?:\?.*)?$", stream_url or "")
    if not m:
        return None
    try:
        cand = b64d(m.group(1)).split("|", 1)[0]
    except Exception:
        return None
    if cand.startswith(("http://", "https://")) and (supported_host(cand) or is_resolver(cand)):
        return cand
    return None


def _fetch_ranked_next_streams(next_id):
    """Fetch ranked candidate streams from AIOStreams (if configured) or local streams_for."""
    if AIOSTREAMS_URL:
        try:
            url = f"{AIOSTREAMS_URL}/stream/series/{urllib.parse.quote(next_id, safe=':')}.json"
            body = http_get(url, timeout=max(TORZNAB_TIMEOUT + 25, 35))
            return json.loads(body).get("streams") or []
        except Exception as e:
            log(f"prefetch-next aiostreams error for {next_id}: {e}")
    return streams_for("series", next_id)


def prefetch_next_episode(req_id):
    """When an episode plays validly, warm the first valid webdl-bridge stream for the next episode
    only if no external addon ranks ahead of it."""
    if not PREFETCH_NEXT:
        return
    next_id = resolve_next_episode_id(req_id)
    if not next_id:
        return
    now = time.time()
    with _lock:
        ts = _prefetched_next.get(next_id)
        if ts and now - ts < max(STREAM_TTL, 1800):
            return
        _prefetched_next[next_id] = now
        if len(_prefetched_next) > 2000:
            _prefetched_next.clear()

    def run():
        try:
            streams = _fetch_ranked_next_streams(next_id)
            for idx, st in enumerate(streams):
                cand_link = _extract_bridge_link(st.get("url", ""))
                if cand_link is None:
                    log(f"prefetch-next {next_id}: stream[{idx}] is external addon, skipping")
                    return
                tier, is_cached = item_ready_state({"link": cand_link})
                if tier == 0 or is_cached:
                    log(f"prefetch-next {next_id}: stream[{idx}] already cached, skipping")
                    return
                if tier == 3 or is_failed(cand_link):
                    continue
                log(f"prefetch-next {next_id}: warming stream[{idx}] {cand_link[:80]}")
                ev = start_resolve(cand_link)
                if not ev.wait(timeout=BG_RESOLVE_TIMEOUT):
                    return
                res = getattr(ev, "result", None)
                if res and res[0] in ("redirect", "file", "files"):
                    log(f"prefetch-next {next_id}: ready ({res[0]})")
                    return
                log(f"prefetch-next {next_id}: stream[{idx}] failed ({res[1] if res else 'error'}), trying next")
        except Exception as e:
            log(f"prefetch-next error for {next_id}: {e}")

    _prefetch_pool.submit(run)


def extract_dir(web_id):
    return os.path.join(DATA_DIR, "extracted", str(web_id))


def _list_extracted_videos(out_dir):
    videos = []
    if not os.path.exists(out_dir):
        return videos
    for root, _, files in os.walk(out_dir):
        for fn in files:
            if ext_of(fn) in PLAYABLE:
                videos.append(os.path.relpath(os.path.join(root, fn), out_dir))
    videos.sort()
    return videos


def _cleanup_scratch(max_age_s=0):
    if not SCRATCH_DIR or not os.path.isdir(SCRATCH_DIR):
        return
    now = time.time()
    for name in os.listdir(SCRATCH_DIR):
        if not name.startswith("wdl-"):
            continue
        p = os.path.join(SCRATCH_DIR, name)
        try:
            if os.path.isdir(p) and (max_age_s <= 0 or (now - os.path.getmtime(p)) > max_age_s):
                shutil.rmtree(p, ignore_errors=True)
                log(f"cleaned scratch dir {p}")
        except Exception:
            pass


def _can_stage_on_scratch(expected_size):
    if not SCRATCH_DIR or expected_size <= 0 or expected_size > SCRATCH_MAX_BYTES:
        return False
    try:
        os.makedirs(SCRATCH_DIR, exist_ok=True)
        free_b = shutil.disk_usage(SCRATCH_DIR).free
        needed_b = int(expected_size * 2.2)
        return (free_b - needed_b) >= SCRATCH_MIN_FREE_BYTES
    except Exception:
        return False


def _stage_extracted_videos(src_dir, dst_dir):
    """Sequentially stream extracted playable files from fast scratch to persistent storage."""
    rels = _list_extracted_videos(src_dir)
    buf_sz = 16 * 1024 * 1024
    for rel in rels:
        s_path = os.path.join(src_dir, rel)
        d_path = os.path.join(dst_dir, rel)
        os.makedirs(os.path.dirname(d_path), exist_ok=True)
        part_path = d_path + ".part"
        try:
            with open(s_path, "rb") as rf, open(part_path, "wb") as wf:
                shutil.copyfileobj(rf, wf, buf_sz)
            os.replace(part_path, d_path)
            try:
                os.remove(s_path)
            except Exception:
                pass
        except Exception:
            if os.path.exists(part_path):
                try:
                    os.remove(part_path)
                except Exception:
                    pass
            raise
    return _list_extracted_videos(dst_dir)


def _is_secondary_volume(name: str) -> bool:
    if not name:
        return False
    # .part02.rar, .part2.rar, .part2, etc. (where part number >= 2)
    m = re.search(r"(?i)\.part0*(\d+)(?:\.rar)?$", name.strip())
    if m and int(m.group(1)) > 1:
        return True
    # .r00, .r01, etc.
    if re.search(r"(?i)\.r\d{2}$", name.strip()):
        return True
    # .002, .003, etc. (where number >= 2)
    m = re.search(r"(?i)\.0*(\d+)$", name.strip())
    if m and int(m.group(1)) > 1:
        return True
    return False


_EPISODE_MARKER_RE = re.compile(
    r"(?:\b[st]0*\d+\s*e0*\d+\b|\be0*\d+\s*-\s*e?0*\d+\b|\b(?:s|temporadas?|temp)[\s._-]*[\(\[]?0*\d+\b)", re.I
)
_RELEASE_SPLIT_RE = re.compile(
    r"(?:[\(\[]\s*(?:19\d{2}|20\d{2})\s*[\)\]]"
    r"|(?<=[\s._-])(?:19\d{2}|20\d{2})(?=[\s._-]+(?:full[\s._-]*hd|2160p|1080p|720p|576p|480p|4k|web[\s._-]*dl|webrip|hdrip|dvdrip|bdrip|brrip|bluray|blu[\s._-]*ray|remux|hdtv|latino|castellano|spanish|english|dual|mega|mediafire|gdrive|1fichier|megaup)\b)"
    r"|\b(?:full[\s._-]*hd|2160p|1080p|720p|576p|480p|4k|web[\s._-]*dl|webrip|hdrip|dvdrip|bdrip|brrip|bluray|blu[\s._-]*ray|remux|hdtv|s\d{1,2}e\d{1,3}|t\d{1,2}[\s._-]*e\d{1,3}|temp(?:oradas?)?[\s._-]*[\(\[]?\d+|latino|castellano)\b)",
    re.I,
)


def _item_fl_name(it):
    """Decode optional ?fl= filename from a torznab link, or fallback to URL path filename."""
    parsed = urllib.parse.urlparse(it.get("link", ""))
    qs = urllib.parse.parse_qs(parsed.query)
    if qs.get("fl"):
        try:
            return b64d(qs["fl"][0])
        except Exception:
            pass
    for seg in reversed(urllib.parse.unquote(parsed.path or "").split("/")):
        low = seg.lower()
        if any(low.endswith(ext) for ext in PLAYABLE + ARCHIVE):
            return seg
    return ""


def _norm_title(s):
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = re.sub(r"[^\w\s]", " ", s.lower())
    return re.sub(r"\s+", " ", s).strip()


def item_matches_request(it, media_type, titles, year):
    """Reject torznab items for wrong category, episode packs in movies, wrong year, or wrong title."""
    cats = it.get("cats") or []
    if cats:
        has_movie = any(c.startswith("2") for c in cats)
        has_tv = any(c.startswith("5") for c in cats)
        if media_type == "movie" and has_tv and not has_movie:
            return False
        if media_type == "series" and has_movie and not has_tv:
            return False

    raw_title = (it.get("title") or "").strip()
    fl_name = _item_fl_name(it)
    if _is_secondary_volume(fl_name) or _is_secondary_volume(raw_title):
        return False
    if media_type == "movie":
        if _EPISODE_MARKER_RE.search(raw_title) or _EPISODE_MARKER_RE.search(fl_name):
            return False

    raw = re.sub(r"-[A-Za-z0-9_]+$", "", raw_title)
    m = _RELEASE_SPLIT_RE.search(raw)
    cand_raw = raw[:m.start()] if m else raw
    ym = re.search(r"(19\d{2}|20\d{2})", raw[m.start():]) if m else None
    item_year = int(ym.group(1)) if ym else None
    if year and year.isdigit() and item_year is not None:
        req_year = int(year)
        if media_type == "movie" and abs(item_year - req_year) > 1:
            return False
        if media_type == "series" and item_year < req_year - 1:
            return False

    cand = _norm_title(cand_raw)
    if not cand:
        return False
    cand_nums = re.findall(r"\b\d+\b", cand)
    for t in titles:
        target = _norm_title(t)
        if not target:
            continue
        if cand == target:
            return True
        if cand_nums != re.findall(r"\b\d+\b", target):
            continue
        _sw = {"the", "de", "la", "el", "los", "las", "of", "a", "y", "and", "del"}
        _ct = {w for w in cand.split() if w not in _sw}
        _tt = {w for w in target.split() if w not in _sw}
        if _ct and _ct == _tt:
            return True
        if difflib.SequenceMatcher(None, cand, target).ratio() >= 0.92:
            return True
    return False


def _extract_season_ep(it):
    """Extract (item_season, ep_range) from ?fl= filename or item title."""
    if isinstance(it, str):
        fl = it
    else:
        fl = _item_fl_name(it) or it.get("title", "")
    # Season: T1, _T1.rar, S01, S1 - 02, 1x02
    sm = re.search(r"(?:^|[\s._\-\[\(])(?:t|s)0*(\d+)(?=$|[\s._\-\]\)]|e\d+)|(?:^|[\s._\-\[\(])0*(\d+)x\d+\b", fl, re.I)
    item_season = int(next(g for g in sm.groups() if g is not None)) if sm else None
    # Episode range: E01 - 03, E01-E03
    rm = re.search(r"(?:^|[\s._\-\[\(]|\d)e0*(\d+)\s*-\s*e?0*(\d+)\b", fl, re.I)
    if rm:
        return item_season, (int(rm.group(1)), int(rm.group(2)))
    # Single episode: S01E02, E13, S4 - 02, 1x02, Cap 02
    em = re.search(r"(?:^|[\s._\-\[\(])s0*\d+\s*(?:e|\s*-\s*)0*(\d+)\b|(?:^|[\s._\-\[\(])e0*(\d+)\b|(?:^|[\s._\-\[\(])\d+x0*(\d+)\b|\bcap(?:itulo)?\s*0*(\d+)\b", fl, re.I)
    if em:
        ep = int(next(g for g in em.groups() if g is not None))
        return item_season, (ep, ep)
    return item_season, None


def resolve_target_episode(items, season, episode, season_pairing=None):
    """Determine target episode number supporting absolute series numbering and paired short segments."""
    if season is None or episode is None:
        return episode
    parsed = [_extract_season_ep(it) for it in items]
    cur_mins = [rng[0] for s, rng in parsed if s == season and rng]
    cur_maxs = [rng[1] for s, rng in parsed if s == season and rng]
    cur_min = min(cur_mins, default=0)
    cur_max = max(cur_maxs, default=0)

    if season > 1:
        prev_max = max((rng[1] for s, rng in parsed if s is not None and s < season and rng), default=0)
        if cur_min > 1 and prev_max > 0 and cur_min > prev_max:
            offset = prev_max if cur_min == prev_max + 1 else (cur_min - 1)
            return offset + episode

    if season_pairing:
        ep_map, paired_total, raw_total = season_pairing
        if ep_map and paired_total < raw_total and episode in ep_map:
            if cur_min == 1 and 0 < cur_max <= paired_total + 1 and cur_max < raw_total * 0.75:
                return ep_map[episode]
    return episode


def filter_series_items(found, season, episode, season_pairing=None):
    """Filter items by season and mapped episode number per indexer."""
    by_ix = {}
    for it in found:
        by_ix.setdefault(it.get("indexer"), []).append(it)
    target_by_ix = {
        ix: resolve_target_episode(ix_items, season, episode, season_pairing=season_pairing)
        for ix, ix_items in by_ix.items()
    }
    explicit_seasons_by_ix = {
        ix: {s for it in ix_items for s, _ in [_extract_season_ep(it)] if s is not None}
        for ix, ix_items in by_ix.items()
    }
    out = []
    for it in found:
        ix = it.get("indexer")
        s, rng = _extract_season_ep(it)
        if season is not None:
            if s is not None and s != season:
                continue
            exp_seasons = explicit_seasons_by_ix.get(ix) or set()
            if s is None and season in exp_seasons and len(exp_seasons) > 1:
                continue
        target_ep = target_by_ix.get(ix, episode)
        if target_ep is not None and rng is not None and not (rng[0] <= target_ep <= rng[1]):
            continue
        it_copy = dict(it)
        it_copy["_target_ep"] = target_ep
        it_copy["_ep_mapped"] = (target_ep != episode)
        it_copy["_season_matched"] = (s == season)
        out.append(it_copy)
    return out


def dest_entry(it):
    """Return (real_link, entry) for the torznab item, following gate_to."""
    with _lock:
        e = _links.get(it["link"]) or {}
        real = (e.get("gate_to") or it["link"]) if is_resolver(it["link"]) else it["link"]
        return real, _links.get(real) or {}


def item_ready_state(it):
    """Classify item ready state: (tier, is_cached).
    tier 0: playable immediately (extracted on disk or direct playable video on TorBox) -> cached=True
    tier 1: in progress or archive on TorBox pending extraction -> cached=False
    tier 2: uncached / not started -> cached=False
    tier 3: permanent failure / dead link -> cached=False
    """
    real, entry = dest_entry(it)
    web_id = entry.get("web_id")
    files = entry.get("files") or ([entry["file"]] if entry.get("file") else [])
    if web_id and not files:
        disk_files = _list_extracted_videos(extract_dir(web_id))
        if disk_files:
            files = disk_files
            with _lock:
                _links[real] = dict(entry, files=files)
                save_links()
    if web_id and files:
        p = os.path.join(extract_dir(web_id), files[0])
        if os.path.exists(p):
            return (0, True)

    if web_id and entry.get("direct"):
        return (0, True)

    with _lock:
        in_flight = it.get("link") in _jobs or real in _jobs

    if in_flight:
        return (1, False)

    if is_failed(it.get("link", "")) or is_failed(real):
        return (3, False)

    if not web_id:
        return (2, False)

    try:
        item = torbox_mylist(web_id)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            with _lock:
                _links.pop(real, None)
                save_links()
            return (2, False)
        return (1, False)
    except Exception:
        return (1, False)

    if not item:
        with _lock:
            _links.pop(real, None)
            save_links()
        return (2, False)

    if webdl_ready(item):
        video, archive = classify_files(item)
        if video and not archive:
            with _lock:
                entry = _links.setdefault(real, {})
                entry["web_id"] = web_id
                entry["direct"] = True
                save_links()
            return (0, True)
        if archive:
            return (1, False)
    return (1, False)


_SEASON_PACK_LABEL_RE = re.compile(
    r"[.\s_-]*\btemporadas?\s*:?[.\s,_-]*\d+(?:[.\s,_-]+(?:y\b|&)?[.\s,_-]*\d+)*(?=[.\s_-]|$)",
    re.I,
)


def clean_stream_title(raw_title):
    """Sanitize release title so AIOStreams StreamParser/FileParser don't strip prefixes on ':' or misparse 'Temporadas: 1, 2 y 3' as episodes."""
    t = _SEASON_PACK_LABEL_RE.sub("", raw_title or "")
    t = t.replace(":", "")
    t = re.sub(r"\.{2,}", ".", t)
    t = re.sub(r"\s{2,}", " ", t)
    return t.strip(" .")


def build_stream_filename(it, media_type, titles, year):
    raw = it.get("title") or ""
    fallback = clean_stream_title(raw)
    if media_type != "series" or not re.fullmatch(r"(?:19|20)\d{2}", str(year or "")):
        return fallback
    split = _RELEASE_SPLIT_RE.search(raw)
    if not split:
        return fallback
    head, tail = raw[:split.start()], raw[split.start():]
    pack = re.match(
        r"\btemp(?:oradas?)?[.\s:_-]*"
        r"(?:\(\s*\d{1,2}(?:\s*[-,]\s*\d{1,2})*\s*\)"
        r"|\[\s*\d{1,2}(?:\s*[-,]\s*\d{1,2})*\s*\]"
        r"|\d{1,2}(?:[.\s,_-]+(?:y[.\s,_-]+)?\d{1,2})*)"
        r"(?=$|[.\s,_-])", tail, re.I
    )
    if not pack:
        return fallback
    source_years = set(re.findall(r"\(\s*((?:19|20)\d{2})\s*\)", tail))
    if source_years != {str(year)}:
        return fallback
    stopwords = {"the", "de", "la", "el", "los", "las", "of", "a", "y", "and", "del"}
    candidate = _norm_title(head)
    tokens = sorted(w for w in candidate.split() if w not in stopwords)
    if not tokens:
        return fallback
    canonical = next((t for t in titles if t and
        sorted(w for w in _norm_title(t).split() if w not in stopwords) == tokens and
        re.findall(r"\b\d+\b", _norm_title(t)) == re.findall(r"\b\d+\b", candidate)), None)
    if canonical is None:
        return fallback
    tail = tail[pack.end():]
    tail = re.sub(r"\[\s*(?:19|20)\d{2}\s*\]|\(\s*(?:19|20)\d{2}\s*\)", "", tail)
    return clean_stream_title(f"{canonical} ({year}) {tail}")


def _direct_filename(filename, is_direct):
    """Marca '.direct' antes del ultimo -TAG para que el parser de AIOStreams
    conserve el release group (toma el ultimo -TOKEN) y el formatter la vea."""
    if not is_direct:
        return filename
    base, sep, tag = filename.rpartition("-")
    if not sep:
        return filename + ".direct"
    return base + ".direct-" + tag


def _search_pack_indexer(indexer, titles, media_type, year, errors, net_events=None):
    """Sequentially query titles for a slow/pack indexer, stopping on first match or error."""
    t_mode = "tvsearch" if media_type == "series" else "search"
    cache_tag = "tv_pack" if media_type == "series" else "movie_pack"
    items = []
    for t in titles:
        ix_errs = []
        res = torznab_items(
            indexer,
            {"t": t_mode, "q": t, "limit": 500},
            ix_errs,
            cache_key=(indexer, cache_tag, t.lower()),
            net_events=net_events,
        )
        if ix_errs:
            if errors is not None:
                errors.extend(ix_errs)
            break
        items.extend(res)
        if any(item_matches_request(it, media_type, titles, year) for it in res):
            break
    return items


def streams_for(media_type, req_id):
    with _lock:
        hit = _stream_cache.get(req_id)
        cached_found = hit[1] if (hit and time.time() - hit[0] < STREAM_TTL) else None

    if cached_found:
        ext_id, season, episode, name, found, season_pairing, titles, year = cached_found
    else:
        parts = req_id.split(":")
        if req_id.startswith("tmdb:"):
            ext_id = f"{parts[0]}:{parts[1]}"
            season = int(parts[2]) if len(parts) > 2 else None
            episode = int(parts[3]) if len(parts) > 3 else None
        else:
            ext_id = parts[0]
            season = int(parts[1]) if len(parts) > 1 else None
            episode = int(parts[2]) if len(parts) > 2 else None

        meta = cinemeta_meta(media_type, ext_id)
        name = meta.get("name") or ""
        year = (meta.get("year") or "")[:4] or (meta.get("releaseInfo") or "")[:4]
        log(f"stream req {req_id} -> '{name}' {year} S{season}E{episode}")
        if not name:
            return []

        # Search original title first (site titles are often English), then localized
        orig = (meta.get("original_name") or "").strip()
        titles = [t for t in dict.fromkeys([orig, name]) if t]

        active_indexers = []
        for ix in INDEXERS:
            if _indexer_in_cooldown(ix):
                log(f"skipping indexer {ix} (cooldown)")
            else:
                active_indexers.append(ix)
        caps_futs = {ix: _pool.submit(indexer_caps, ix) for ix in active_indexers}
        season_fut = None
        if media_type == "series" and season is not None and meta.get("tmdb_id"):
            season_fut = _pool.submit(tmdb_season_episodes, meta.get("tmdb_id"), season)

        caps_by_ix = {}
        for ix, fut in caps_futs.items():
            try:
                caps_by_ix[ix] = fut.result(timeout=4.5)
            except Exception as e:
                log(f"caps error for {ix}: {e}")
                caps_by_ix[ix] = {"tv_available": True, "supports_ep": True}

        seen, found, skipped, errors = set(), [], 0, []
        net_events = {"ok": set(), "fail": set()}
        futures = {}
        for indexer in active_indexers:
            caps = caps_by_ix.get(indexer, {"tv_available": True, "supports_ep": True})
            if media_type == "series" and season is not None:
                if not caps.get("tv_available", True):
                    continue
                if not caps.get("supports_ep", True):
                    fut = _pool.submit(_search_pack_indexer, indexer, titles, media_type, year, errors, net_events)
                    futures[fut] = indexer
                else:
                    for t in titles:
                        fut = _pool.submit(
                            torznab_items,
                            indexer,
                            {"t": "tvsearch", "q": t, "season": season, "ep": episode, "limit": 500},
                            errors,
                            (indexer, "tv_ep", t.lower(), season, episode),
                            net_events,
                        )
                        futures[fut] = indexer
            else:
                if not caps.get("supports_ep", True):
                    fut = _pool.submit(_search_pack_indexer, indexer, titles, media_type, year, errors, net_events)
                    futures[fut] = indexer
                else:
                    for t in titles:
                        q_year = f"{t} {year}".strip()
                        fut = _pool.submit(
                            torznab_items,
                            indexer,
                            {"t": "search", "q": q_year, "limit": 500},
                            errors,
                            (indexer, "movie", q_year.lower()),
                            net_events,
                        )
                        futures[fut] = indexer
                        fut2 = _pool.submit(
                            torznab_items,
                            indexer,
                            {"t": "search", "q": t, "limit": 500},
                            errors,
                            (indexer, "movie", t.lower()),
                            net_events,
                        )
                        futures[fut2] = indexer

        done, pending = concurrent.futures.wait(futures.keys(), timeout=TORZNAB_TIMEOUT + 0.5)
        for f in pending:
            with _lock:
                net_events["fail"].add(futures[f])
            errors.append("timeout")

        for f in done:
            ix = futures[f]
            try:
                res = f.result()
            except Exception as e:
                log(f"torznab future exception: {e}")
                with _lock:
                    net_events["fail"].add(ix)
                errors.append("error")
                res = []
            for it in res:
                if it["link"] in seen or (not supported_host(it["link"]) and not is_resolver(it["link"])):
                    continue
                seen.add(it["link"])
                if not item_matches_request(it, media_type, titles, year):
                    skipped += 1
                    continue
                found.append(it)
        with _lock:
            failed_ix = set(net_events["fail"])
            ok_ix = set(net_events["ok"])
        for ix in active_indexers:
            if ix in failed_ix:
                _record_indexer_fail(ix)
            elif ix in ok_ix:
                _record_indexer_ok(ix)
        if skipped:
            log(f"filtered {skipped} mismatched items for '{name}'")

        season_pairing = ({}, 0, 0)
        if season_fut:
            try:
                s_ids = (ext_id, f"tmdb:{meta.get('tmdb_id')}" if meta.get("tmdb_id") else None)
                season_pairing = build_paired_episode_map(season_fut.result(timeout=6), series_ids=s_ids)
            except Exception as e:
                log(f"season metadata error for {req_id}: {e}")

        if media_type == "series" and season is not None:
            found = filter_series_items(found, season, episode, season_pairing=season_pairing)

        if found:
            cache_ts = (time.time() - STREAM_TTL + 60) if errors else time.time()
            with _lock:
                _stream_cache[req_id] = (cache_ts, (ext_id, season, episode, name, found, season_pairing, titles, year))
                if len(_stream_cache) > 500:
                    _stream_cache.clear()

    futures = [_pool.submit(item_ready_state, it) for it in found]
    states = dict(zip(map(id, found), (f.result() for f in futures)))
    # tier 0 first (cached/ready), then tier 1, tier 2, tier 3 (failed)
    # also prefer exact season matches over unspecific ones
    found = sorted(found, key=lambda it: (states[id(it)][0], 0 if it.get("_season_matched") else 1))
    log(f"found {len(found)} hoster items for '{name}'")

    ep_map, paired_total, raw_total = season_pairing if season_pairing else ({}, 0, 0)

    streams = []
    prefetched_ix = set()
    for it in found:
        host = host_of(it.get("link", ""))
        size = fmt_size(it.get("size", 0))
        is_direct = _direct_input_host(it.get("link", "")) is not None
        tag = "📦" if it.get("kind") == "archive" else ("▶" if is_direct else "🌐")
        target_ep = it.get("_target_ep", episode)
        if season is not None and target_ep is not None:
            if not it.get("_ep_mapped") and ep_map and episode in ep_map and paired_total < raw_total:
                ep_ctx = f"{ext_id}:{season}:{target_ep}~{ep_map[episode]}/{paired_total}/{raw_total}"
            else:
                ep_ctx = f"{ext_id}:{season}:{target_ep}"
        else:
            ep_ctx = req_id

        tier, is_cached = states.get(id(it), (2, False))
        badge = "[TB+] ⚡" if (is_cached or is_direct) else "[TB] ⏳"
        clean_title = clean_stream_title(it.get("title", ""))
        meta_line = f"{tag}{host}" + (f" • 💾{size}" if size else "") + " • 👤 1"
        streams.append(
            {
                "name": f"{badge}WebDL {it.get('indexer','')}".strip(),
                "title": f"{clean_title}\n{meta_line}",
                "url": f"{PUBLIC_BASE}/r/{b64e(it['link'] + '|' + ep_ctx + '|' + req_id)}",
                "behaviorHints": {
                    "service": "torbox",
                    "cached": is_cached or is_direct,
                    "filename": _direct_filename(
                        build_stream_filename(it, media_type, titles, year),
                        is_direct),
                },
            }
        )
        if PREFETCH and tier in (1, 2):
            ix = it.get("indexer", "")
            if ix not in prefetched_ix and len(prefetched_ix) < 2:
                prefetched_ix.add(ix)
                prefetch(it["link"])

    return streams


# ---------------- TorBox webdl ----------------

def torbox_mylist(web_id=None):
    qs = f"?id={web_id}" if web_id else ""
    data = json.loads(
        http_get(
            f"https://api.torbox.app/v1/api/webdl/mylist{qs}",
            timeout=20,
            headers={"Authorization": f"Bearer {TORBOX_API}"},
        )
    )
    d = data.get("data")
    if isinstance(d, list):
        return d[0] if d else None
    return d


def webdl_ready(item):
    if item.get("download_finished") or item.get("download_present"):
        return True
    state = str(item.get("download_state") or item.get("status") or "").lower()
    return any(s in state for s in ("completed", "cached", "seeding", "uploaded", "downloaded"))


def classify_files(item):
    files = item.get("files") or []
    playable, archives = [], []
    for f in files:
        e = ext_of(str(f.get("name") or f.get("short_name") or ""))
        if e in PLAYABLE:
            playable.append(f)
        elif e in ARCHIVE:
            archives.append(f)
    best = lambda l: max(l, key=lambda f: f.get("size") or 0) if l else None
    return best(playable), best(archives)


def requestdl_url(web_id, file_id=None, zip_link=False):
    return (
        "https://api.torbox.app/v1/api/webdl/requestdl"
        f"?token={urllib.parse.quote(TORBOX_API)}&web_id={web_id}"
        + (f"&file_id={file_id}" if file_id is not None else "")
        + ("&zip_link=true" if zip_link else "")
        + "&redirect=true"
    )


def download_and_extract(web_id, file_id, file_name=None, expected_size=0, progress_cb=None):
    """Download the archive from TorBox CDN and extract the largest video."""
    out_dir = extract_dir(web_id)
    os.makedirs(out_dir, exist_ok=True)
    existing = _list_extracted_videos(out_dir)
    if existing:
        log(f"extraction fast-path: {len(existing)} video(s) already extracted in {out_dir}")
        return existing

    cdn = requestdl_url(web_id, file_id=file_id)
    real = http_get_noredirect(cdn, timeout=20) or cdn
    stage_root = None
    dl_dir = out_dir
    extract_target = out_dir
    aria_conns = ("1", "--disk-cache=128M")
    if _can_stage_on_scratch(expected_size):
        stage_root = os.path.join(SCRATCH_DIR, f"wdl-{web_id}-{os.getpid()}-{int(time.time()*1000)}")
        extract_target = os.path.join(stage_root, "out")
        os.makedirs(extract_target, exist_ok=True)
        dl_dir = stage_root
        aria_conns = ("4", "--disk-cache=64M")
    archive_path = os.path.join(
        dl_dir, f"src-{os.getpid()}-{int(time.time()*1000)}" + (ext_of(file_name or "") or ".rar"))
    log(f"downloading archive web_id={web_id} mode={'ssd-scratch' if stage_root else 'hdd-seq'} file={file_name or os.path.basename(archive_path)}")
    if progress_cb:
        progress_cb("Descargando...", 0)
    t_dl = time.time()
    try:
        aria2 = shutil.which("aria2c")
        if aria2:
            proc = subprocess.Popen(
                [aria2, "-x", aria_conns[0], "-s", aria_conns[0], "-k", "1M", aria_conns[1], "--file-allocation=none",
                 "--allow-overwrite=true", "--auto-file-renaming=false", "--quiet=true",
                 "--connect-timeout=15", "--timeout=30", "--max-tries=3", "--retry-wait=2",
                 "-U", UA, "-d", dl_dir, "-o", os.path.basename(archive_path), real],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            dl_deadline = t_dl + 900
            while proc.poll() is None:
                if time.time() > dl_deadline:
                    proc.kill()
                    raise subprocess.TimeoutExpired("aria2c", 900)
                if progress_cb and expected_size > 0 and os.path.exists(archive_path):
                    try:
                        pct = int(os.path.getsize(archive_path) * 100 / expected_size)
                        progress_cb("Descargando...", min(99, pct))
                    except Exception:
                        pass
                time.sleep(0.5)
            out_s, err_s = proc.communicate()
            if proc.returncode != 0:
                err_tail = (err_s or out_s or "").strip()[-200:]
                log(f"aria2c failed web_id={web_id} rc={proc.returncode}: {err_tail}")
                raise subprocess.CalledProcessError(proc.returncode, "aria2c", out_s, err_s)
        else:
            req = urllib.request.Request(real, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=600) as r, open(archive_path, "wb") as w:
                shutil.copyfileobj(r, w, 1024 * 1024)
        dl_s = max(time.time() - t_dl, 0.01)
        dl_sz = os.path.getsize(archive_path) if os.path.exists(archive_path) else 0
        mbps = (dl_sz / (1024 * 1024)) / dl_s
        log(f"downloaded archive web_id={web_id} size={fmt_size(dl_sz) or f'{dl_sz}B'} in {dl_s:.1f}s ({mbps:.1f} MB/s)")

        t_ex = time.time()
        if progress_cb:
            progress_cb("Procesando video...", None)
        log(f"extracting web_id={web_id} archive={os.path.basename(archive_path)} -> {extract_target}")
        try:
            subprocess.run(["bsdtar", "-xf", archive_path, "-C", extract_target], check=True, timeout=600)
        except subprocess.CalledProcessError as e:
            # likely encrypted (bsdtar can't do crypto): try unrar or 7z with known passwords
            log(f"bsdtar failed web_id={web_id} rc={e.returncode}; trying {len(ARCHIVE_PASSWORDS)} password(s)")
            sevenzip = shutil.which("7zz") or shutil.which("7z")
            is_7z = archive_path.lower().endswith(".7z")
            for idx, pw in enumerate(ARCHIVE_PASSWORDS, 1):
                if is_7z and sevenzip:
                    cmd = [sevenzip, "x", "-y", f"-p{pw}", f"-o{extract_target}", archive_path]
                elif is_7z:
                    cmd = ["bsdtar", "-xf", archive_path, "-C", extract_target, f"--passphrase={pw}"]
                else:
                    cmd = ["unrar", "x", "-o+", f"-p{pw}", archive_path, extract_target + "/"]
                r = subprocess.run(cmd, timeout=600, capture_output=True)
                if r.returncode == 0:
                    log(f"archive extracted web_id={web_id} with password #{idx}")
                    break
                # Multi-part archives: unrar returns 1 (warning) or 3 (archive broken/CRC/next volume missing),
                # but valid playable files may have already been extracted from this part.
                if r.returncode in (1, 2, 3) and _list_extracted_videos(extract_target):
                    log(f"archive extractor exited {r.returncode} (multi-part volume) web_id={web_id}, found extracted playable videos")
                    break
            else:
                log(f"extraction failed web_id={web_id}: no working password")
                raise RuntimeError("extraction failed (encrypted archive, no working password)")
        for p in (archive_path, archive_path + ".aria2"):
            if os.path.exists(p):
                try:
                    os.remove(p)
                except Exception:
                    pass
        if stage_root is not None:
            if progress_cb:
                progress_cb("Guardando video...", None)
            t_mv = time.time()
            videos = _stage_extracted_videos(extract_target, out_dir)
            log(f"staged web_id={web_id} from scratch to data in {time.time() - t_mv:.1f}s: {len(videos)} video(s) {videos[:5]}")
        else:
            videos = _list_extracted_videos(out_dir)
        log(f"extracted web_id={web_id} in {time.time() - t_ex:.1f}s: {len(videos)} video(s) {videos[:5]}")
        return videos
    finally:
        for p in (archive_path, archive_path + ".aria2"):
            if os.path.exists(p):
                try:
                    os.remove(p)
                except Exception:
                    pass
        if stage_root and os.path.exists(stage_root):
            shutil.rmtree(stage_root, ignore_errors=True)


def ensure_webdl(link):
    """Return (item, web_id); creates the webdl on TorBox if needed."""
    with _lock:
        web_id = (_links.get(link) or {}).get("web_id")
    if web_id:
        try:
            item = torbox_mylist(web_id)
            if item:
                return item, web_id
        except Exception:
            pass
    log(f"creating webdl for {link[:80]}")
    res = create_webdl(link)
    web_id = (res.get("data") or {}).get("webdownload_id")
    if not web_id:
        raise RuntimeError(res.get("detail") or res.get("error") or "rejected")
    log(f"created webdl id={web_id} for {link[:80]}")
    with _lock:
        _links[link] = {"web_id": web_id}
        save_links()
    return None, web_id


def _parse_ep_ctx(ctx):
    """Parse context string 'ext_id:S:E' or 'ext_id:S:E~paired/paired_total/raw_total'.
    Returns (season, ep, paired_info) where paired_info is (paired_ep, paired_total, raw_total) or None."""
    if not ctx:
        return None, None, None
    m = re.search(r":(\d+):(\d+)(?:~(\d+)/(\d+)/(\d+))?$", ctx)
    if not m:
        return None, None, None
    ss, ee = int(m.group(1)), int(m.group(2))
    paired_info = None
    if m.group(3) and m.group(4) and m.group(5):
        paired_info = (int(m.group(3)), int(m.group(4)), int(m.group(5)))
    return ss, ee, paired_info


def _reconcile_ep_ctx(ctx, req_id):
    """Heal stale paired ep_ctx in persisted /r/ URLs when localized season metadata is pre-combined 1:1."""
    if not ctx or not req_id or ctx == req_id:
        return ctx
    m_req = re.match(r"^(tt\d+|tmdb:\d+):(\d+):(\d+)$", (req_id or "").strip())
    if not m_req:
        return ctx
    ext_id, req_s, req_e = m_req.group(1), int(m_req.group(2)), int(m_req.group(3))
    ctx_s, ctx_e, paired_info = _parse_ep_ctx(ctx)
    if ctx_s != req_s or ctx_e is None:
        return ctx
    paired_ep = paired_info[0] if paired_info else ctx_e
    if paired_ep >= req_e and ctx_e >= req_e:
        return ctx
    meta = cinemeta_meta("series", ext_id)
    tmdb_id = meta.get("tmdb_id") if meta else None
    if not tmdb_id:
        return ctx
    ep_map, paired_total, raw_total = build_paired_episode_map(
        tmdb_season_episodes(tmdb_id, req_s),
        series_ids=(ext_id, f"tmdb:{tmdb_id}"),
    )
    if ep_map and ep_map.get(req_e) == req_e and 0 < paired_total < raw_total:
        return f"{ext_id}:{req_s}:{req_e}~{req_e}/{paired_total}/{raw_total}"
    return ctx


def pick_episode(files, ctx):
    """Choose the extracted file matching ctx (season packs hold all eps)."""
    ss, ee, _ = _parse_ep_ctx(ctx)
    if ss is None or ee is None:
        return None
    pats = [
        rf"s0*{ss}e0*{ee}(?!\d)",
        rf"s?0*{ss}x0*{ee}(?!\d)",
        rf"(?<![a-z0-9])e0*{ee}(?!\d)",
        rf"^0*{ee}\s*[-_.]",
        rf"(?<!\d)0*{ee}(?!\d)",
    ]
    for pat in pats:
        for f in files:
            if re.search(pat, os.path.basename(f).lower()):
                return f
    return None


def do_resolve(link, ctx=None):
    """Blocking resolve. Returns (kind, target): kind 'redirect'|'files'."""
    orig_link = link
    _set_progress(orig_link, "Preparando tu video...")
    with _lock:
        entry = _links.get(link) or {}
    # Resolve link gates (/go/ countdown pages) to the real hoster URL first;
    # cache the mapping so replays skip the countdown.
    if is_resolver(link):
        if entry.get("gate_to"):
            link = entry["gate_to"]
        else:
            real = resolve_gate(link)
            with _lock:
                _links[link] = {"gate_to": real, "gate_from": link}
                save_links()
            link = real
        with _lock:
            entry = _links.get(link) or {}
    # Direct hoster streaming first (registry); TorBox only as fallback.
    direct_url = _try_direct(link)
    if direct_url:
        with _lock:
            _failed.pop(orig_link, None)
            _failed.pop(link, None)
        return "redirect", direct_url
    # already extracted?
    web_id = entry.get("web_id")
    files = entry.get("files") or ([entry["file"]] if entry.get("file") else [])
    if web_id and not files:
        disk_files = _list_extracted_videos(extract_dir(web_id))
        if disk_files:
            files = disk_files
            with _lock:
                _links[link] = dict(entry, files=files)
                save_links()
    if web_id and files:
        p = os.path.join(extract_dir(web_id), files[0])
        if os.path.exists(p):
            return "files", (web_id, files)

    item, web_id = ensure_webdl(link)
    t0 = time.time()
    deadline = t0 + BG_RESOLVE_TIMEOUT
    last_state = None
    last_log_ts = 0.0
    while True:
        if item is None:
            item = torbox_mylist(web_id)
        if item and webdl_ready(item):
            video, archive = classify_files(item)
            log(f"webdl {web_id} ready in {time.time() - t0:.1f}s (video={bool(video)} archive={bool(archive)})")
            if video:
                with _lock:
                    _links[link] = {"web_id": web_id, "direct": True}
                    save_links()
                return "redirect", requestdl_url(web_id, file_id=video.get("id"))
            if archive:
                with _lock:
                    lk = _extract_locks.setdefault(web_id, threading.Lock())
                with lk:
                    # another link's job may have finished this web_id already
                    with _lock:
                        prev = (_links.get(link) or {}).get("files")
                    if prev:
                        return "files", (web_id, prev)
                    videos = download_and_extract(
                        web_id,
                        archive.get("id"),
                        archive.get("name") or archive.get("short_name"),
                        expected_size=archive.get("size") or item.get("size") or 0,
                        progress_cb=lambda ph, pc: _set_progress(orig_link, ph, pc),
                    )
                    if not videos:
                        return None, "no-video-in-archive"
                    with _lock:
                        _links[link] = {"web_id": web_id, "files": videos}
                        save_links()
                return "files", (web_id, videos)
            if item.get("files"):
                return None, "unsupported"
        if item:
            st = str(item.get("download_state") or item.get("status") or "")
            now = time.time()
            pct = item.get("progress")
            pct_val = int(pct * 100) if isinstance(pct, (int, float)) and pct <= 1 else (int(pct) if isinstance(pct, (int, float)) else None)
            _set_progress(orig_link, "Descargando...", pct_val)
            if st != last_state or (now - last_log_ts >= 30):
                pct_str = f"{pct * 100:.1f}%" if isinstance(pct, (int, float)) and pct <= 1 else str(pct)
                sz = fmt_size(item.get("size") or 0)
                log(f"webdl {web_id} state={st} progress={pct_str}" + (f" size={sz}" if sz else "") + f" elapsed={now - t0:.0f}s")
                last_state = st
                last_log_ts = now
            if any(x in st.lower() for x in ("failed", "error", "deleted", "expired")):
                return None, f"torbox-state:{st}"
        if time.time() > deadline:
            return None, f"downloading:{last_state or 'unknown'}"
        time.sleep(5)
        item = None


def _pick_extracted(web_id, videos, ctx):
    ss, ee, paired_info = _parse_ep_ctx(ctx)
    target_ctx = ctx
    if paired_info and ss is not None and ee is not None:
        paired_ep, paired_total, raw_total = paired_info
        max_ep = 0
        for v in videos:
            s_v, rng_v = _extract_season_ep({"title": os.path.basename(v)})
            if rng_v:
                max_ep = max(max_ep, rng_v[1])
        if 0 < max_ep <= paired_total + 1 and max_ep < raw_total * 0.75:
            target_ctx = re.sub(r":\d+:\d+(?:~.*)?$", f":{ss}:{paired_ep}", ctx)

    picked = pick_episode(videos, target_ctx)
    if not picked:
        if len(videos) > 1 and re.search(r":\d+:\d+", ctx or ""):
            return None, "episode-not-in-pack"  # better than serving the wrong episode
        picked = max(videos, key=lambda v: os.path.getsize(os.path.join(extract_dir(web_id), v)))
    p = os.path.join(extract_dir(web_id), picked)
    return "file", (web_id, picked, p, os.path.getsize(p))


def start_resolve(link):
    """Ensure a background resolve+extract job is running for link; return its Event."""
    with _lock:
        ev = _jobs.get(link)
        if ev is None:
            ev = threading.Event()
            _jobs[link] = ev
            ev.result = None
            owner = True
        else:
            owner = False
    if owner:
        def run():
            try:
                res = do_resolve(link)
                ev.result = res
                if res and res[0] is None and _is_permanent_resolve_error(res[1]):
                    mark_failed(link)
            except Exception as e:
                log(f"resolve error {link[:60]}: {e}")
                ev.result = (None, "error")
                if _is_permanent_resolve_error(str(e)):
                    mark_failed(link)
            finally:
                ev.set()
                with _lock:
                    _jobs.pop(link, None)
                    _progress.pop(link, None)
                    for k in [k for k, v in _active_req_ids.items() if v == link]:
                        _active_req_ids.pop(k, None)
        _bg_pool.submit(run)
    return ev


def resolve_async(link, ctx=None):
    """Fast-path check + bounded wait (RESOLVE_FAILFAST) on background job.
    Slow downloads/extractions continue in the background while /r/ serves downloading.mp4."""
    with _lock:
        e = _links.get(link) or {}
        real = e.get("gate_to") if is_resolver(link) else link
        entry = (_links.get(real) or {}) if real else {}
        web_id = entry.get("web_id")
        files = entry.get("files") or ([entry["file"]] if entry.get("file") else [])
    direct_real = _direct_input_host(real) is not None
    if web_id and files and not direct_real:
        p = os.path.join(extract_dir(web_id), files[0])
        if os.path.exists(p):
            return _pick_extracted(web_id, files, ctx)

    ev = start_resolve(link)
    if not ev.wait(timeout=RESOLVE_FAILFAST):
        return None, "downloading:in-progress"
    res = ev.result or (None, "timeout")
    if res[0] == "files":
        web_id, videos = res[1]
        return _pick_extracted(web_id, videos, ctx)
    return res


MANIFEST = {
    "id": "community.gcachuo.webdl-bridge",
    "version": "1.1.0",
    "name": "WebDL Bridge (hosters via TorBox)",
    "description": "Jackett torznab hoster links resolved through TorBox web downloads (rar/zip extracted server-side).",
    "resources": ["stream"],
    "types": ["movie", "series"],
    "idPrefixes": ["tmdb:", "tt"],
    "catalogs": [],
}


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body=b"", ctype="application/json", extra=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Access-Control-Allow-Origin", "*")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if body:
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # client gave up waiting (slow upstream); nothing to do

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/healthz":
            return self._send(200, b"ok", "text/plain")
        if path == "/manifest.json":
            return self._send(200, json.dumps(MANIFEST).encode())

        m_meta = re.match(r"^/(?:stremio/[^/]+/[^/]+/)?meta/series/([^/]+)\.json$", path)
        if m_meta:
            try:
                raw = http_get(f"{META_UPSTREAM}{self.path}", timeout=25)
                return self._send(200, sanitize_series_meta_bytes(raw, req_id=urllib.parse.unquote(m_meta.group(1))))
            except urllib.error.HTTPError as e:
                try:
                    err_body = e.read()
                except Exception:
                    err_body = b""
                return self._send(e.code, err_body, e.headers.get("Content-Type", "application/json"))
            except Exception as e:
                log(f"meta sanitize upstream error: {e}")
                return self._send(502, b'{"meta":null}')

        m = re.match(r"^/stream/(movie|series)/([^/]+)\.json$", path)
        if m:
            try:
                streams = streams_for(m.group(1), urllib.parse.unquote(m.group(2)))
            except Exception as e:
                log(f"streams_for error: {e}")
                streams = []
            return self._send(200, json.dumps({"streams": streams}).encode())

        m = re.match(r"^/r/([A-Za-z0-9_-]+)$", path)
        if m:
            try:
                parts = b64d(m.group(1)).split("|", 2)
                link = parts[0]
                ctx = parts[1] if len(parts) > 1 else ""
                req_id = parts[2] if len(parts) > 2 else ctx
            except Exception:
                return self._send(400, b"bad link", "text/plain")
            ctx = _reconcile_ep_ctx(ctx, req_id)
            log(f"resolve {link[:80]}")
            (kind, target) = resolve_async(link, ctx or None) or (None, "error")
            if kind == "redirect":
                with _lock:
                    _active_req_ids.pop(req_id, None)
                prefetch_next_episode(req_id)
                hls = _fetch_hls_rewritten(target)
                if (hls is None and _direct_input_host(link)
                        and urllib.parse.urlparse(target).path.lower()
                        .endswith(".m3u8")):
                    # Posible URL firmada caduca: evictar caché y re-extraer una vez
                    with _lock:
                        _direct_cache.pop(link, None)
                    fresh = _try_direct(link)
                    if fresh and fresh != target:
                        target = fresh
                        hls = _fetch_hls_rewritten(target)
                if hls is not None:
                    return self._send(200, hls, "application/vnd.apple.mpegurl")
                return self._send(302, b"", "text/plain", {"Location": target})
            if kind == "file":
                with _lock:
                    _active_req_ids.pop(req_id, None)
                prefetch_next_episode(req_id)
                web_id, fn, fpath, size = target
                return self._serve_file(web_id, fpath, fn, size)
            if isinstance(target, str) and target.startswith("downloading:"):
                if req_id:
                    with _lock:
                        _active_req_ids[req_id] = link
                        if len(_active_req_ids) > 500:
                            _active_req_ids.clear()
                ua = self.headers.get("User-Agent") or ""
                is_probe = ("Lavf/" in ua) or ("ffprobe" in ua.lower())
                ph = _render_placeholder(link, is_probe=is_probe)
                if ph and os.path.exists(ph):
                    return self._serve_file(0, ph, "downloading.mp4", os.path.getsize(ph))
                st = target.split(":", 1)[1]
                return self._send(503, f"webdl still downloading on TorBox ({st}) — retry in ~1min".encode(),
                                  "text/plain", {"Retry-After": "60"})
            if isinstance(target, str) and target.startswith("torbox-state:"):
                return self._send(502, f"webdl failed on TorBox: {target[13:]}".encode(), "text/plain")
            code = {"timeout": 503, "no-video-in-archive": 415, "unsupported": 415,
                    "episode-not-in-pack": 404}.get(target, 502)
            return self._send(code, f"webdl resolve failed: {target}".encode(), "text/plain")

        m = re.match(r"^/f/(\d+)/(.+)$", path)
        if m:
            web_id, rel = m.group(1), urllib.parse.unquote(m.group(2))
            fpath = os.path.normpath(os.path.join(extract_dir(web_id), rel))
            if fpath.startswith(extract_dir(web_id)) and os.path.exists(fpath):
                return self._serve_file(web_id, fpath, os.path.basename(fpath), os.path.getsize(fpath))
            return self._send(404, b"gone", "text/plain")

        log(f"404 path={self.path!r}")
        self._send(404, b"not found", "text/plain")

    def _serve_file(self, web_id, fpath, fn, size):
        range_h = self.headers.get("Range")
        start, end = 0, size - 1
        code = 200
        if range_h:
            rm = re.match(r"bytes=(\d*)-(\d*)", range_h)
            if rm:
                if rm.group(1):
                    start = int(rm.group(1))
                if rm.group(2):
                    end = min(int(rm.group(2)), size - 1)
                code = 206
        length = end - start + 1
        mime = {
            ".mp4": "video/mp4", ".m4v": "video/mp4", ".mkv": "video/x-matroska",
            ".webm": "video/webm", ".avi": "video/x-msvideo", ".mov": "video/quicktime",
            ".wmv": "video/x-ms-wmv", ".ts": "video/mp2t",
        }.get(ext_of(fn), "video/x-matroska")
        try:
            os.utime(extract_dir(web_id))  # TTL counts from last play (TorBox-style)
        except OSError:
            pass
        self.send_response(code)
        self.send_header("Content-Type", mime)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(length))
        if code == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        if web_id == 0:
            self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Disposition", f'inline; filename="{fn}"')
        self.end_headers()
        with open(fpath, "rb") as f:
            f.seek(start)
            remaining = length
            while remaining > 0:
                chunk = f.read(min(1024 * 1024, remaining))
                if not chunk:
                    break
                try:
                    self.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    break
                remaining -= len(chunk)

    def log_message(self, *a):
        pass


def janitor():
    """Hourly: drop extracted dirs idle longer than EXTRACT_TTL and prune their
    file entries (the web_id is kept — TorBox may still hold the source)."""
    while True:
        time.sleep(3600)
        try:
            cutoff = time.time() - EXTRACT_TTL
            base = os.path.join(DATA_DIR, "extracted")
            os.makedirs(base, exist_ok=True)
            for name in os.listdir(base):
                d = os.path.join(base, name)
                if os.path.isdir(d) and os.path.getmtime(d) < cutoff:
                    shutil.rmtree(d, ignore_errors=True)
                    log(f"janitor removed {d}")
            with _lock:
                changed = False
                for e in _links.values():
                    wid = e.get("web_id")
                    if wid and (e.get("file") or e.get("files")) and not os.path.isdir(extract_dir(wid)):
                        e.pop("file", None)
                        e.pop("files", None)
                        changed = True
                if changed:
                    save_links()
            _cleanup_scratch(7200)
        except Exception as e:
            log(f"janitor error: {e}")


def jellyfin_playback_watcher():
    """Poll Jellyfin active sessions to prefetch next episodes even when current ep uses another addon."""
    while True:
        time.sleep(JELLYFIN_POLL_INTERVAL)
        try:
            body = http_get(
                f"{JELLYFIN_URL}/Sessions?activeWithinSeconds=120",
                timeout=5,
                headers={"X-Emby-Token": JELLYFIN_API_KEY},
            )
            sessions = json.loads(body)
            for s in sessions:
                np = s.get("NowPlayingItem") or {}
                ps = s.get("PlayState") or {}
                if np.get("Type") != "Episode" or ps.get("IsPaused"):
                    continue
                if (ps.get("PositionTicks") or 0) < 100_000_000:
                    continue
                rt = np.get("RunTimeTicks") or 0
                if 0 < rt < 600_000_000:
                    continue
                stremio_id = ((np.get("ProviderIds") or {}).get("Stremio") or "").strip()
                if not stremio_id:
                    item_path = np.get("Path") or ""
                    if item_path.startswith("gelato://stub/"):
                        stremio_id = item_path[len("gelato://stub/"):].strip()
                if stremio_id:
                    with _lock:
                        in_dl = stremio_id in _active_req_ids
                    if not in_dl:
                        prefetch_next_episode(stremio_id)
        except Exception as e:
            log(f"jellyfin watcher error: {e}")


if __name__ == "__main__":
    load_links()
    _cleanup_scratch(0)
    log(f"webdl-bridge on :{PORT} indexers={INDEXERS} prefetch={PREFETCH} prefetch_next={PREFETCH_NEXT} scratch={bool(SCRATCH_DIR)}")
    threading.Thread(target=janitor, daemon=True).start()
    if PREFETCH_NEXT and JELLYFIN_URL and JELLYFIN_API_KEY:
        threading.Thread(target=jellyfin_playback_watcher, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
