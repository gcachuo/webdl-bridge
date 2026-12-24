"""Stream orchestration: streams_for, do_resolve, resolve_async, placeholders, and prefetch."""

import concurrent.futures
import hashlib
import json
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from webdl_bridge.http_utils import b64d, b64e, ext_of, fmt_size, host_of, http_get, log
from webdl_bridge.meta import (
    group_short_episodes,
    precombined_season_cutoff,
    split_long_merged_episodes,
)
from webdl_bridge.torznab import (
    build_stream_filename,
    clean_stream_title,
    direct_filename,
    extract_season_ep,
    filter_series_items,
    item_matches_request,
    query_titles,
)


class StreamResolver:
    """Coordinates Torznab search, direct/TorBox resolution, placeholders, and prefetching."""

    def __init__(
        self,
        settings,
        state,
        direct,
        meta,
        torznab,
        torbox,
        *,
        http_get_fn=http_get,
        log_fn=log,
    ):
        self.settings = settings
        self.state = state
        self.direct = direct
        self.meta = meta
        self.torznab = torznab
        self.torbox = torbox
        self.http_get = http_get_fn
        self.log = log_fn

    _PERMANENT_ERROR_MARKERS = (
        "extraction failed",
        "gate page format not recognized",
        "failed to decrypt file attributes",
        "invalid link or key",
        "file not found",
        "was not found",
        "no longer available",
        "missing an 'http://' or 'https://' protocol",
    )

    @classmethod
    def is_permanent_resolve_error(cls, msg):
        m = (msg or "").lower()
        if "http 4" in m and "429" not in m:
            return True
        return any(marker in m for marker in cls._PERMANENT_ERROR_MARKERS)

    def is_failed(self, link):
        with self.state.lock:
            ts = self.state.failed.get(link)
            if not ts:
                return False
            if time.time() - ts > self.settings.failed_ttl:
                self.state.failed.pop(link, None)
                return False
            return True

    def mark_failed(self, link):
        changed = False
        with self.state.lock:
            self.state.failed[link] = time.time()
            stale_keys = [
                k
                for k, v in self.state.golden_cache.items()
                if self.extract_bridge_link((v or {}).get("stream")) == link
            ]
            for k in stale_keys:
                del self.state.golden_cache[k]
                changed = True
            if changed:
                self.state.save_golden_cache()

    def set_progress(self, link, phase, pct=None):
        with self.state.lock:
            self.state.progress[link] = {"phase": phase, "pct": pct, "ts": time.time()}

    def prefetch(self, links):
        for link in links:
            if not link or self.is_failed(link):
                continue
            self.state.bg_pool.submit(self.start_resolve, link)

    def render_placeholder(self, link, text="Preparando tu video...", is_probe=False):
        """Render a short dynamic MP4 status card (cached 10s)."""
        now = time.time()
        with self.state.lock:
            p = self.state.progress.get(link) or {}
            phase = p.get("phase") or text
            pct = p.get("pct")
            bucket = (pct // 5 * 5) if pct is not None else int(now // 10)
            bkey = (phase, bucket)
            cached = self.state.ph_cache.get((link, is_probe))
            if cached and (now - cached[0] < 10) and cached[1] == bkey and os.path.exists(cached[2]):
                return cached[2]

        key = hashlib.md5(f"{link}|{is_probe}|{phase}|{bucket}".encode()).hexdigest()[:12]
        out = f"/tmp/ph_{key}.mp4"
        if os.path.exists(out):
            return out

        def esc(s):
            return s.replace("\\", "\\\\").replace(":", "\\:").replace("'", "")

        font = "/usr/share/fonts/ttf-dejavu/DejaVuSans-Bold.ttf"
        font_opt = f":fontfile={font}" if os.path.exists(font) else ""
        if pct is not None:
            pct = max(0, min(99, int(pct)))
            bar_w = max(8, int(920 * pct / 100))
            vf = (
                f"drawbox=x=180:y=400:w=920:h=26:color=0x2a2a3e@1:t=fill,"
                f"drawbox=x=180:y=400:w={bar_w}:h=26:color=0xe50914@1:t=fill,"
                f"drawtext=expansion=none{font_opt}:text='{esc(phase)} {pct}%':"
                f"fontcolor=white:fontsize=42:x=(w-text_w)/2:y=320"
            )
        else:
            vf = (
                f"drawtext=expansion=none{font_opt}:text='{esc(phase)}':"
                f"fontcolor=white:fontsize=44:x=(w-text_w)/2:y=(h-text_h)/2"
            )
        dur = "45" if is_probe else "60"
        fps = "1" if is_probe else "0.2"
        tmp = f"{out}.{os.getpid()}.{threading.get_ident()}.tmp.mp4"
        try:
            subprocess.run(
                [
                    "ffmpeg", "-y", "-v", "error",
                    "-f", "lavfi", "-i", f"color=c=0x101018:s=1280x720:r={fps}:d={dur}",
                    "-f", "lavfi", "-i", f"anullsrc=r=44100:cl=stereo:d={dur}",
                    "-vf", vf,
                    "-c:v", "libx264", "-preset", "ultrafast", "-tune", "stillimage", "-pix_fmt", "yuv420p",
                    "-c:a", "aac", "-b:a", "32k", "-shortest",
                    "-movflags", "+faststart", tmp,
                ],
                check=True,
                timeout=20,
            )
            os.replace(tmp, out)
            with self.state.lock:
                self.state.ph_cache[(link, is_probe)] = (now, bkey, out)
                if len(self.state.ph_cache) > 50:
                    for k in list(self.state.ph_cache)[:25]:
                        self.state.ph_cache.pop(k, None)
            return out
        except Exception as e:
            self.log(f"placeholder render error: {e}")
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except Exception:
                pass
            return None

    def resolve_next_episode_id(self, req_id):
        """Return 'tt...:S:E+1' (or 'tt...:S+1:1' at season boundary), or None."""
        parts = (req_id or "").split(":")
        if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
            return None
        base_id, s, e = parts[0], int(parts[1]), int(parts[2])
        m = self.meta.cinemeta_meta("series", base_id)
        tmdb_id = m.get("tmdb_id")
        if tmdb_id:
            eg_spec = self.meta.episode_group_spec(base_id, f"tmdb:{tmdb_id}")
            if eg_spec:
                eg_by_s = self.meta.tmdb_episode_group_seasons(eg_spec[0], eg_spec[1])
                s_eps = eg_by_s.get(s) or []
                if s_eps:
                    if e < len(s_eps):
                        return f"{base_id}:{s}:{e + 1}"
                    return f"{base_id}:{s + 1}:1" if eg_by_s.get(s + 1) else None
            eps = self.meta.tmdb_season_episodes(tmdb_id, s)
            if eps:
                series_ids = (req_id, base_id)
                ordered = sorted(
                    [x for x in eps if x.get("episode_number")],
                    key=lambda x: x["episode_number"],
                )
                k = precombined_season_cutoff(ordered)
                if k is not None:
                    total = k
                elif self.meta.should_merge_short_season(ordered, *series_ids):
                    groups = group_short_episodes(ordered)
                    total = len(groups) if 0 < len(groups) < len(ordered) else len(ordered)
                else:
                    split_vids = split_long_merged_episodes(ordered, s, base_id)
                    total = len(split_vids) if split_vids else len(ordered)
                if e < total:
                    return f"{base_id}:{s}:{e + 1}"
                if self.meta.tmdb_season_episodes(tmdb_id, s + 1):
                    return f"{base_id}:{s + 1}:1"
                return None
        if base_id.startswith("tt"):
            by_s = self.meta.cinemeta_season_videos(base_id)
            if s in by_s:
                if e < len(by_s[s]):
                    return f"{base_id}:{s}:{e + 1}"
                if (s + 1) in by_s:
                    return f"{base_id}:{s + 1}:1"
                return None
        return f"{base_id}:{s}:{e + 1}"

    @staticmethod
    def extract_bridge_link(stream):
        url = (stream or {}).get("url") or ""
        m = re.search(r"/r/([A-Za-z0-9_-]+)(?:[/?#]|$)", url)
        if not m:
            return None
        try:
            return b64d(m.group(1)).split("|", 1)[0]
        except Exception:
            return None

    def fetch_aiostreams_streams(self, media_type, req_id, *, base_url=None):
        base = base_url or self.settings.aiostreams_url
        if not base or not req_id:
            return None
        try:
            url = (
                f"{base}/stream/{media_type}/"
                f"{urllib.parse.quote(req_id)}.json"
            )
            data = json.loads(self.http_get(url, timeout=self.settings.aiostreams_timeout))
            return data.get("streams") or []
        except Exception as ex:
            self.log(f"AIOStreams lookup failed for {media_type}/{req_id}: {ex}")
            return None

    def fetch_ranked_next_streams(self, next_id):
        return self.fetch_aiostreams_streams("series", next_id)

    _SPANISH_RE = re.compile(
        r"(latino|espa[ñn]ol|castellano|spanish|\blat\b|\besp\b)", re.IGNORECASE
    )
    _SPANISH_FLAGS = ("🇲🇽", "🇪🇸", "🇦🇷", "🇨🇴")
    _LATINO_AUDIO_RE = re.compile(
        r"(latino|espa[ñn]ol\s+latino|\bdual\b|\blat\b|espa[ñn]ol|castellano)",
        re.IGNORECASE,
    )
    _SUB_ONLY_RE = re.compile(
        r"(japon[eé]s|japanese|\bsub\b|subtitulad|\bvose\b|sub\s*esp|ingl[eé]s|english)",
        re.IGNORECASE,
    )
    _GOLDEN_RES_RE = re.compile(
        r"\b(1080p|2160p|4k|uhd|fhd|full\s*hd)\b",
        re.IGNORECASE,
    )
    _DUAL_RE = re.compile(r"\b(dual|multi)\b", re.IGNORECASE)
    _EXPLICIT_SPANISH_FLAGS = ("🇲🇽", "🇪🇸", "🇦🇷", "🇨🇴", "🇻🇪")
    _EXPLICIT_SPANISH_AUDIO_RE = re.compile(
        r"(latino|espa[ñn]ol|castellano|\blat\b|\besp\b)", re.IGNORECASE
    )
    _PART_NUM_RE = re.compile(
        r"\b(?:parte?|pt\.?)\s*([0-9]{1,2}|i{1,3}|iv|v)\b", re.IGNORECASE
    )
    _ROMAN_PART = {"i": 1, "ii": 2, "iii": 3, "iv": 4, "v": 5}

    @staticmethod
    def _stream_text(st):
        st = st or {}
        hints = st.get("behaviorHints") or {}
        return " ".join(
            str(x)
            for x in (
                st.get("name") or "",
                st.get("title") or "",
                st.get("description") or "",
                hints.get("filename") or "",
            )
            if x
        )

    @staticmethod
    def _is_instant_stream(st):
        return "[TB+] ⚡" in ((st or {}).get("name") or "")

    @classmethod
    def _audio_lang_rank(cls, text):
        t = str(text or "")
        if cls._LATINO_AUDIO_RE.search(t) and not re.search(
            r"sub\s*espa[ñn]ol|espa[ñn]ol\s*sub", t, re.IGNORECASE
        ):
            return 0
        if cls._SUB_ONLY_RE.search(t):
            return 2
        return 1

    @classmethod
    def _stream_lang_rank(cls, st):
        return cls._audio_lang_rank(cls._stream_text(st))

    @classmethod
    def _is_spanish_stream(cls, st):
        text = cls._stream_text(st)
        return any(flag in text for flag in cls._SPANISH_FLAGS) or bool(
            cls._SPANISH_RE.search(text)
        )

    @classmethod
    def _extract_part_numbers(cls, text):
        nums = set()
        for m in cls._PART_NUM_RE.finditer(str(text or "")):
            tok = m.group(1).lower()
            if tok.isdigit():
                nums.add(int(tok))
            elif tok in cls._ROMAN_PART:
                nums.add(cls._ROMAN_PART[tok])
        return nums

    @classmethod
    def _part_number_mismatch(cls, titles, st):
        expected = set()
        for t in titles or ():
            expected.update(cls._extract_part_numbers(t))
        if not expected:
            return False
        actual = cls._extract_part_numbers(cls._stream_text(st))
        if not actual:
            return False
        return not (expected & actual)

    @classmethod
    def _is_golden_stream(cls, st, require_dual=False):
        if cls._stream_lang_rank(st) >= 2:
            return False
        text = cls._stream_text(st)
        has_spanish_flag = any(f in text for f in cls._EXPLICIT_SPANISH_FLAGS)
        has_spanish_word = bool(cls._EXPLICIT_SPANISH_AUDIO_RE.search(text))
        is_sub_spanish = bool(
            re.search(r"sub\s*espa[ñn]ol|espa[ñn]ol\s*sub", text, re.IGNORECASE)
        )
        if not (has_spanish_flag or (has_spanish_word and not is_sub_spanish)):
            return False
        if not cls._GOLDEN_RES_RE.search(text):
            return False
        if require_dual and not cls._DUAL_RE.search(text):
            return False
        if cls.extract_bridge_link(st) is not None and not cls._is_instant_stream(st):
            return False
        return True

    def _is_golden_url_valid(self, url, timeout=3):
        if not url or not str(url).startswith("http"):
            return False

        class _NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None

        opener = urllib.request.build_opener(_NoRedirect)
        headers = {"User-Agent": self.settings.ua}
        for method, extra_headers in (("HEAD", {}), ("GET", {"Range": "bytes=0-0"})):
            req = urllib.request.Request(
                url, method=method, headers={**headers, **extra_headers}
            )
            try:
                with opener.open(req, timeout=timeout) as resp:
                    code = getattr(resp, "status", None)
                    if code is None:
                        code = resp.getcode()
                    return 200 <= code < 400
            except urllib.error.HTTPError as e:
                if 300 <= e.code < 400:
                    return True
                if method == "HEAD" and e.code == 405:
                    continue
                return False
            except Exception:
                return False
        return False

    def _save_golden_if_eligible(self, key, result):
        if not result:
            return
        top = result[0]
        if not self._is_golden_stream(
            top, require_dual=self.settings.golden_require_dual
        ):
            return
        with self.state.lock:
            self.state.golden_cache[key] = {"ts": time.time(), "stream": top}
            if len(self.state.golden_cache) > 2000:
                oldest = sorted(
                    self.state.golden_cache.items(),
                    key=lambda kv: (kv[1] or {}).get("ts", 0),
                )
                for old_k, _ in oldest[: len(self.state.golden_cache) - 2000]:
                    del self.state.golden_cache[old_k]
            self.state.save_golden_cache()

    def resolve_fallback(self, failed_link, ep_ctx, req_id, max_mirrors=2):
        """Try instant webdl-bridge mirrors, then Perfil 1 torrents, then hoster downloads."""
        if not req_id:
            return None, None
        parts = req_id.split(":")
        is_series = (
            (parts[0] == "tmdb" and len(parts) >= 4)
            or (parts[0] != "tmdb" and len(parts) >= 3)
        )
        media_type = "series" if is_series else "movie"
        gkey = f"{media_type}:{req_id}"
        with self.state.lock:
            if gkey in self.state.golden_cache:
                del self.state.golden_cache[gkey]
                self.state.save_golden_cache()

        try:
            streams = self.streams_for(media_type, req_id, allow_fallback=False)
        except Exception as ex:
            self.log(f"fallback streams_for failed for {req_id}: {ex}")
            streams = []

        instant_cands = []
        download_cands = []
        sub_cands = []
        for st in streams:
            cand = self.extract_bridge_link(st)
            if not cand or cand == failed_link or self.is_failed(cand):
                continue
            lrank = self._stream_lang_rank(st)
            if lrank >= 2:
                sub_cands.append(cand)
            elif self._is_instant_stream(st):
                instant_cands.append(cand)
            else:
                download_cands.append(cand)

        def _try_cands(cands, label):
            tried = 0
            for cand in cands:
                tried += 1
                self.log(f"fallback {label}[{tried}] for {req_id}: {cand[:80]}")
                kind, target = self.resolve_async(cand, ep_ctx) or (None, None)
                if kind in ("redirect", "file"):
                    return kind, target
                if isinstance(target, str) and target.startswith("downloading:"):
                    return kind, target
                if tried >= max_mirrors:
                    break
            return None, None

        kind, target = _try_cands(instant_cands, "instant")
        if kind is not None or target is not None:
            return kind, target

        fallback_base = self.settings.aiostreams_fallback_url or self.settings.aiostreams_url
        aio_streams = (
            self.fetch_aiostreams_streams(media_type, req_id, base_url=fallback_base) or []
        )
        titles = []
        if self.meta is not None:
            try:
                ext_id = ":".join(parts[:2]) if parts[0] == "tmdb" and len(parts) >= 2 else parts[0]
                m = self.meta.cinemeta_meta(media_type, ext_id) or {}
                t_name = m.get("name") or m.get("title") or ""
                t_orig = m.get("original_name") or ""
                titles = [t_orig, t_name] if (t_orig and t_orig != t_name) else ([t_name] if t_name else [])
            except Exception:
                titles = []
        spanish_aio = []
        other_aio = []
        for st in aio_streams:
            if self.extract_bridge_link(st) is not None:
                continue
            if self._part_number_mismatch(titles, st):
                continue
            url = (st or {}).get("url") or ""
            if not url.startswith("http"):
                continue
            if self._is_spanish_stream(st):
                spanish_aio.append(url)
            else:
                other_aio.append(url)

        if spanish_aio:
            url = spanish_aio[0]
            self.log(f"fallback aiostreams spanish non-bridge for {req_id}: {url[:80]}")
            return "redirect", url

        kind, target = _try_cands(download_cands, "download")
        if kind is not None or target is not None:
            return kind, target

        kind, target = _try_cands(sub_cands, "sub")
        if kind is not None or target is not None:
            return kind, target

        if other_aio:
            url = other_aio[0]
            self.log(f"fallback aiostreams other non-bridge for {req_id}: {url[:80]}")
            return "redirect", url

        return None, None

    def _warm_candidates(self, next_id, streams, max_attempts=3):
        cands = []
        sub_cands = []
        seen = set()
        for st in streams or ():
            link = self.extract_bridge_link(st)
            if not link:
                continue
            if self.torbox.is_resolver(link):
                with self.state.lock:
                    gate_to = (self.state.links.get(link) or {}).get("gate_to")
                if gate_to:
                    link = gate_to
            if link in seen or self.is_failed(link):
                continue
            seen.add(link)
            entry = (st, link)
            if self._stream_lang_rank(st) >= 2:
                sub_cands.append(entry)
            else:
                cands.append(entry)

        attempts = 0
        for st, link in cands + sub_cands:
            if attempts >= max_attempts:
                break
            if self.direct.input_host(link) is not None:
                attempts += 1
                direct_url = self.direct.try_direct(link)
                if direct_url:
                    self.log(f"prefetch-next {next_id}: direct ready {link[:80]}")
                    return True
                h = host_of(link)
                if any(
                    h == u or h.endswith("." + u)
                    for u in self.settings.torbox_unsupported_hosts
                ):
                    self.mark_failed(link)
                    continue
            elif "[TB+] ⚡" in (st.get("name") or ""):
                self.log(f"prefetch-next {next_id}: already cached, skipping")
                return True
            else:
                attempts += 1
            try:
                self.log(f"prefetch-next {next_id}: warming {link[:80]}")
                kind, _ = self.do_resolve(link, next_id)
                self.log(f"prefetch-next {next_id}: ready ({kind})")
                return True
            except Exception as ex:
                self.log(f"prefetch-next {next_id}: cand failed {link[:80]}: {ex}")
        return False

    def prefetch_next_episode(self, req_id):
        if not self.settings.prefetch_next or not req_id or req_id.count(":") != 2:
            return
        next_id = self.resolve_next_episode_id(req_id)
        if not next_id:
            return
        now = time.time()
        with self.state.lock:
            if req_id in self.state.active_req_ids:
                return
            last = self.state.prefetched_next.get(next_id, 0)
            if now - last < 300:
                return
            self.state.prefetched_next[next_id] = now
            if len(self.state.prefetched_next) > 200:
                cutoff = now - 300
                for k in [k for k, t in self.state.prefetched_next.items() if t < cutoff]:
                    self.state.prefetched_next.pop(k, None)

        def _warm():
            try:
                ranked = self.fetch_ranked_next_streams(next_id)
                if ranked:
                    if (
                        self.extract_bridge_link(ranked[0]) is None
                        and self._is_spanish_stream(ranked[0])
                    ):
                        self.log(
                            f"prefetch-next {next_id}: stream[0] is spanish external addon, skipping"
                        )
                        return
                    if self._warm_candidates(next_id, ranked):
                        return

                streams = self.streams_for("series", next_id, allow_fallback=False)
                self._warm_candidates(next_id, streams)
            except Exception as ex:
                self.log(f"prefetch-next {next_id} failed: {ex}")

        self.state.prefetch_pool.submit(_warm)

    def dest_entry(self, it):
        """Return (real_link, entry) for the torznab item, following gate_to."""
        with self.state.lock:
            e = self.state.links.get(it["link"]) or {}
            real = (
                (e.get("gate_to") or it["link"])
                if self.torbox.is_resolver(it["link"])
                else it["link"]
            )
            if real != it["link"]:
                e = self.state.links.get(real) or e
            return real, dict(e)

    def item_ready_state(self, it):
        """Return (tier, is_cached) for sorting and badge display.
        tier 0: ready now (extracted on disk or live direct video on TorBox)
        tier 1: TorBox webdl exists (archive ready/downloading)
        tier 2: untouched (or direct hoster)
        tier 3: permanently failed
        """
        real, e = self.dest_entry(it)
        if self.is_failed(it.get("link", "")) or self.is_failed(real):
            return (3, False)
        wid = e.get("web_id")
        if wid and (e.get("files") or e.get("file")):
            out_dir = self.torbox.extract_dir(wid)
            if any(
                os.path.exists(os.path.join(out_dir, f))
                for f in (e.get("files") or [e.get("file")])
            ):
                return (0, True)
            with self.state.lock:
                ent = self.state.links.get(real) or self.state.links.get(it["link"])
                if ent:
                    ent.pop("file", None)
                    ent.pop("files", None)
                    self.state.save_links()
        if wid:
            out_dir = self.torbox.extract_dir(wid)
            disk_files = self.torbox.list_extracted_videos(out_dir)
            if disk_files:
                with self.state.lock:
                    target = (
                        real
                        if real in self.state.links
                        else (it["link"] if it["link"] in self.state.links else real)
                    )
                    base_ent = dict(self.state.links.get(target) or e)
                    base_ent["web_id"] = wid
                    base_ent["files"] = disk_files
                    self.state.links[target] = base_ent
                    self.state.save_links()
                return (0, True)
            try:
                tb = self.torbox.torbox_mylist(wid)
                if tb and self.torbox.webdl_ready(tb):
                    v, _ = self.torbox.classify_files(tb)
                    if v:
                        return (0, True)
                    return (1, False)
                if tb:
                    return (1, False)
            except Exception:
                return (1, False)
        if self.direct.input_host(real) is not None:
            return (2, True)
        return (2, False)

    def streams_for(self, media_type, req_id, *, allow_fallback=True):
        golden_key = f"{media_type}:{req_id}"
        if allow_fallback and self.settings.golden_cache_ttl > 0:
            with self.state.lock:
                gentry = self.state.golden_cache.get(golden_key)
            if isinstance(gentry, dict) and gentry.get("stream"):
                gstream = gentry["stream"]
                gts = gentry.get("ts", 0)
                blink = self.extract_bridge_link(gstream)
                invalid_reason = None
                if time.time() - gts >= self.settings.golden_cache_ttl:
                    invalid_reason = "expired"
                elif not self._is_golden_stream(
                    gstream, require_dual=self.settings.golden_require_dual
                ):
                    invalid_reason = "criteria"
                elif blink is not None and self.is_failed(blink):
                    invalid_reason = "failed"
                elif blink is None and not self._is_golden_url_valid(
                    gstream.get("url") or ""
                ):
                    invalid_reason = "dead url"
                if invalid_reason is None:
                    self.log(f"golden cache hit for {golden_key}")
                    return [gstream]
                self.log(
                    f"golden cache invalidated ({invalid_reason}) for {golden_key}"
                )
                with self.state.lock:
                    if golden_key in self.state.golden_cache:
                        del self.state.golden_cache[golden_key]
                        self.state.save_golden_cache()

        with self.state.lock:
            cached = self.state.stream_cache.get((media_type, req_id))
            if cached and (time.time() - cached[0] < self.settings.stream_ttl):
                items, season_pairing = cached[1], cached[2]
                cached_hit = True
            else:
                cached_hit = False

        if not cached_hit:
            parts = req_id.split(":")
            ext_id = ":".join(parts[:2]) if parts[0] == "tmdb" and len(parts) >= 2 else parts[0]
            season = int(parts[1]) if parts[0] != "tmdb" and len(parts) >= 2 and parts[1].isdigit() else None
            episode = int(parts[2]) if parts[0] != "tmdb" and len(parts) >= 3 and parts[2].isdigit() else None
            if parts[0] == "tmdb":
                season = int(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else None
                episode = int(parts[3]) if len(parts) >= 4 and parts[3].isdigit() else None
            meta = self.meta.cinemeta_meta(media_type, ext_id)
            title = meta.get("name") or meta.get("title") or ""
            orig = meta.get("original_name") or ""
            year = str(meta.get("year") or meta.get("releaseInfo") or "")[:4]
            self.log(f"stream req {req_id} -> {title!r} {year} S{season}E{episode}")
            if not title:
                return []

            titles = [orig, title] if (orig and orig != title) else [title]
            t_mode = "tvsearch" if media_type == "series" else "search"
            season_pairing = None
            if media_type == "series" and meta.get("tmdb_id") and season is not None:
                tmdb_eps = self.meta.tmdb_season_episodes(meta["tmdb_id"], season)
                if tmdb_eps:
                    season_pairing = self.meta.build_paired_episode_map(
                        tmdb_eps, (req_id, ext_id, meta.get("imdb_id"))
                    )
                    if season_pairing[0]:
                        self.log(
                            f"paired-episode map S{season}: "
                            f"{season_pairing[2]} raw -> {season_pairing[1]} paired"
                        )

            active_indexers = [
                ix for ix in self.settings.indexers if not self.torznab.indexer_in_cooldown(ix)
            ]
            skipped = [ix for ix in self.settings.indexers if ix not in active_indexers]
            if skipped:
                self.log(f"skipping indexers in cooldown: {skipped}")

            caps_futs = {
                ix: self.state.pool.submit(self.torznab.indexer_caps, ix)
                for ix in active_indexers
            }
            caps_by_ix = {}
            for ix, f in caps_futs.items():
                try:
                    caps_by_ix[ix] = f.result(timeout=4)
                except Exception:
                    caps_by_ix[ix] = {"tv_available": True, "supports_ep": True}

            futs = []
            errors = []
            net_events = {"ok": set(), "fail": set()}
            for ix in active_indexers:
                caps = caps_by_ix.get(ix, {"tv_available": True, "supports_ep": True})
                if media_type == "series" and not caps.get("tv_available", True):
                    continue
                if media_type == "series" and not caps.get("supports_ep", True):
                    futs.append(
                        (
                            ix,
                            self.state.pool.submit(
                                self.torznab.search_pack_indexer,
                                ix,
                                titles,
                                media_type,
                                year,
                                errors,
                                net_events,
                            ),
                        )
                    )
                    continue
                if media_type == "movie" and not caps.get("supports_ep", True):
                    futs.append(
                        (
                            ix,
                            self.state.pool.submit(
                                self.torznab.search_pack_indexer,
                                ix,
                                titles,
                                media_type,
                                year,
                                errors,
                                net_events,
                            ),
                        )
                    )
                    continue
                for t in query_titles(titles):
                    params = {"t": t_mode, "q": t, "limit": 500}
                    ck = (ix, media_type, t.lower(), None, None)
                    if media_type == "series" and season is not None:
                        params["season"] = str(season)
                        if episode is not None:
                            params["ep"] = str(episode)
                        ck = (ix, media_type, t.lower(), season, episode)
                    futs.append(
                        (
                            ix,
                            self.state.pool.submit(
                                self.torznab.torznab_items, ix, params, errors, ck, net_events
                            ),
                        )
                    )

            found = []
            _, pending = concurrent.futures.wait(
                [f for _, f in futs], timeout=self.settings.torznab_timeout + 1
            )
            for ix, f in futs:
                if f in pending:
                    errors.append(ix)
                    with self.state.lock:
                        net_events["fail"].add(ix)
                    continue
                try:
                    found.extend(f.result())
                except Exception:
                    errors.append(ix)
                    with self.state.lock:
                        net_events["fail"].add(ix)

            for ix in net_events["ok"]:
                self.torznab.record_indexer_ok(ix)
            for ix in net_events["fail"] - net_events["ok"]:
                self.torznab.record_indexer_fail(ix)

            seen, dedup = set(), []
            for it in found:
                if it["link"] not in seen:
                    seen.add(it["link"])
                    dedup.append(it)
            matched = [
                it
                for it in dedup
                if item_matches_request(
                    it,
                    media_type,
                    titles,
                    year,
                    self.settings.playable,
                    self.settings.archive,
                    season=season,
                )
            ]
            if len(matched) < len(dedup):
                self.log(f"filtered {len(dedup) - len(matched)} mismatched items for {title!r}")
            found = matched
            if media_type == "series":
                found = filter_series_items(
                    found,
                    season,
                    episode,
                    season_pairing=season_pairing,
                    playable=self.settings.playable,
                    archive=self.settings.archive,
                )

            hoster_futs = {
                i: self.state.pool.submit(self.torbox.supported_host, it["link"])
                for i, it in enumerate(found)
            }
            items = []
            for i, it in enumerate(found):
                link = it["link"]
                if self.torbox.is_resolver(link):
                    items.append(it)
                    continue
                try:
                    ok = hoster_futs[i].result(timeout=5)
                except Exception:
                    ok = True
                if ok:
                    items.append(it)
            self.log(f"found {len(items)} hoster items for {title!r}")
            ttl_ts = (
                time.time() - self.settings.stream_ttl + min(self.settings.torznab_err_ttl, 60)
                if errors
                else time.time()
            )
            with self.state.lock:
                self.state.stream_cache[(media_type, req_id)] = (ttl_ts, items, season_pairing)
                if len(self.state.stream_cache) > 200:
                    self.state.stream_cache.clear()
        else:
            parts = req_id.split(":")
            season = int(parts[1]) if parts[0] != "tmdb" and len(parts) >= 2 and parts[1].isdigit() else None
            episode = int(parts[2]) if parts[0] != "tmdb" and len(parts) >= 3 and parts[2].isdigit() else None
            if parts[0] == "tmdb":
                season = int(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else None
                episode = int(parts[3]) if len(parts) >= 4 and parts[3].isdigit() else None
            ext_id = ":".join(parts[:2]) if parts[0] == "tmdb" and len(parts) >= 2 else parts[0]
            meta = self.meta.cinemeta_meta(media_type, ext_id)
            title = meta.get("name") or meta.get("title") or ""
            orig = meta.get("original_name") or ""
            year = str(meta.get("year") or meta.get("releaseInfo") or "")[:4]
            titles = [orig, title] if (orig and orig != title) else [title]

        if self.settings.prefetch and items:
            picked = []
            seen_ix = set()
            for it in items:
                ix = it.get("indexer", "")
                if ix in seen_ix:
                    continue
                tier, _ = self.item_ready_state(it)
                if tier in (0, 3):
                    continue
                seen_ix.add(ix)
                picked.append(it["link"])
                if len(picked) >= 2:
                    break
            if picked:
                self.prefetch(picked)

        ranked = []
        for it in items:
            tier, is_cached = self.item_ready_state(it)
            real_link, _ = self.dest_entry(it)
            is_direct = self.direct.input_host(real_link) is not None
            lang_rank = self._audio_lang_rank(it.get("title") or "")
            ranked.append((tier, lang_rank, is_direct, is_cached, it))
        ranked.sort(
            key=lambda r: (
                r[0] == 3,
                r[1],
                r[0],
                not r[2],
                not r[4].get("_season_matched", False),
            )
        )

        if season is not None and episode is not None:
            if season_pairing and season_pairing[0]:
                paired_ep = season_pairing[0].get(episode, episode)
                ep_ctx = f"{req_id}~{paired_ep}/{season_pairing[1]}/{season_pairing[2]}"
            else:
                ep_ctx = req_id
        else:
            ep_ctx = ""
        streams = []
        for tier, _, _, is_cached, it in ranked:
            real_link, _ = self.dest_entry(it)
            is_direct = self.direct.input_host(real_link) is not None
            token = b64e(f"{it['link']}|{ep_ctx}|{req_id}")
            size = fmt_size(it.get("size", 0))
            if tier == 0:
                badge = "[TB+] ⚡"
            elif tier == 3:
                badge = "[TB] ⚠"
            elif is_direct:
                badge = "[TB+] ⚡"
            elif tier == 1:
                badge = "[TB] ⏳"
            else:
                badge = "[TB] ⏳"
            host = host_of(real_link)
            meta_line = f"{'▶ ' if is_direct else ''}{host}" + (f" • {size}" if size else "") + " • 👤 1"
            streams.append(
                {
                    "name": f"{badge}\nWebDL\n{it['indexer']}",
                    "title": f"{clean_stream_title(it['title'])}\n{meta_line}",
                    "url": f"{self.settings.public_base}/r/{token}",
                    "behaviorHints": {
                        "notWebReady": True,
                        "bingeGroup": f"webdl-{it['indexer']}",
                        "filename": direct_filename(
                            build_stream_filename(it, media_type, titles, year), is_direct
                        ),
                        "cached": is_cached,
                    },
                }
            )
        if (
            allow_fallback
            and self.settings.aiostreams_fallback_url
            and not any(
                self._is_instant_stream(st) and self._stream_lang_rank(st) < 2
                for st in streams
            )
        ):
            fb = (
                self.fetch_aiostreams_streams(
                    media_type, req_id, base_url=self.settings.aiostreams_fallback_url
                )
                or []
            )
            fb = [
                st
                for st in fb
                if self.extract_bridge_link(st) is None
                and not self._part_number_mismatch(titles, st)
            ]
            if fb and (not streams or any(self._is_spanish_stream(st) for st in fb)):
                self.log(
                    f"streams_for torrent-first fallback for {media_type}/{req_id}: {len(fb)} stream(s)"
                )
                if self.settings.golden_cache_ttl > 0:
                    self._save_golden_if_eligible(golden_key, fb)
                return fb
        if allow_fallback and self.settings.golden_cache_ttl > 0:
            self._save_golden_if_eligible(golden_key, streams)
        return streams

    @staticmethod
    def parse_ep_ctx(ctx):
        """Parse 'S:E' or 'S:E~paired_ep/paired_total/raw_total' -> (season, ep, paired_info)."""
        if not ctx:
            return None, None, None
        m = re.search(r"(?:^|:)(\d+):(\d+)(?:~(\d+)/(\d+)/(\d+))?$", ctx)
        if not m:
            return None, None, None
        ss, ee = int(m.group(1)), int(m.group(2))
        paired_info = (
            (int(m.group(3)), int(m.group(4)), int(m.group(5)))
            if m.group(3)
            else None
        )
        return ss, ee, paired_info

    def reconcile_ep_ctx(self, ctx, req_id):
        """Re-compute episode pairing for stale cached /r/ URLs."""
        ss, ee, _ = self.parse_ep_ctx(ctx)
        if ss is None or ee is None or not req_id:
            return ctx
        parts = req_id.split(":")
        ext_id = ":".join(parts[:2]) if parts[0] == "tmdb" and len(parts) >= 2 else parts[0]
        meta = self.meta.cinemeta_meta("series", ext_id)
        tmdb_id = meta.get("tmdb_id")
        if not tmdb_id:
            return ctx
        eps = self.meta.tmdb_season_episodes(tmdb_id, ss)
        if not eps:
            return ctx
        ep_map, paired_total, raw_total = self.meta.build_paired_episode_map(
            eps, (req_id, ext_id, meta.get("imdb_id"))
        )
        if ep_map and paired_total < raw_total and ee in ep_map:
            return f"{ss}:{ee}~{ep_map[ee]}/{paired_total}/{raw_total}"
        return f"{ss}:{ee}"

    def pick_episode(self, files, ctx):
        """Choose the extracted file matching ctx (season packs hold all eps)."""
        ss, ee, _ = self.parse_ep_ctx(ctx)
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

    def do_resolve(self, link, ep_ctx=None):
        orig_link = link
        self.set_progress(orig_link, "Preparando tu video...")
        with self.state.lock:
            entry = self.state.links.get(link) or {}
        if self.torbox.is_resolver(link):
            if entry.get("gate_to"):
                link = entry["gate_to"]
            else:
                real = self.torbox.resolve_gate(link)
                with self.state.lock:
                    self.state.links[link] = {"gate_to": real, "gate_from": link}
                    self.state.save_links()
                link = real
            with self.state.lock:
                entry = self.state.links.get(link) or {}

        direct_url = self.direct.try_direct(link)
        if direct_url:
            with self.state.lock:
                self.state.failed.pop(orig_link, None)
                self.state.failed.pop(link, None)
            remux = self.remux_hls_to_mp4(link, direct_url)
            if remux:
                return "file", remux
            return "redirect", direct_url

        web_id = entry.get("web_id")
        files = entry.get("files") or ([entry["file"]] if entry.get("file") else [])
        if web_id and not files:
            disk_files = self.torbox.list_extracted_videos(self.torbox.extract_dir(web_id))
            if disk_files:
                files = disk_files
                with self.state.lock:
                    self.state.links[link] = dict(entry, files=files)
                    self.state.save_links()
        if web_id and files:
            return self.pick_extracted(web_id, files, ep_ctx)

        h = host_of(link)
        unsupported = getattr(self.settings, "torbox_unsupported_hosts", set()) or set()
        if any(h == u or h.endswith("." + u) for u in unsupported):
            raise RuntimeError(f"UNSUPPORTED_SITE: {h} not supported by TorBox")

        item, web_id = self.torbox.ensure_webdl(
            link, progress_cb=lambda ph, pc: self.set_progress(orig_link, ph, pc)
        )
        deadline = time.time() + self.settings.bg_resolve_timeout
        stall_timeout = getattr(self.settings, "webdl_stall_timeout", 180)
        stall_since = time.time()
        while time.time() < deadline:
            if not item:
                item = self.torbox.torbox_mylist(web_id)
            if item and self.torbox.webdl_ready(item):
                video, archive = self.torbox.classify_files(item)
                if video:
                    url = self.torbox.requestdl_url(web_id, file_id=video["id"])
                    with self.state.lock:
                        self.state.failed.pop(orig_link, None)
                        self.state.failed.pop(link, None)
                    return "redirect", url
                if archive:
                    with self.state.lock:
                        lk = self.state.extract_locks.setdefault(web_id, threading.Lock())
                    with lk:
                        videos = self.torbox.download_and_extract(
                            web_id,
                            archive["id"],
                            file_name=archive.get("short_name") or archive.get("name"),
                            expected_size=archive.get("size") or 0,
                            progress_cb=lambda ph, pc: self.set_progress(orig_link, ph, pc),
                        )
                    if not videos:
                        raise RuntimeError(f"no playable video inside archive web_id={web_id}")
                    with self.state.lock:
                        self.state.links[link] = {"web_id": web_id, "files": videos}
                        self.state.save_links()
                        self.state.failed.pop(orig_link, None)
                        self.state.failed.pop(link, None)
                    return "files", (web_id, videos)
            if item:
                st = str(item.get("download_state") or item.get("status") or "").lower()
                if any(w in st for w in ("error", "fail", "dead", "expired")):
                    raise RuntimeError(f"webdl {web_id} state={st}")
                pct_val = None
                try:
                    p = item.get("progress")
                    if p is not None:
                        p = float(p)
                        pct_val = int(p * 100) if p <= 1.0 else int(p)
                except Exception:
                    pass
                self.set_progress(orig_link, "Descargando...", pct_val)
            sz = fmt_size(item.get("size") or 0) if item else ""
            if item and not self.torbox.webdl_ready(item):
                try:
                    prog = float(item.get("progress") or 0)
                except Exception:
                    prog = 0.0
                try:
                    spd = float(item.get("download_speed") or 0)
                except Exception:
                    spd = 0.0
                if prog > 0 or spd > 0:
                    stall_since = None
                else:
                    if stall_since is None:
                        stall_since = time.time()
                    elapsed = time.time() - stall_since
                    if stall_timeout > 0 and elapsed >= stall_timeout:
                        self.log(
                            f"webdl {web_id} stalled at 0% for {int(elapsed)}s, aborting"
                        )
                        if hasattr(self.torbox, "delete_webdl"):
                            self.torbox.delete_webdl(web_id)
                        raise TimeoutError(
                            f"webdl {web_id} stalled at 0% after {int(elapsed)}s"
                        )
                self.log(
                    f"waiting web_id={web_id} state={item.get('download_state') or item.get('status')} "
                    f"progress={item.get('progress')} size={sz}"
                )
            time.sleep(3)
            item = None
        raise TimeoutError(f"webdl {web_id} timed out after {self.settings.bg_resolve_timeout}s")

    def pick_extracted(self, web_id, videos, ctx):
        ss, ee, paired_info = self.parse_ep_ctx(ctx)
        target_ctx = ctx
        if paired_info and ss is not None and ee is not None:
            paired_ep, paired_total, raw_total = paired_info
            max_ep = 0
            for v in videos:
                _, rng_v = extract_season_ep({"title": os.path.basename(v)})
                if rng_v:
                    max_ep = max(max_ep, rng_v[1])
            if 0 < max_ep <= paired_total + 1 and max_ep < raw_total * 0.75:
                target_ctx = re.sub(r":\d+:\d+(?:~.*)?$", f":{ss}:{paired_ep}", ctx)

        picked = self.pick_episode(videos, target_ctx)
        if not picked:
            if len(videos) > 1 and re.search(r"(?:^|:)\d+:\d+", ctx or ""):
                return None, "episode-not-in-pack"
            picked = max(
                videos,
                key=lambda v: os.path.getsize(os.path.join(self.torbox.extract_dir(web_id), v)),
            )
        p = os.path.join(self.torbox.extract_dir(web_id), picked)
        return "file", (web_id, picked, p, os.path.getsize(p))

    def start_resolve(self, link, ep_ctx=None):
        """Background worker for link resolution."""
        with self.state.lock:
            ev = self.state.jobs.get(link)
            if ev is not None:
                return ev
            ev = threading.Event()
            ev.result = None
            ev.error = None
            self.state.jobs[link] = ev

        def run():
            try:
                res = self.do_resolve(link, ep_ctx)
                ev.result = res
                if res and res[0] is None and self.is_permanent_resolve_error(res[1]):
                    self.mark_failed(link)
            except Exception as e:
                self.log(f"resolve error {link[:80]}: {e}")
                ev.error = str(e)
                if self.is_permanent_resolve_error(str(e)):
                    self.mark_failed(link)
            finally:
                ev.set()
                with self.state.lock:
                    self.state.jobs.pop(link, None)
                    self.state.progress.pop(link, None)

        self.state.bg_pool.submit(run)
        return ev

    def _cleanup_hls_cache(self, hls_dir):
        if not hls_dir or not os.path.isdir(hls_dir):
            return
        cutoff = time.time() - getattr(self.settings, "extract_ttl", 30 * 86400)
        try:
            for name in os.listdir(hls_dir):
                if not (name.endswith(".mp4") or name.endswith(".part")):
                    continue
                path = os.path.join(hls_dir, name)
                try:
                    if os.path.getmtime(path) < cutoff:
                        os.unlink(path)
                except OSError:
                    pass
        except OSError:
            pass

    def remux_hls_to_mp4(self, link, hls_url):
        if not getattr(self.settings, "hls_remux_enabled", True):
            return None
        scratch_dir = getattr(self.settings, "scratch_dir", "") or ""
        if not scratch_dir:
            return None
        if not urllib.parse.urlparse(hls_url).path.lower().endswith(".m3u8"):
            return None
        cache_key = hashlib.sha256(link.encode()).hexdigest()[:16]
        hls_dir = os.path.join(scratch_dir, "hls")
        fn = f"{cache_key}.mp4"
        fpath = os.path.join(hls_dir, fn)
        part = fpath + ".part"
        try:
            os.makedirs(hls_dir, exist_ok=True)
        except OSError as ex:
            self.log(f"hls remux mkdir failed: {ex}")
            return None
        self._cleanup_hls_cache(hls_dir)
        if os.path.isfile(fpath) and os.path.getsize(fpath) > 0:
            return cache_key, fn, fpath, os.path.getsize(fpath)
        timeout = getattr(self.settings, "hls_remux_timeout", 180)
        cmd = [
            "ffmpeg",
            "-y",
            "-nostdin",
            "-loglevel",
            "error",
            "-i",
            hls_url,
            "-map",
            "0:v:0",
            "-map",
            "0:a",
            "-c",
            "copy",
            "-bsf:a",
            "aac_adtstoasc",
            "-movflags",
            "+faststart",
            "-f",
            "mp4",
            part,
        ]
        try:
            res = subprocess.run(cmd, timeout=timeout, check=False)
            if res.returncode == 0 and os.path.isfile(part) and os.path.getsize(part) > 0:
                os.replace(part, fpath)
                return cache_key, fn, fpath, os.path.getsize(fpath)
            self.log(f"hls remux failed rc={res.returncode} for {link[:80]}")
        except Exception as ex:
            self.log(f"hls remux error for {link[:80]}: {ex}")
        try:
            if os.path.isfile(part):
                os.unlink(part)
        except OSError:
            pass
        return None

    def resolve_async(self, link, ep_ctx=None):
        """Wait up to RESOLVE_FAILFAST seconds; if still running, return ('downloading', msg)."""
        with self.state.lock:
            entry = self.state.links.get(link) or {}
            if self.torbox.is_resolver(link) and entry.get("gate_to"):
                entry = self.state.links.get(entry["gate_to"]) or entry
        real_check = entry.get("gate_to") or link
        if self.direct.input_host(real_check) is None:
            wid = entry.get("web_id")
            files = entry.get("files") or ([entry["file"]] if entry.get("file") else [])
            if wid and files:
                p = os.path.join(self.torbox.extract_dir(wid), files[0])
                if os.path.exists(p):
                    return self.pick_extracted(wid, files, ep_ctx)

        ev = self.start_resolve(link, ep_ctx)
        if not ev.wait(self.settings.resolve_failfast):
            return None, "downloading:Preparando tu video..."
        res = ev.result or (None, ev.error or "timeout")
        if res[0] == "files":
            web_id, videos = res[1]
            return self.pick_extracted(web_id, videos, ep_ctx)
        return res

    def jellyfin_playback_watcher(self):
        """Poll Jellyfin /Sessions every JELLYFIN_POLL_INTERVAL seconds to prefetch E+1."""
        while True:
            time.sleep(self.settings.jellyfin_poll_interval)
            try:
                sessions = json.loads(
                    self.http_get(
                        f"{self.settings.jellyfin_url}/Sessions",
                        timeout=5,
                        headers={"X-Emby-Token": self.settings.jellyfin_api_key},
                    )
                )
                for s in sessions or []:
                    ps = s.get("PlayState") or {}
                    item = s.get("NowPlayingItem") or {}
                    if not item or ps.get("IsPaused"):
                        continue
                    if (ps.get("PositionTicks") or 0) < 10 * 10_000_000:
                        continue
                    prov = item.get("ProviderIds") or {}
                    imdb = prov.get("Imdb") or prov.get("imdb")
                    if not imdb or not imdb.startswith("tt"):
                        continue
                    sn = item.get("ParentIndexNumber")
                    en = item.get("IndexNumber")
                    if isinstance(sn, int) and isinstance(en, int):
                        self.prefetch_next_episode(f"{imdb}:{sn}:{en}")
            except Exception:
                pass


def resolve_target_episode_from_names(names, season, episode, pairing=None, playable=(), archive=()):
    """Resolve target episode number from a list of filenames + optional paired-episode info."""
    if season is None or episode is None:
        return episode
    if pairing:
        paired_total, raw_total = pairing
        parsed = [extract_season_ep(fn, playable, archive) for fn in names]
        cur_max = max((rng[1] for s, rng in parsed if (s is None or s == season) and rng), default=0)
        if 0 < cur_max <= paired_total + 1 and cur_max < raw_total * 0.75:
            return min(paired_total, max(1, (episode + 1) // 2))
    return episode
