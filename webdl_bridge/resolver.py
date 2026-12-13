"""Stream orchestration: streams_for, do_resolve, resolve_async, placeholders, and prefetch."""

import concurrent.futures
import hashlib
import json
import os
import re
import subprocess
import threading
import time
import urllib.parse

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

    @staticmethod
    def is_permanent_resolve_error(msg):
        m = (msg or "").lower()
        return (
            "extraction failed" in m
            or "gate page format not recognized" in m
            or ("http 4" in m and "429" not in m)
        )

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
        with self.state.lock:
            self.state.failed[link] = time.time()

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
        dur = "45" if is_probe else "600"
        fps = "1" if is_probe else "0.2"
        tmp = f"{out}.{os.getpid()}.tmp.mp4"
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
                timeout=10,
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

    def fetch_ranked_next_streams(self, next_id):
        if not self.settings.aiostreams_url:
            return None
        try:
            url = f"{self.settings.aiostreams_url}/stream/series/{urllib.parse.quote(next_id)}.json"
            data = json.loads(self.http_get(url, timeout=15))
            return data.get("streams") or []
        except Exception as ex:
            self.log(f"prefetch-next AIOStreams lookup failed for {next_id}: {ex}")
            return None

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
                if ranked is not None:
                    for idx, st in enumerate(ranked):
                        link = self.extract_bridge_link(st)
                        if not link:
                            if idx == 0:
                                self.log(f"prefetch-next {next_id}: stream[0] is external addon, skipping")
                                return
                            continue
                        if self.torbox.is_resolver(link):
                            with self.state.lock:
                                gate_to = (self.state.links.get(link) or {}).get("gate_to")
                            if gate_to:
                                link = gate_to
                        if self.is_failed(link):
                            continue
                        if "[TB+] ⚡" in (st.get("name") or ""):
                            self.log(f"prefetch-next {next_id}: stream[{idx}] already cached, skipping")
                            return
                        self.log(f"prefetch-next {next_id}: warming stream[{idx}] {link[:80]}")
                        kind, _ = self.do_resolve(link, next_id)
                        self.log(f"prefetch-next {next_id}: ready ({kind})")
                        return
                    return

                streams = self.streams_for("series", next_id)
                for st in streams:
                    cand_link = self.extract_bridge_link(st)
                    if not cand_link:
                        continue
                    tier, _ = self.item_ready_state({"link": cand_link})
                    if tier == 3 or self.is_failed(cand_link):
                        continue
                    if tier == 0:
                        self.log(f"prefetch-next {next_id}: already ready (tier=0), skipping")
                        return
                    self.log(f"prefetch-next {next_id}: warming {cand_link[:80]}")
                    kind, _ = self.do_resolve(cand_link, next_id)
                    self.log(f"prefetch-next {next_id}: ready ({kind})")
                    return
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

    def streams_for(self, media_type, req_id):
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
                for t in titles:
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
                    it, media_type, titles, year, self.settings.playable, self.settings.archive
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
            ranked.append((tier, not it.get("_season_matched", False), is_cached, it))
        ranked.sort(key=lambda r: (r[0], r[1]))

        if season is not None and episode is not None:
            if season_pairing and season_pairing[0]:
                ep_ctx = f"{season}:{episode}~{season_pairing[1]}/{season_pairing[2]}"
            else:
                ep_ctx = f"{season}:{episode}"
        else:
            ep_ctx = ""
        streams = []
        for tier, _, is_cached, it in ranked:
            real_link, _ = self.dest_entry(it)
            is_direct = self.direct.input_host(real_link) is not None
            token = b64e(f"{it['link']}|{ep_ctx}|{req_id}")
            size = fmt_size(it.get("size", 0))
            if tier == 0:
                badge = "[TB+] ⚡"
            elif is_direct:
                badge = "[TB+] ⚡"
            elif tier == 1:
                badge = "[TB] ⏳"
            elif tier == 3:
                badge = "[TB] ⚠"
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
        return streams

    @staticmethod
    def parse_ep_ctx(ctx):
        if not ctx:
            return None, None, None
        m = re.match(r"^(\d+):(\d+)(?:~(\d+)/(\d+))?$", ctx)
        if not m:
            return None, None, None
        s, e = int(m.group(1)), int(m.group(2))
        if m.group(3) and m.group(4):
            return s, (int(m.group(3)), int(m.group(4))), e
        return s, None, e

    def reconcile_ep_ctx(self, ctx, req_id):
        """Re-compute episode pairing for stale cached /r/ URLs."""
        season, _, episode = self.parse_ep_ctx(ctx)
        if season is None or episode is None or not req_id:
            return ctx
        parts = req_id.split(":")
        ext_id = ":".join(parts[:2]) if parts[0] == "tmdb" and len(parts) >= 2 else parts[0]
        meta = self.meta.cinemeta_meta("series", ext_id)
        tmdb_id = meta.get("tmdb_id")
        if not tmdb_id:
            return ctx
        eps = self.meta.tmdb_season_episodes(tmdb_id, season)
        if not eps:
            return ctx
        _, paired_total, raw_total = self.meta.build_paired_episode_map(
            eps, (req_id, ext_id, meta.get("imdb_id"))
        )
        if paired_total > 0 and paired_total < raw_total:
            return f"{season}:{episode}~{paired_total}/{raw_total}"
        return f"{season}:{episode}"

    def pick_episode(self, files, season, episode, pairing=None):
        """Select the file matching S:E from a multi-file pack."""
        vids = [
            f
            for f in files
            if ext_of(str(f.get("name") or f.get("short_name") or "")) in self.settings.playable
        ]
        if not vids:
            return None
        if len(vids) == 1 or episode is None:
            return max(vids, key=lambda f: f.get("size") or 0)
        names = [str(f.get("name") or f.get("short_name") or "") for f in vids]
        target = resolve_target_episode_from_names(
            names, season, episode, pairing, self.settings.playable, self.settings.archive
        )
        for f, fn in zip(vids, names):
            s, rng = extract_season_ep(fn, self.settings.playable, self.settings.archive)
            if season is not None and s is not None and s != season:
                continue
            if rng is not None and rng[0] <= target <= rng[1]:
                return f
        return max(vids, key=lambda f: f.get("size") or 0)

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
            season, pairing, episode = self.parse_ep_ctx(ep_ctx)
            picked = self.pick_extracted(files, season, episode, pairing)
            if picked:
                fpath = os.path.join(self.torbox.extract_dir(web_id), picked)
                if os.path.exists(fpath):
                    with self.state.lock:
                        self.state.failed.pop(orig_link, None)
                        self.state.failed.pop(link, None)
                    return "file", (web_id, os.path.basename(picked), fpath, os.path.getsize(fpath))

        item, web_id = self.torbox.ensure_webdl(link)
        deadline = time.time() + self.settings.bg_resolve_timeout
        while time.time() < deadline:
            if not item:
                item = self.torbox.torbox_mylist(web_id)
            if item and self.torbox.webdl_ready(item):
                video, archive = self.torbox.classify_files(item)
                if video:
                    files = item.get("files") or []
                    season, pairing, episode = self.parse_ep_ctx(ep_ctx)
                    chosen = self.pick_episode(files, season, episode, pairing) or video
                    url = self.torbox.requestdl_url(web_id, file_id=chosen["id"])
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
                    season, pairing, episode = self.parse_ep_ctx(ep_ctx)
                    picked = self.pick_extracted(videos, season, episode, pairing) or videos[0]
                    fpath = os.path.join(self.torbox.extract_dir(web_id), picked)
                    return "file", (web_id, os.path.basename(picked), fpath, os.path.getsize(fpath))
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
                self.log(
                    f"waiting web_id={web_id} state={item.get('download_state') or item.get('status')} "
                    f"progress={item.get('progress')} size={sz}"
                )
            time.sleep(3)
            item = None
        raise TimeoutError(f"webdl {web_id} timed out after {self.settings.bg_resolve_timeout}s")

    def pick_extracted(self, videos, season, episode, pairing=None):
        if not videos:
            return None
        if len(videos) == 1 or episode is None:
            return videos[0]
        target = resolve_target_episode_from_names(
            videos, season, episode, pairing, self.settings.playable, self.settings.archive
        )
        for v in videos:
            s, rng = extract_season_ep(v, self.settings.playable, self.settings.archive)
            if season is not None and s is not None and s != season:
                continue
            if rng is not None and rng[0] <= target <= rng[1]:
                return v
        return videos[0]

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
                season, pairing, episode = self.parse_ep_ctx(ep_ctx)
                picked = self.pick_extracted(files, season, episode, pairing)
                if picked:
                    fpath = os.path.join(self.torbox.extract_dir(wid), picked)
                    if os.path.exists(fpath):
                        return "file", (wid, os.path.basename(picked), fpath, os.path.getsize(fpath))

        ev = self.start_resolve(link, ep_ctx)
        if ev.wait(self.settings.resolve_failfast):
            if ev.error:
                return None, ev.error
            return ev.result or (None, "empty")
        return "downloading", "Preparando tu video..."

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
