"""TMDB/Cinemeta metadata lookup, short-episode merging, and series meta sanitizer."""

import json
import re
import time

from webdl_bridge.http_utils import http_get, log

_GENERIC_EP_NAME_RE = re.compile(r"^(?:episodio|episode|cap[ií]tulo)\s+\d+$", re.I)


def _tmdb_meta_fields(r):
    name = r.get("name") or r.get("title") or ""
    orig = r.get("original_name") or r.get("original_title") or ""
    date = r.get("first_air_date") or r.get("release_date") or ""
    return {"name": name, "original_name": orig, "year": date[:4], "tmdb_id": r.get("id")}


def parse_runtime_min(val):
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


def episode_air_date(e):
    d = e.get("air_date") or e.get("firstAired") or e.get("released") or ""
    return str(d).strip()[:10]


def group_short_episodes(ordered):
    """Group short-segment episodes (<=15m) into combined ~22m broadcast episodes."""
    if not ordered:
        return []
    runtimes = [parse_runtime_min(e.get("runtime")) for e in ordered]
    short_count = sum(1 for r in runtimes if 0 < r <= 15)
    if short_count < len(ordered) * 0.6:
        return []
    groups = []
    acc = 0
    for i, e in enumerate(ordered):
        rt = runtimes[i] or 11
        cur_d = episode_air_date(e)
        prev_d = episode_air_date(ordered[i - 1]) if i > 0 else ""
        next_d = episode_air_date(ordered[i + 1]) if i + 1 < len(ordered) else ""
        date_boundary = bool(cur_d and prev_d and cur_d != prev_d and cur_d == next_d)
        if acc == 0 or acc + rt > 26 or date_boundary:
            groups.append([e])
            acc = rt
        else:
            groups[-1].append(e)
            acc += rt
    return groups


def precombined_season_cutoff(ordered):
    """If ordered episodes pack combined 'A / B' titles into 1..K followed by a trailing
    block of untranslated 'Episodio N' placeholders (K+1..N), return K; else None."""
    raw_total = len(ordered)
    if raw_total < 6:
        return None
    non_gen = [
        i
        for i, e in enumerate(ordered)
        if (e.get("name") or "").strip()
        and not _GENERIC_EP_NAME_RE.match((e.get("name") or "").strip())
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


def split_long_merged_episodes(ordered_vids, season, id_base, split_double_by_runtime=False):
    """Split multi-part long episodes (e.g. 72min 'I / II / III', or >=1.60x median runtime
    when opt-in) into individual episodes and renumber subsequent episodes in the season."""
    runtimes = sorted(r for r in (parse_runtime_min(v.get("runtime")) for v in ordered_vids) if r > 0)
    if runtimes:
        mid = len(runtimes) // 2
        base_rt = runtimes[mid] if len(runtimes) % 2 else (runtimes[mid - 1] + runtimes[mid]) / 2
    else:
        base_rt = 22
    out = []
    changed = False
    ep_num = 1
    for v in ordered_vids:
        rt = parse_runtime_min(v.get("runtime"))
        name = (v.get("name") or "").strip()
        parts = [p.strip() for p in name.split(" / ") if p.strip()] if " / " in name else []
        by_runtime = False
        if not parts and split_double_by_runtime and base_rt > 0 and rt >= base_rt * 1.60:
            n_parts = max(2, round(rt / base_rt))
            parts = [f"{name} (Parte {i})" if name else f"Parte {i}" for i in range(1, n_parts + 1)]
            by_runtime = True
        can_split = (
            (len(parts) >= 2 and (rt / len(parts)) >= base_rt * 0.75)
            if by_runtime
            else (rt >= 45 and len(parts) >= 2 and (rt / len(parts)) >= 18)
        )
        if can_split:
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


class MetaClient:
    """Metadata resolver and series metadata sanitizer backed by BridgeState caches."""

    def __init__(self, settings, state, *, http_get_fn=http_get, log_fn=log):
        self.settings = settings
        self.state = state
        self.http_get = http_get_fn
        self.log = log_fn

    def cinemeta_meta(self, media_type, ext_id):
        """Resolve title/year via TMDB (tmdb:<id> direct or tt<imdb> via /find)."""
        now = time.time()
        with self.state.lock:
            cached = self.state.meta_cache.get((media_type, ext_id))
            if cached and (now - cached[0] < 86400):
                return dict(cached[1])

        res = {}
        api = self.settings.tmdb_api
        if api:
            if ext_id.startswith("tmdb:"):
                tmdb_id = ext_id.split(":", 1)[1]
                ep_type = "tv" if media_type == "series" else "movie"
                try:
                    data = json.loads(
                        self.http_get(
                            f"https://api.themoviedb.org/3/{ep_type}/{tmdb_id}?api_key={api}&language=es-MX",
                            timeout=8,
                        )
                    )
                    if data:
                        res = _tmdb_meta_fields(data)
                except Exception as e:
                    self.log(f"tmdb lookup failed for {ext_id}: {e}")
            else:
                try:
                    data = json.loads(
                        self.http_get(
                            f"https://api.themoviedb.org/3/find/{ext_id}?api_key={api}&external_source=imdb_id&language=es-MX",
                            timeout=8,
                        )
                    )
                    results = (
                        (data.get("tv_results") or [])
                        if media_type == "series"
                        else (data.get("movie_results") or [])
                    )
                    if results:
                        res = _tmdb_meta_fields(results[0])
                except Exception as e:
                    self.log(f"tmdb find failed for {ext_id}: {e}")
        if not res:
            try:
                d = json.loads(
                    self.http_get(
                        f"https://v3-cinemeta.strem.io/meta/{'series' if media_type == 'series' else 'movie'}/{ext_id}.json",
                        timeout=8,
                    )
                )
                res = d.get("meta") or {}
            except Exception as e:
                self.log(f"cinemeta failed for {ext_id}: {e}")
                res = {}

        if res and (res.get("name") or res.get("title")):
            with self.state.lock:
                self.state.meta_cache[(media_type, ext_id)] = (time.time(), res)
                if len(self.state.meta_cache) > 500:
                    self.state.meta_cache.clear()

        return res

    def tmdb_season_episodes(self, tmdb_id, season):
        """Fetch and cache TMDB episode metadata (number, runtime, localized name) for a season."""
        api = self.settings.tmdb_api
        if not (api and tmdb_id and season is not None):
            return []
        key = (int(tmdb_id), int(season))
        with self.state.lock:
            hit = self.state.season_meta_cache.get(key)
            if hit and time.time() - hit[0] < 86400:
                return hit[1]
        try:
            data = json.loads(
                self.http_get(
                    f"https://api.themoviedb.org/3/tv/{tmdb_id}/season/{season}?api_key={api}&language=es-MX",
                    timeout=5,
                )
            )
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
            self.log(f"tmdb season lookup failed for {tmdb_id} S{season}: {e}")
            return []
        with self.state.lock:
            self.state.season_meta_cache[key] = (time.time(), eps)
            if len(self.state.season_meta_cache) > 500:
                self.state.season_meta_cache.clear()
        return eps

    def should_merge_short_season(self, ordered, *ids):
        norm_ids = {str(x).strip().lower() for x in ids if x}
        if norm_ids & self.settings.meta_no_merge_short_ids:
            return False
        if norm_ids & self.settings.meta_merge_short_ids:
            return True
        if not self.settings.meta_auto_merge_short or not ordered:
            return False
        if sum(1 for e in ordered if "/" in (e.get("name") or "")) >= len(ordered) * 0.5:
            return False
        counts = {}
        for e in ordered:
            d = episode_air_date(e)
            if d:
                counts[d] = counts.get(d, 0) + 1
        if not counts:
            return False
        in_pairs = sum(c for c in counts.values() if 2 <= c <= 3)
        return (in_pairs / len(ordered)) >= 0.65

    def episode_group_spec(self, *ids):
        groups = self.settings.meta_episode_groups or {}
        for x in ids:
            if x:
                spec = groups.get(str(x).strip().lower())
                if spec:
                    return spec
        return None

    def should_split_double(self, season, *ids):
        rules = self.settings.meta_split_double_ids or {}
        for x in ids:
            if not x:
                continue
            key = str(x).strip().lower()
            if key in rules:
                seasons = rules[key]
                return seasons is None or season in seasons
        return False

    def tmdb_episode_group_seasons(self, group_id, chunk_size=None, id_base=""):
        """Fetch TMDB Episode Group, pair short segments, and optionally chunk into fixed-size seasons."""
        api = self.settings.tmdb_api
        if not (api and group_id):
            return {}
        key = (group_id, chunk_size, id_base)
        now = time.time()
        with self.state.lock:
            hit = self.state.ep_group_cache.get(key)
            if hit and now - hit[0] < 86400:
                return hit[1]
        try:
            eg = json.loads(
                self.http_get(
                    f"https://api.themoviedb.org/3/tv/episode_group/{group_id}?api_key={api}&language=es-MX",
                    timeout=8,
                )
            )
        except Exception as e:
            self.log(f"tmdb episode_group {group_id} failed: {e}")
            return {}
        all_combined = []
        by_s = {}
        for g in sorted(eg.get("groups") or [], key=lambda x: x.get("order", 0)):
            sn = g.get("order") or 0
            if sn <= 0:
                continue
            eps = sorted(g.get("episodes") or [], key=lambda x: x.get("order", 0))
            groups = group_short_episodes(eps) or [[e] for e in eps]
            s_list = []
            for grp in groups:
                raw_names = [
                    (x.get("name") or "").strip()
                    for x in grp
                    if (x.get("name") or "").strip()
                    and not _GENERIC_EP_NAME_RE.match((x.get("name") or "").strip())
                ]
                name = " / ".join(list(dict.fromkeys(raw_names))) if raw_names else ""
                ovs = list(dict.fromkeys((x.get("overview") or "").strip() for x in grp if (x.get("overview") or "").strip()))
                total_rt = sum(parse_runtime_min(x.get("runtime")) or 11 for x in grp)
                still = grp[0].get("still_path")
                air = grp[0].get("air_date")
                item = {
                    "name": name,
                    "overview": "\n\n".join(ovs),
                    "description": "\n\n".join(ovs),
                    "runtime": f"{total_rt}min",
                    "firstAired": f"{air}T00:00:00.001Z" if air else None,
                    "released": f"{air}T00:00:00.000Z" if air else None,
                    "thumbnail": f"https://image.tmdb.org/t/p/w500{still}" if still else None,
                }
                all_combined.append(item)
                s_list.append(item)
            by_s[sn] = s_list

        if chunk_size and chunk_size > 0:
            by_s = {i // chunk_size + 1: all_combined[i:i + chunk_size] for i in range(0, len(all_combined), chunk_size)}

        out = {}
        for sn, items in by_s.items():
            out[sn] = []
            for ep_num, it in enumerate(items, 1):
                v = dict(it)
                v["season"] = sn
                v["episode"] = ep_num
                v["number"] = ep_num
                if id_base:
                    v["id"] = f"{id_base}:{sn}:{ep_num}"
                if not v["name"]:
                    v["name"] = f"Episodio {ep_num}"
                out[sn].append(v)

        with self.state.lock:
            self.state.ep_group_cache[key] = (now, out)
            if len(self.state.ep_group_cache) > 100:
                self.state.ep_group_cache.clear()
        return out

    def cinemeta_season_videos(self, imdb_id):
        """Fetch and cache Cinemeta videos grouped by season (TTL 24h) for missing-episode backfill."""
        if not (imdb_id and str(imdb_id).startswith("tt")):
            return {}
        now = time.time()
        with self.state.lock:
            hit = self.state.cm_videos_cache.get(imdb_id)
            if hit and now - hit[0] < 86400:
                return hit[1]
        by_s = {}
        try:
            d = json.loads(
                self.http_get(
                    f"https://v3-cinemeta.strem.io/meta/series/{imdb_id}.json",
                    timeout=4,
                )
            )
            for v in (d.get("meta") or {}).get("videos") or []:
                s = v.get("season")
                if isinstance(s, int) and s > 0:
                    by_s.setdefault(s, []).append(v)
            for s in by_s:
                by_s[s].sort(key=lambda x: x.get("episode") or x.get("number") or 0)
        except Exception:
            return {}
        with self.state.lock:
            self.state.cm_videos_cache[imdb_id] = (now, by_s)
            if len(self.state.cm_videos_cache) > 500:
                self.state.cm_videos_cache.clear()
        return by_s

    def sanitize_series_meta_bytes(self, raw_bytes, req_id=None):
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
        eg_spec = self.episode_group_spec(*series_ids)
        if eg_spec:
            id_base = str(meta.get("id") or req_id or meta.get("imdb_id") or "")
            eg_by_s = self.tmdb_episode_group_seasons(eg_spec[0], eg_spec[1], id_base=id_base)
            if eg_by_s:
                s0_vids = [v for v in videos if isinstance(v, dict) and (v.get("season") or 0) == 0]
                new_vids = list(s0_vids)
                for sn in sorted(eg_by_s):
                    new_vids.extend(eg_by_s[sn])
                meta["videos"] = new_vids
                self.log(f"sanitized meta {id_base}: episode_group={eg_spec[0]} ({', '.join(f'S{sn}={len(eg_by_s[sn])}' for sn in sorted(eg_by_s))})")
                return json.dumps(doc, ensure_ascii=False).encode("utf-8")

        imdb_id = next(
            (
                str(x)
                for x in (meta.get("imdb_id"), req_id, meta.get("id"))
                if x and str(x).startswith("tt")
            ),
            None,
        )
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
            k = precombined_season_cutoff(ordered_vids)
            if k is not None:
                for orig_idx, _ in ordered_pairs[k:]:
                    drop_indices.add(orig_idx)
                changes.append(f"S{s} {len(ordered_vids)}->{k}")
                continue
            if self.should_merge_short_season(ordered_vids, *series_ids):
                groups = group_short_episodes(ordered_vids)
                if 0 < len(groups) < len(ordered_vids):
                    first_id = str(ordered_vids[0].get("id") or "")
                    id_base = (
                        first_id.rsplit(":", 2)[0]
                        if first_id.count(":") >= 2
                        else (meta.get("id") or req_id or "")
                    )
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
                            if (x.get("name") or "").strip()
                            and not _GENERIC_EP_NAME_RE.match((x.get("name") or "").strip())
                        ]
                        uniq_names = list(dict.fromkeys(raw_names))
                        base["name"] = " / ".join(uniq_names) if uniq_names else f"Episodio {ep_num}"
                        ovs = list(
                            dict.fromkeys(
                                (x.get("overview") or "").strip()
                                for x in grp
                                if (x.get("overview") or "").strip()
                            )
                        )
                        if ovs:
                            base["overview"] = "\n\n".join(ovs)
                        descs = list(
                            dict.fromkeys(
                                (x.get("description") or "").strip()
                                for x in grp
                                if (x.get("description") or "").strip()
                            )
                        )
                        if descs:
                            base["description"] = "\n\n".join(descs)
                        total_rt = sum(parse_runtime_min(x.get("runtime")) or 11 for x in grp)
                        base["runtime"] = f"{total_rt}min"
                        merged.append(base)
                    replace_first[ordered_pairs[0][0]] = merged
                    for orig_idx, _ in ordered_pairs[1:]:
                        drop_indices.add(orig_idx)
                    changes.append(f"S{s} {len(ordered_vids)}->{len(merged)}m")
                    continue

            if not group_short_episodes(ordered_vids):
                first_id = str(ordered_vids[0].get("id") or "")
                id_base = (
                    first_id.rsplit(":", 2)[0]
                    if first_id.count(":") >= 2
                    else (meta.get("id") or req_id or "")
                )
                split_vids = split_long_merged_episodes(
                    ordered_vids,
                    s,
                    id_base,
                    split_double_by_runtime=self.should_split_double(s, *series_ids),
                )
                cur_vids = split_vids or ordered_vids
                cur_nums = [v.get("episode") or v.get("number") or 0 for v in cur_vids]
                if (
                    imdb_id
                    and len(cur_vids) < 20
                    and sorted(cur_nums) == list(range(1, len(cur_vids) + 1))
                ):
                    if cm_by_s is None:
                        cm_by_s = self.cinemeta_season_videos(imdb_id)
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
        self.log(f"sanitized meta {meta.get('id') or meta.get('name')}: {', '.join(changes)}")
        return json.dumps(doc, ensure_ascii=False).encode("utf-8")

    def build_paired_episode_map(self, episodes, series_ids=()):
        """Map short-segment episode numbers (<=15m) into combined ~22m broadcast episodes."""
        if not episodes:
            return {}, 0, 0
        ordered = sorted(
            [e for e in episodes if e.get("episode_number")],
            key=lambda x: x["episode_number"],
        )
        if not ordered:
            return {}, 0, len(episodes)
        groups = group_short_episodes(ordered)
        if not groups:
            return {}, 0, len(ordered)
        ep_map = {}
        for cur_ep, grp in enumerate(groups, 1):
            for e in grp:
                ep_map[e["episode_number"]] = cur_ep

        paired_total, raw_total = len(groups), len(ordered)
        k = precombined_season_cutoff(ordered) if 0 < paired_total < raw_total else None
        if k is not None:
            head, tail = ordered[:k], ordered[k:]
            paired_total = head[-1]["episode_number"]
            for e in head:
                n = e["episode_number"]
                ep_map[n] = n
            for e in tail:
                n = e["episode_number"]
                ep_map[n] = min(paired_total, ep_map.get(n, paired_total))
        elif 0 < paired_total < raw_total and (
            self.episode_group_spec(*series_ids) or self.should_merge_short_season(ordered, *series_ids)
        ):
            for e in ordered:
                n = e["episode_number"]
                ep_map[n] = n if n <= paired_total else min(paired_total, ep_map.get(n, paired_total))
        return ep_map, paired_total, raw_total
