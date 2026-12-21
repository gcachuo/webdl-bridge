"""Torznab client, indexer circuit breaker, and release title/episode matching."""

import difflib
import re
import time
import unicodedata
import urllib.parse
import xml.etree.ElementTree as ET

from webdl_bridge.http_utils import b64d, ext_of, http_get, log

_EPISODE_MARKER_RE = re.compile(
    r"(?:\b[st]0*\d+\s*e0*\d+\b|\be0*\d+\s*-\s*e?0*\d+\b|\b(?:s|temporadas?|temp)[\s._-]*[\(\[]?0*\d+\b)",
    re.I,
)
_RELEASE_SPLIT_RE = re.compile(
    r"(?:[\(\[]\s*(?:19\d{2}|20\d{2})\s*[\)\]]"
    r"|(?<=[\s._-])(?:19\d{2}|20\d{2})(?=[\s._-]+(?:full[\s._-]*hd|2160p|1080p|720p|576p|480p|4k|web[\s._-]*dl|webrip|hdrip|dvdrip|bdrip|brrip|bluray|blu[\s._-]*ray|remux|hdtv|latino|castellano|spanish|english|dual|mega|mediafire|gdrive|1fichier|megaup)\b)"
    r"|\b(?:full[\s._-]*hd|2160p|1080p|720p|576p|480p|4k|web[\s._-]*dl|webrip|hdrip|dvdrip|bdrip|brrip|bluray|blu[\s._-]*ray|remux|hdtv|s\d{1,2}e\d{1,3}|t\d{1,2}[\s._-]*e\d{1,3}|temp(?:oradas?)?[\s._-]*[\(\[]?\d+|latino|castellano)\b)",
    re.I,
)
_SEASON_PACK_LABEL_RE = re.compile(
    r"[.\s_-]*\btemporadas?\s*:?[.\s,_-]*\d+(?:[.\s,_-]+(?:y\b|&)?[.\s,_-]*\d+)*(?=[.\s_-]|$)",
    re.I,
)
_LATIN_RE = re.compile(r"[A-Za-z]")


def query_titles(titles):
    """Filter out non-Latin titles for Torznab queries when at least one Latin title exists."""
    cleaned = [t.strip() for t in (titles or []) if t and t.strip()]
    latin = [t for t in cleaned if _LATIN_RE.search(t)]
    pool = latin if latin else cleaned
    seen = set()
    out = []
    for t in pool:
        key = t.lower()
        if key not in seen:
            seen.add(key)
            out.append(t)
    return out


def is_secondary_volume(name: str) -> bool:
    if not name:
        return False
    m = re.search(r"(?i)\.part0*(\d+)(?:\.rar)?$", name.strip())
    if m and int(m.group(1)) > 1:
        return True
    if re.search(r"(?i)\.r\d{2}$", name.strip()):
        return True
    m = re.search(r"(?i)\.0*(\d+)$", name.strip())
    if m and int(m.group(1)) > 1:
        return True
    return False


def item_fl_name(it, playable=(), archive=()):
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
        if any(low.endswith(ext) for ext in playable + archive):
            return seg
    return ""


def norm_title(s):
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = re.sub(r"[^\w\s]", " ", s.lower())
    return re.sub(r"\s+", " ", s).strip()


def item_matches_request(it, media_type, titles, year, playable=(), archive=(), season=None):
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
    fl_name = item_fl_name(it, playable, archive)
    if is_secondary_volume(fl_name) or is_secondary_volume(raw_title):
        return False
    if media_type == "movie":
        if _EPISODE_MARKER_RE.search(raw_title) or _EPISODE_MARKER_RE.search(fl_name):
            return False

    raw = re.sub(r"-[A-Za-z0-9_]+$", "", raw_title)
    m = _RELEASE_SPLIT_RE.search(raw)
    cand_raw = raw[: m.start()] if m else raw
    ym = re.search(r"(19\d{2}|20\d{2})", raw[m.start() :]) if m else None
    item_year = int(ym.group(1)) if ym else None
    if year and year.isdigit() and item_year is not None:
        req_year = int(year)
        if media_type == "movie" and abs(item_year - req_year) > 1:
            return False
        if media_type == "series":
            if item_year < req_year - 1:
                return False
            eff_season = (
                season if season is not None else extract_season_ep(it, playable, archive)[0]
            )
            if eff_season == 1 and item_year > req_year + 1:
                return False

    cand = norm_title(cand_raw)
    if not cand:
        return False
    cand_nums = re.findall(r"\b\d+\b", cand)
    for t in titles:
        target = norm_title(t)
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


def extract_season_ep(it, playable=(), archive=()):
    """Extract (item_season, ep_range) from ?fl= filename or item title."""
    if isinstance(it, str):
        fl = it
    else:
        fl = item_fl_name(it, playable, archive) or it.get("title", "")
    sm = re.search(
        r"(?:^|[\s._\-\[\(])(?:t|s)0*(\d+)(?=$|[\s._\-\]\)]|e\d+)|(?:^|[\s._\-\[\(])0*(\d+)x\d+\b",
        fl,
        re.I,
    )
    item_season = int(next(g for g in sm.groups() if g is not None)) if sm else None
    rm = re.search(r"(?:^|[\s._\-\[\(]|\d)e0*(\d+)\s*-\s*e?0*(\d+)\b", fl, re.I)
    if rm:
        return item_season, (int(rm.group(1)), int(rm.group(2)))
    em = re.search(
        r"(?:^|[\s._\-\[\(])s0*\d+\s*(?:e|\s*-\s*)0*(\d+)\b|(?:^|[\s._\-\[\(])e0*(\d+)\b|(?:^|[\s._\-\[\(])\d+x0*(\d+)\b|\bcap(?:itulo)?\s*0*(\d+)\b",
        fl,
        re.I,
    )
    if em:
        ep = int(next(g for g in em.groups() if g is not None))
        return item_season, (ep, ep)
    return item_season, None


def resolve_target_episode(items, season, episode, season_pairing=None, playable=(), archive=()):
    """Determine target episode number supporting absolute series numbering and paired short segments."""
    if season is None or episode is None:
        return episode
    parsed = [extract_season_ep(it, playable, archive) for it in items]
    cur_mins = [rng[0] for s, rng in parsed if s == season and rng]
    cur_maxs = [rng[1] for s, rng in parsed if s == season and rng]
    cur_min = min(cur_mins, default=0)
    cur_max = max(cur_maxs, default=0)

    if season > 1:
        prev_max = max(
            (rng[1] for s, rng in parsed if s is not None and s < season and rng),
            default=0,
        )
        if cur_min > 1 and prev_max > 0 and cur_min > prev_max:
            offset = prev_max if cur_min == prev_max + 1 else (cur_min - 1)
            return offset + episode

    if season_pairing:
        ep_map, paired_total, raw_total = season_pairing
        if ep_map and paired_total < raw_total and episode in ep_map:
            if cur_min == 1 and 0 < cur_max <= paired_total + 1 and cur_max < raw_total * 0.75:
                return ep_map[episode]
    return episode


def filter_series_items(found, season, episode, season_pairing=None, playable=(), archive=()):
    """Filter items by season and mapped episode number per indexer."""
    by_ix = {}
    for it in found:
        by_ix.setdefault(it.get("indexer"), []).append(it)
    target_by_ix = {
        ix: resolve_target_episode(
            ix_items, season, episode, season_pairing=season_pairing, playable=playable, archive=archive
        )
        for ix, ix_items in by_ix.items()
    }
    explicit_seasons_by_ix = {
        ix: {s for it in ix_items for s, _ in [extract_season_ep(it, playable, archive)] if s is not None}
        for ix, ix_items in by_ix.items()
    }
    out = []
    for it in found:
        ix = it.get("indexer")
        s, rng = extract_season_ep(it, playable, archive)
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
        it_copy["_ep_mapped"] = target_ep != episode
        it_copy["_season_matched"] = s == season
        out.append(it_copy)
    return out


def clean_stream_title(raw_title):
    """Sanitize release title so AIOStreams StreamParser/FileParser don't misparse."""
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
    head, tail = raw[: split.start()], raw[split.start() :]
    pack = re.match(
        r"\btemp(?:oradas?)?[.\s:_-]*"
        r"(?:\(\s*\d{1,2}(?:\s*[-,]\s*\d{1,2})*\s*\)"
        r"|\[\s*\d{1,2}(?:\s*[-,]\s*\d{1,2})*\s*\]"
        r"|\d{1,2}(?:[.\s,_-]+(?:y[.\s,_-]+)?\d{1,2})*)"
        r"(?=$|[.\s,_-])",
        tail,
        re.I,
    )
    if not pack:
        return fallback
    source_years = set(re.findall(r"\(\s*((?:19|20)\d{2})\s*\)", tail))
    if source_years != {str(year)}:
        return fallback
    stopwords = {"the", "de", "la", "el", "los", "las", "of", "a", "y", "and", "del"}
    candidate = norm_title(head)
    tokens = sorted(w for w in candidate.split() if w not in stopwords)
    if not tokens:
        return fallback
    canonical = next(
        (
            t
            for t in titles
            if t
            and sorted(w for w in norm_title(t).split() if w not in stopwords) == tokens
            and re.findall(r"\b\d+\b", norm_title(t)) == re.findall(r"\b\d+\b", candidate)
        ),
        None,
    )
    if canonical is None:
        return fallback
    tail = tail[pack.end() :]
    tail = re.sub(r"\[\s*(?:19|20)\d{2}\s*\]|\(\s*(?:19\d{2}|20\d{2})\s*\)", "", tail)
    return clean_stream_title(f"{canonical} ({year}) {tail}")


def direct_filename(filename, is_direct):
    """Insert '.direct' before the last -TAG so AIOStreams preserves release group."""
    if not is_direct:
        return filename
    base, sep, tag = filename.rpartition("-")
    if not sep:
        return filename + ".direct"
    return base + ".direct-" + tag


class TorznabClient:
    """Queries Jackett Torznab endpoints with capabilities cache and cooldown circuit-breaker."""

    def __init__(self, settings, state, *, http_get_fn=http_get, log_fn=log):
        self.settings = settings
        self.state = state
        self.http_get = http_get_fn
        self.log = log_fn

    def indexer_caps(self, indexer):
        """Query Torznab t=caps to inspect indexer capabilities."""
        now = time.time()
        with self.state.lock:
            cached = self.state.caps_cache.get(indexer)
            if cached and (now - cached[0] < 21600):
                return dict(cached[1])
        url = (
            f"{self.settings.jackett_url}/api/v2.0/indexers/{indexer}"
            f"/results/torznab/api?apikey={self.settings.jackett_apikey}&t=caps"
        )
        caps = {"tv_available": True, "supports_ep": True}
        try:
            xml = self.http_get(url, timeout=4)
            root = ET.fromstring(xml)
            tv_el = root.find(".//searching/tv-search")
            if tv_el is not None:
                avail = (tv_el.attrib.get("available") or "yes").strip().lower()
                caps["tv_available"] = avail != "no"
                params_str = tv_el.attrib.get("supportedParams") or ""
                params = {p.strip().lower() for p in params_str.split(",") if p.strip()}
                if params:
                    caps["supports_ep"] = "ep" in params
            with self.state.lock:
                self.state.caps_cache[indexer] = (now, caps)
                if len(self.state.caps_cache) > 100:
                    self.state.caps_cache.clear()
        except Exception as e:
            self.log(f"t=caps failed for {indexer}: {e}")
            with self.state.lock:
                self.state.caps_cache[indexer] = (now - 21600 + 60, caps)
        return dict(caps)

    def indexer_in_cooldown(self, indexer):
        now = time.time()
        with self.state.lock:
            st = self.state.indexer_health.get(indexer)
            if not st:
                return False
            if now < st.get("cooldown_until", 0):
                return True
            if st.get("cooldown_until", 0) > 0:
                st["cooldown_until"] = 0
                st["fails"] = 0
            return False

    def record_indexer_ok(self, indexer):
        with self.state.lock:
            if indexer in self.state.indexer_health:
                self.state.indexer_health[indexer] = {"fails": 0, "cooldown_until": 0}

    def record_indexer_fail(self, indexer):
        now = time.time()
        with self.state.lock:
            st = self.state.indexer_health.setdefault(indexer, {"fails": 0, "cooldown_until": 0})
            st["fails"] += 1
            if (
                st["fails"] >= self.settings.indexer_fail_threshold
                and self.settings.indexer_cooldown > 0
            ):
                st["cooldown_until"] = now + self.settings.indexer_cooldown
                self.log(
                    f"indexer {indexer} entered cooldown for {self.settings.indexer_cooldown}s "
                    f"after {st['fails']} consecutive failures"
                )

    def torznab_items(self, indexer, params, errors=None, cache_key=None, net_events=None):
        now = time.time()
        if cache_key is not None:
            with self.state.lock:
                cached = self.state.torznab_cache.get(cache_key)
                if cached and (now - cached[0] < self.settings.stream_ttl):
                    is_err = cached[2] if len(cached) > 2 else False
                    if is_err and errors is not None:
                        errors.append(indexer)
                    return [dict(it) for it in cached[1]]

        qs = {"apikey": self.settings.jackett_apikey, "extended": "1", "limit": "100", **params}
        url = (
            f"{self.settings.jackett_url}/api/v2.0/indexers/{indexer}"
            f"/results/torznab/api?{urllib.parse.urlencode(qs)}"
        )
        try:
            xml = self.http_get(url, timeout=self.settings.torznab_timeout)
        except Exception as e:
            self.log(f"torznab {indexer} {params.get('q','')!r} failed: {e}")
            if errors is not None:
                errors.append(indexer)
            if net_events is not None:
                with self.state.lock:
                    net_events["fail"].add(indexer)
            if cache_key is not None and self.settings.torznab_err_ttl > 0:
                with self.state.lock:
                    self.state.torznab_cache[cache_key] = (
                        time.time() - self.settings.stream_ttl + self.settings.torznab_err_ttl,
                        [],
                        True,
                    )
                    if len(self.state.torznab_cache) > 1000:
                        self.state.torznab_cache.clear()
            return []
        try:
            root = ET.fromstring(xml)
        except ET.ParseError:
            return []
        if net_events is not None:
            with self.state.lock:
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
            if e in self.settings.archive:
                kind = "archive"
            elif e in self.settings.playable or not e:
                kind = "video"
            else:
                continue
            cats = [
                a.attrib.get("value", "")
                for a in it.findall("{http://torznab.com/schemas/2015/feed}attr")
                if a.attrib.get("name") == "category" and a.attrib.get("value")
            ]
            items.append(
                {
                    "title": tag("title"),
                    "link": link,
                    "size": tag("size"),
                    "kind": kind,
                    "indexer": indexer,
                    "cats": cats,
                }
            )

        if cache_key is not None:
            with self.state.lock:
                self.state.torznab_cache[cache_key] = (time.time(), items, False)
                if len(self.state.torznab_cache) > 1000:
                    self.state.torznab_cache.clear()

        return items

    def search_pack_indexer(self, indexer, titles, media_type, year, errors, net_events=None):
        """Sequentially query titles for a slow/pack indexer, stopping on first match or error."""
        t_mode = "tvsearch" if media_type == "series" else "search"
        cache_tag = "tv_pack" if media_type == "series" else "movie_pack"
        items = []
        for t in query_titles(titles):
            ix_errs = []
            res = self.torznab_items(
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
            if any(
                item_matches_request(
                    it, media_type, titles, year, self.settings.playable, self.settings.archive
                )
                for it in res
            ):
                break
        return items
