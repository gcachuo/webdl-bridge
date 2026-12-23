"""Configuration dataclasses and environment loader (stdlib only, no side effects)."""

from dataclasses import dataclass, field
import os
import re
from typing import Mapping


def _env_hosts(environ, name, default):
    return {
        h.strip().lower()
        for h in environ.get(name, default).split(",")
        if h.strip()
    }


def _env_regexes(environ, name, default):
    return [
        re.compile(p)
        for p in environ.get(name, default).split(",")
        if p.strip()
    ]


def _env_episode_groups(environ, name):
    out = {}
    for tok in environ.get(name, "").split(","):
        tok = tok.strip()
        if "=" not in tok:
            continue
        k, v = tok.split("=", 1)
        k, v = k.strip().lower(), v.strip()
        if not k or not v:
            continue
        if ":" in v:
            gid, csz = v.split(":", 1)
            out[k] = (gid.strip(), int(csz) if csz.strip().isdigit() else None)
        else:
            out[k] = (v, None)
    return out


def _env_split_double_ids(environ, name):
    out = {}
    for tok in environ.get(name, "").split(","):
        tok = tok.strip()
        if not tok:
            continue
        tok_l = tok.lower()
        # Split trailing :seasons only when token has a season spec (digits/ranges/semicolons)
        # Careful: ids can be "tmdb:2316" or "tmdb:2316:3,4" -> use ';' or check after last ':'
        parts = tok_l.split(":")
        if tok_l.startswith("tmdb:") and len(parts) >= 3:
            key = f"{parts[0]}:{parts[1]}"
            seasons_raw = parts[2]
        elif not tok_l.startswith("tmdb:") and len(parts) >= 2:
            key = parts[0]
            seasons_raw = parts[1]
        else:
            out[tok_l] = None
            continue
        seasons = {int(s) for s in seasons_raw.split(";") if s.strip().isdigit()}
        out[key] = seasons or None
    return out


@dataclass
class Settings:
    port: int
    torbox_api: str
    jackett_url: str
    jackett_apikey: str
    indexers: list
    public_base: str
    resolve_timeout: int
    resolve_failfast: int
    bg_resolve_timeout: int
    data_dir: str
    scratch_dir: str
    scratch_max_bytes: int
    scratch_min_free_bytes: int
    torznab_timeout: int
    stream_ttl: int
    indexer_fail_threshold: int
    indexer_cooldown: int
    torznab_err_ttl: int
    prefetch: bool
    prefetch_next: bool
    aiostreams_url: str
    aiostreams_fallback_url: str
    aiostreams_timeout: int
    meta_upstream: str
    meta_auto_merge_short: bool
    meta_merge_short_ids: set
    meta_no_merge_short_ids: set
    meta_episode_groups: dict
    meta_split_double_ids: dict
    jellyfin_url: str
    jellyfin_api_key: str
    jellyfin_poll_interval: int
    resolver_hosts: set
    gate_timeout: int
    archive_passwords: list
    extract_ttl: int
    failed_ttl: int
    tmdb_api: str
    hls_remux_enabled: bool
    hls_remux_timeout: int
    torbox_unsupported_hosts: set
    webdl_stall_timeout: int
    golden_cache_ttl: int
    golden_require_dual: bool
    ua: str = "webdl-bridge/1.0"
    playable: tuple = (".mkv", ".mp4", ".avi", ".m4v", ".ts", ".mov", ".wmv", ".webm")
    archive: tuple = (".rar", ".zip", ".7z", ".tar", ".tar.gz", ".tgz", ".001")

    # Direct hoster streaming settings
    direct_ua: str = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
    direct_budget_s: float = 4.0
    direct_cache_max: int = 500
    direct_cache_min_remaining_s: int = 60
    direct_embed_max_bytes: int = 512 * 1024
    voe_master_max_bytes: int = 256 * 1024
    streamtape_hosts: set = field(default_factory=lambda: {"streamtape.com"})
    streamtape_cdn_host_res: list = field(default_factory=list)
    voe_hosts: set = field(default_factory=lambda: {"voe.sx"})
    voe_alias_hosts: object = None  # None = "*" (dynamic with SSRF guard), set = pinned
    voe_cdn_host_res: list = field(default_factory=list)
    direct_hosters_raw: str = "streamtape.com,voe.sx"
    active_direct: set = field(default_factory=set)

    @property
    def state_file(self):
        return os.path.join(self.data_dir, "links.json")

    @property
    def golden_cache_file(self):
        return os.path.join(self.data_dir, "golden_cache.json")


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """Build Settings from an explicit mapping or os.environ."""
    env = os.environ if environ is None else environ
    resolve_timeout = int(env.get("RESOLVE_TIMEOUT", "300"))
    st_hosts = _env_hosts(env, "WEBDL_STREAMTAPE_HOSTS", "streamtape.com")
    st_cdn_res = _env_regexes(
        env, "WEBDL_STREAMTAPE_CDN_HOST_RES", r"^[0-9]+\.tapecontent\.net$"
    )
    voe_hosts = _env_hosts(env, "WEBDL_VOE_HOSTS", "voe.sx")
    voe_alias_env = env.get("WEBDL_VOE_ALIAS_HOSTS", "*").strip()
    voe_alias_hosts = (
        None
        if voe_alias_env == "*"
        else {h.strip().lower() for h in voe_alias_env.split(",") if h.strip()}
    )
    voe_cdn_res = _env_regexes(
        env,
        "WEBDL_VOE_CDN_HOST_RES",
        r"^usercontent-media-cdn-[a-z0-9]+\.latencywriter-uplink\.com$",
    )
    direct_raw = env.get("WEBDL_DIRECT_HOSTERS", "streamtape.com,voe.sx").strip()
    all_direct = st_hosts | voe_hosts
    if direct_raw == "*":
        active_direct = set(all_direct)
    else:
        active_direct = {
            h.strip().lower() for h in direct_raw.split(",") if h.strip()
        } & all_direct

    return Settings(
        port=int(env.get("PORT", "4700")),
        torbox_api=env["TORBOX_API"],
        jackett_url=env.get("JACKETT_URL", "http://localhost:9118").rstrip("/"),
        jackett_apikey=env["JACKETT_APIKEY"],
        indexers=[i.strip() for i in env["INDEXERS"].split(",") if i.strip()],
        public_base=env.get("PUBLIC_BASE", "http://localhost:4700").rstrip("/"),
        resolve_timeout=resolve_timeout,
        resolve_failfast=int(env.get("RESOLVE_FAILFAST", "5")),
        bg_resolve_timeout=int(
            env.get("BG_RESOLVE_TIMEOUT", str(max(resolve_timeout, 900)))
        ),
        data_dir=env.get("DATA_DIR", "/app/data"),
        scratch_dir=env.get("SCRATCH_DIR", "").strip(),
        scratch_max_bytes=int(float(env.get("SCRATCH_MAX_GB", "25")) * (1024 ** 3)),
        scratch_min_free_bytes=int(
            float(env.get("SCRATCH_MIN_FREE_GB", "50")) * (1024 ** 3)
        ),
        torznab_timeout=int(env.get("TORZNAB_TIMEOUT", "10")),
        stream_ttl=int(env.get("STREAM_TTL", "900")),
        indexer_fail_threshold=int(env.get("INDEXER_FAIL_THRESHOLD", "2")),
        indexer_cooldown=int(env.get("INDEXER_COOLDOWN", "180")),
        torznab_err_ttl=int(env.get("TORZNAB_ERR_TTL", "60")),
        prefetch=env.get("PREFETCH", "false").lower() == "true",
        prefetch_next=env.get("PREFETCH_NEXT", "true").lower() == "true",
        aiostreams_url=env.get("AIOSTREAMS_URL", "").rstrip("/"),
        aiostreams_fallback_url=env.get("AIOSTREAMS_FALLBACK_URL", "").rstrip("/"),
        aiostreams_timeout=int(env.get("AIOSTREAMS_TIMEOUT", "26")),
        meta_upstream=env.get("META_UPSTREAM", "http://localhost:4000").rstrip("/"),
        meta_auto_merge_short=env.get("META_AUTO_MERGE_SHORT", "true").lower() == "true",
        meta_merge_short_ids=_env_hosts(env, "META_MERGE_SHORT_IDS", ""),
        meta_no_merge_short_ids=_env_hosts(env, "META_NO_MERGE_SHORT_IDS", ""),
        meta_episode_groups=_env_episode_groups(env, "META_EPISODE_GROUPS"),
        meta_split_double_ids=_env_split_double_ids(env, "META_SPLIT_DOUBLE_IDS"),
        jellyfin_url=env.get("JELLYFIN_URL", "").rstrip("/"),
        jellyfin_api_key=env.get("JELLYFIN_API_KEY", "").strip(),
        jellyfin_poll_interval=int(env.get("JELLYFIN_POLL_INTERVAL", "30")),
        resolver_hosts=_env_hosts(env, "RESOLVER_HOSTS", ""),
        gate_timeout=int(env.get("GATE_TIMEOUT", "90")),
        archive_passwords=[
            p.strip() for p in env.get("ARCHIVE_PASSWORDS", "").split(",") if p.strip()
        ],
        extract_ttl=int(env.get("EXTRACT_TTL", str(30 * 86400))),
        failed_ttl=int(env.get("FAILED_TTL", "21600")),
        tmdb_api=env.get("TMDB_API", "").strip(),
        hls_remux_enabled=env.get("HLS_REMUX_ENABLED", "false").lower() == "true",
        hls_remux_timeout=int(env.get("HLS_REMUX_TIMEOUT", "180")),
        torbox_unsupported_hosts=_env_hosts(env, "TORBOX_UNSUPPORTED_HOSTS", "voe.sx"),
        webdl_stall_timeout=int(env.get("WEBDL_STALL_TIMEOUT", "180")),
        golden_cache_ttl=int(env.get("GOLDEN_CACHE_TTL", "604800")),
        golden_require_dual=env.get("GOLDEN_REQUIRE_DUAL", "false").lower() == "true",
        streamtape_hosts=st_hosts,
        streamtape_cdn_host_res=st_cdn_res,
        voe_hosts=voe_hosts,
        voe_alias_hosts=voe_alias_hosts,
        voe_cdn_host_res=voe_cdn_res,
        direct_hosters_raw=direct_raw,
        active_direct=active_direct,
    )
