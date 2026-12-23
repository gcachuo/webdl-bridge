"""Mutable runtime state, caches, thread pools, and links.json persistence."""

import concurrent.futures
import json
import os
import threading

from webdl_bridge.http_utils import log


class BridgeState:
    """Encapsulates all in-memory caches, locks, pools, and links.json state."""

    def __init__(self, settings, *, log_fn=log):
        self.settings = settings
        self.log = log_fn
        self.lock = threading.Lock()

        self.links = {}             # link -> {"web_id": int, "file": name}
        self.jobs = {}              # link -> threading.Event
        self.extract_locks = {}     # web_id -> threading.Lock
        self.stream_cache = {}      # req_id -> (ts, streams)
        self.golden_cache = {}      # "type:req_id" -> {"ts": float, "stream": dict}
        self.failed = {}            # link -> ts of permanent resolve failure
        self.meta_cache = {}        # (media_type, ext_id) -> (ts, meta)
        self.caps_cache = {}        # indexer -> (ts, {"tv_available": bool, "supports_ep": bool})
        self.torznab_cache = {}     # cache_key -> (ts, items, is_err)
        self.indexer_health = {}    # indexer -> {"fails": int, "cooldown_until": float}
        self.season_meta_cache = {} # (tmdb_id, season) -> (ts, episodes)
        self.prefetched_next = {}   # next_id -> ts
        self.progress = {}          # link -> {"phase": str, "pct": int | None, "ts": float}
        self.ph_cache = {}          # (link, is_probe) -> (ts, bucket_key, path)
        self.active_req_ids = {}    # req_id -> link
        self.cm_videos_cache = {}   # imdb_id -> (ts, {season: [video, ...]})
        self.ep_group_cache = {}    # (group_id, chunk_size, id_base) -> (ts, {season: [video, ...]})
        self.direct_cache = {}      # link -> {"url": str, "valid_until": float}
        self.hosters = {"ts": 0, "domains": set()}

        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=16)
        self.bg_pool = concurrent.futures.ThreadPoolExecutor(max_workers=8)
        self.prefetch_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)

    def load_links(self):
        state_file = self.settings.state_file
        if os.path.exists(state_file):
            try:
                with open(state_file) as f:
                    self.links = json.load(f)
            except Exception as e:
                self.log(f"load_links error: {e}")

    def save_links(self):
        os.makedirs(self.settings.data_dir, exist_ok=True)
        state_file = self.settings.state_file
        tmp = state_file + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.links, f, indent=2)
        os.replace(tmp, state_file)

    def load_golden_cache(self):
        cache_file = self.settings.golden_cache_file
        if os.path.exists(cache_file):
            try:
                with open(cache_file) as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    self.golden_cache = data
                else:
                    self.log("load_golden_cache error: root is not a dict")
            except Exception as e:
                self.log(f"load_golden_cache error: {e}")

    def save_golden_cache(self):
        os.makedirs(self.settings.data_dir, exist_ok=True)
        cache_file = self.settings.golden_cache_file
        tmp = cache_file + ".tmp"
        with open(tmp, "w") as f:
            json.dump(dict(self.golden_cache), f, indent=2)
        os.replace(tmp, cache_file)

    def shutdown(self, wait=True):
        self.pool.shutdown(wait=wait)
        self.bg_pool.shutdown(wait=wait)
        self.prefetch_pool.shutdown(wait=wait)
