"""Declarative registry and orchestrator for direct hoster extractors."""

import socket
import time

from webdl_bridge.direct.streamtape import ST_PATH_RE, extract_streamtape
from webdl_bridge.direct.voe import VOE_PATH_RE, extract_voe, fetch_hls_rewritten
from webdl_bridge.http_utils import bad_url_chars, http_get_bounded, log, parse_https_url


class DirectResolver:
    """Resolves direct-playable hoster embeds with in-memory signed URL caching."""

    def __init__(
        self,
        settings,
        state,
        *,
        http_get_bounded_fn=http_get_bounded,
        clock=time,
        dns_resolver=socket.getaddrinfo,
        log_fn=log,
    ):
        self.settings = settings
        self.state = state
        self.http_get_bounded = http_get_bounded_fn
        self.clock = clock
        self.dns_resolver = dns_resolver
        self.log = log_fn

        self.families = {
            "streamtape": {
                "hosts": settings.streamtape_hosts,
                "path_re": ST_PATH_RE,
                "strict_url": False,
                "extract": self.extract_streamtape,
            },
            "voe": {
                "hosts": settings.voe_hosts,
                "path_re": VOE_PATH_RE,
                "strict_url": True,
                "extract": self.extract_voe,
            },
        }
        self.extractors = {
            h: spec["extract"] for spec in self.families.values() for h in spec["hosts"]
        }
        self.host_spec = {
            h: spec for spec in self.families.values() for h in spec["hosts"]
        }
        self.host_family = {
            h: name
            for name, spec in self.families.items()
            for h in spec["hosts"]
        }

    def input_host(self, link):
        """Active host for direct streaming if input URL is valid; otherwise None."""
        u = parse_https_url(link, allow_query=True, check_bad_chars=False)
        if u is None:
            return None
        host = (u.hostname or "").lower()
        if host not in self.settings.active_direct:
            return None
        spec = self.host_spec.get(host)
        if spec is None or not spec["path_re"].match(u.path):
            return None
        if spec["strict_url"] and (bad_url_chars(link) or u.query):
            return None
        return host

    def extract_streamtape(self, link, deadline):
        return extract_streamtape(
            link,
            deadline,
            self.settings,
            input_host_fn=self.input_host,
            host_family=self.host_family,
            http_get_fn=self.http_get_bounded,
            clock=self.clock,
        )

    def extract_voe(self, link, deadline):
        return extract_voe(
            link,
            deadline,
            self.settings,
            http_get_fn=self.http_get_bounded,
            clock=self.clock,
            dns_resolver=self.dns_resolver,
            log_fn=self.log,
        )

    def try_direct(self, link):
        """Signed hoster URL for direct streaming, or None (fallback to TorBox)."""
        host = self.input_host(link)
        if host is None:
            return None
        t0 = self.clock.monotonic()
        deadline = t0 + self.settings.direct_budget_s
        try:
            with self.state.lock:
                ent = self.state.direct_cache.get(link)
            if (
                ent
                and ent["valid_until"]
                > self.clock.time() + self.settings.direct_cache_min_remaining_s
            ):
                self.log(
                    f"direct resolve host={host} result=cache-hit "
                    f"elapsed_ms={int((self.clock.monotonic() - t0) * 1000)}"
                )
                return ent["url"]
            res = self.extractors[host](link, deadline)
            if not res:
                self.log(
                    f"direct resolve host={host} result=miss "
                    f"elapsed_ms={int((self.clock.monotonic() - t0) * 1000)}"
                )
                return None
            url, expires = res
            if expires is not None:
                with self.state.lock:
                    self.state.direct_cache[link] = {
                        "url": url,
                        "valid_until": min(expires - 300, self.clock.time() + 600),
                    }
                    if len(self.state.direct_cache) > self.settings.direct_cache_max:
                        now = self.clock.time()
                        for k in [
                            k
                            for k, v in self.state.direct_cache.items()
                            if v["valid_until"] <= now
                        ]:
                            self.state.direct_cache.pop(k, None)
                        if len(self.state.direct_cache) > self.settings.direct_cache_max:
                            k = min(
                                self.state.direct_cache,
                                key=lambda kk: self.state.direct_cache[kk]["valid_until"],
                            )
                            self.state.direct_cache.pop(k, None)
            self.log(
                f"direct resolve host={host} result=ok "
                f"elapsed_ms={int((self.clock.monotonic() - t0) * 1000)}"
            )
            return url
        except Exception as e:
            self.log(
                f"direct resolve host={host} result=miss "
                f"elapsed_ms={int((self.clock.monotonic() - t0) * 1000)} err={type(e).__name__}"
            )
            return None

    def fetch_hls_rewritten(self, url, max_bytes=None, timeout=10):
        return fetch_hls_rewritten(
            url,
            max_bytes=max_bytes or self.settings.voe_master_max_bytes,
            timeout=timeout,
            http_get_fn=self.http_get_bounded,
        )
