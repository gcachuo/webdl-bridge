"""HTTP server and Stremio addon request handler."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import threading
import urllib.parse

from webdl_bridge.http_utils import b64d, ext_of, http_get, log

MANIFEST = {
    "id": "org.local.webdlbridge",
    "version": "1.0.0",
    "name": "WebDL Bridge",
    "description": "Jackett torznab hoster links resolved through TorBox webdl",
    "resources": ["stream"],
    "types": ["movie", "series"],
    "idPrefixes": ["tt", "tmdb:"],
    "catalogs": [],
}

_MIME = {
    ".mp4": "video/mp4",
    ".m4v": "video/mp4",
    ".mkv": "video/x-matroska",
    ".webm": "video/webm",
    ".avi": "video/x-msvideo",
    ".ts": "video/mp2t",
    ".mov": "video/quicktime",
    ".wmv": "video/x-ms-wmv",
}


def make_handler(app):
    """Build a BaseHTTPRequestHandler bound to a BridgeApp instance."""

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body, ctype="application/json", extra=None):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Access-Control-Allow-Origin", "*")
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_HEAD(self):
            self.do_GET()

        def do_GET(self):
            path = urllib.parse.urlparse(self.path).path
            if path == "/healthz":
                return self._send(200, b"ok", "text/plain")
            if path == "/manifest.json":
                return self._send(200, json.dumps(MANIFEST).encode())

            m_meta = re.match(
                r"^(?:/stremio/[^/]+/[^/]+)?/meta/series/([^/]+)\.json$", path
            )
            if m_meta:
                req_id = urllib.parse.unquote(m_meta.group(1)).removesuffix(".json")
                upstream_url = f"{app.settings.meta_upstream}{self.path}"
                try:
                    raw = http_get(upstream_url, timeout=15)
                    return self._send(200, app.meta.sanitize_series_meta_bytes(raw, req_id))
                except Exception as e:
                    log(f"meta sanitize upstream error: {e}")
                    return self._send(502, b'{"meta":null}')

            m = re.match(r"^/stream/(movie|series)/([^/]+)\.json$", path)
            if m:
                try:
                    streams = app.resolver.streams_for(
                        m.group(1), urllib.parse.unquote(m.group(2))
                    )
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
                ctx = app.resolver.reconcile_ep_ctx(ctx, req_id)
                if app.resolver.is_failed(link):
                    log(f"fast-skip failed link {link[:80]}")
                    (kind, target) = (None, "permanently failed")
                else:
                    log(f"resolve {link[:80]}")
                    (kind, target) = app.resolver.resolve_async(link, ctx or None) or (
                        None,
                        "error",
                    )
                if kind == "redirect":
                    with app.state.lock:
                        app.state.active_req_ids.pop(req_id, None)
                    app.resolver.prefetch_next_episode(req_id)
                    hls = app.direct.fetch_hls_rewritten(target)
                    if (
                        hls is None
                        and app.direct.input_host(link)
                        and urllib.parse.urlparse(target).path.lower().endswith(".m3u8")
                    ):
                        with app.state.lock:
                            app.state.direct_cache.pop(link, None)
                        fresh = app.direct.try_direct(link)
                        if fresh and fresh != target:
                            target = fresh
                            hls = app.direct.fetch_hls_rewritten(target)
                    if hls is not None:
                        return self._send(200, hls, "application/vnd.apple.mpegurl")
                    return self._send(302, b"", "text/plain", {"Location": target})
                if kind == "file":
                    with app.state.lock:
                        app.state.active_req_ids.pop(req_id, None)
                    app.resolver.prefetch_next_episode(req_id)
                    web_id, fn, fpath, size = target
                    return self._serve_file(web_id, fpath, fn, size)
                if isinstance(target, str) and target.startswith("downloading:"):
                    if req_id:
                        with app.state.lock:
                            app.state.active_req_ids[req_id] = link
                    ua = (self.headers.get("User-Agent") or "").lower()
                    is_probe = "lavf" in ua or "ffprobe" in ua or "ffmpeg" in ua
                    ph = app.resolver.render_placeholder(
                        link, target.split(":", 1)[1], is_probe=is_probe
                    )
                    if ph:
                        return self._serve_placeholder(ph)
                    return self._send(
                        503,
                        target.encode(),
                        "text/plain",
                        {"Retry-After": "10", "Cache-Control": "no-store"},
                    )
                fb_kind, fb_target = app.resolver.resolve_fallback(link, ctx or None, req_id)
                if fb_kind == "redirect":
                    with app.state.lock:
                        app.state.active_req_ids.pop(req_id, None)
                    return self._send(302, b"", "text/plain", {"Location": fb_target})
                if fb_kind == "file":
                    with app.state.lock:
                        app.state.active_req_ids.pop(req_id, None)
                    web_id, fn, fpath, size = fb_target
                    return self._serve_file(web_id, fpath, fn, size)
                if isinstance(fb_target, str) and fb_target.startswith("downloading:"):
                    ua = (self.headers.get("User-Agent") or "").lower()
                    is_probe = "lavf" in ua or "ffprobe" in ua or "ffmpeg" in ua
                    ph = app.resolver.render_placeholder(
                        link, fb_target.split(":", 1)[1], is_probe=is_probe
                    )
                    if ph:
                        return self._serve_placeholder(ph)
                with app.state.lock:
                    app.state.active_req_ids.pop(req_id, None)
                return self._send(502, f"resolve failed: {target}".encode(), "text/plain")

            m = re.match(r"^/f/(\d+)/(.+)$", path)
            if m:
                web_id = m.group(1)
                fn = urllib.parse.unquote(m.group(2))
                fpath = os.path.join(app.torbox.extract_dir(web_id), fn)
                if not os.path.isfile(fpath):
                    return self._send(404, b"not found", "text/plain")
                return self._serve_file(web_id, fpath, fn, os.path.getsize(fpath))

            return self._send(404, b"not found", "text/plain")

        def _serve_placeholder(self, ph_path):
            size = os.path.getsize(ph_path)
            rng = self.headers.get("Range")
            start, end = 0, size - 1
            status = 200
            if rng:
                rm = re.match(r"bytes=(\d*)-(\d*)", rng)
                if rm:
                    s_str, e_str = rm.groups()
                    if s_str:
                        start = int(s_str)
                        end = int(e_str) if e_str else size - 1
                    elif e_str:
                        start = max(0, size - int(e_str))
                        end = size - 1
                    if start >= size:
                        return self._send(
                            416, b"", "text/plain", {"Content-Range": f"bytes */{size}"}
                        )
                    end = min(end, size - 1)
                    status = 206
            length = end - start + 1
            self.send_response(status)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(length))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Access-Control-Allow-Origin", "*")
            if status == 206:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            if self.command == "HEAD":
                return
            with open(ph_path, "rb") as f:
                f.seek(start)
                left = length
                while left > 0:
                    chunk = f.read(min(262144, left))
                    if not chunk:
                        break
                    try:
                        self.wfile.write(chunk)
                    except (BrokenPipeError, ConnectionResetError):
                        break
                    left -= len(chunk)

        def _serve_file(self, web_id, fpath, fn, size):
            ctype = _MIME.get(ext_of(fn), "application/octet-stream")
            rng = self.headers.get("Range")
            start, end = 0, size - 1
            status = 200
            if rng:
                rm = re.match(r"bytes=(\d*)-(\d*)", rng)
                if rm:
                    s_str, e_str = rm.groups()
                    if s_str:
                        start = int(s_str)
                        end = int(e_str) if e_str else size - 1
                    elif e_str:
                        start = max(0, size - int(e_str))
                        end = size - 1
                    if start >= size:
                        return self._send(
                            416, b"", "text/plain", {"Content-Range": f"bytes */{size}"}
                        )
                    end = min(end, size - 1)
                    status = 206
            length = end - start + 1
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(length))
            self.send_header("Access-Control-Allow-Origin", "*")
            if status == 206:
                self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
            self.end_headers()
            if self.command == "HEAD":
                return
            with open(fpath, "rb") as f:
                f.seek(start)
                left = length
                while left > 0:
                    chunk = f.read(min(1024 * 1024, left))
                    if not chunk:
                        break
                    try:
                        self.wfile.write(chunk)
                    except (BrokenPipeError, ConnectionResetError):
                        break
                    left -= len(chunk)

    return Handler


def run_server(app):
    """Initialize state, background threads, and start ThreadingHTTPServer."""
    app.state.load_links()
    app.state.load_golden_cache()
    app.torbox.cleanup_scratch()
    threading.Thread(target=app.torbox.janitor, daemon=True).start()
    if app.settings.jellyfin_url and app.settings.jellyfin_api_key:
        threading.Thread(target=app.resolver.jellyfin_playback_watcher, daemon=True).start()
        log(
            f"jellyfin playback watcher active ({app.settings.jellyfin_url}, "
            f"poll={app.settings.jellyfin_poll_interval}s)"
        )
    log(
        f"webdl-bridge on :{app.settings.port} indexers={app.settings.indexers} "
        f"prefetch={app.settings.prefetch} prefetch_next={app.settings.prefetch_next} "
        f"scratch={bool(app.settings.scratch_dir)}"
    )
    ThreadingHTTPServer(("0.0.0.0", app.settings.port), make_handler(app)).serve_forever()
