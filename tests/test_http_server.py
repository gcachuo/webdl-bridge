import os
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from types import SimpleNamespace
from unittest import mock

from webdl_bridge.http_server import make_handler
from webdl_bridge.http_utils import b64e


class TestHttpServerDownloading(unittest.TestCase):
    def _start_server(self, app):
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        return httpd.server_address[1]

    def _make_app(self, resolve_res, fallback_res=(None, None), ph_path=None):
        resolver = SimpleNamespace(
            is_failed=lambda _link: False,
            reconcile_ep_ctx=lambda ctx, _rid: ctx,
            resolve_async=lambda _link, _ctx: resolve_res,
            resolve_fallback=lambda _link, _ctx, _rid: fallback_res,
            render_placeholder=mock.Mock(return_value=ph_path),
            prefetch_next_episode=lambda _rid: None,
        )
        state = SimpleNamespace(
            lock=threading.Lock(),
            active_req_ids={},
            direct_cache={},
        )
        return SimpleNamespace(
            resolver=resolver,
            state=state,
            direct=SimpleNamespace(),
            torbox=SimpleNamespace(),
            settings=SimpleNamespace(),
        )

    def _get(self, port, token, user_agent):
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/r/{token}",
            headers={"User-Agent": user_agent},
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()

    def test_lavf_and_ffprobe_get_503_without_placeholder(self):
        tok = b64e("https://mediafire.com/file/x|tt1:1:2|tt1:1:2")
        for ua in ("Lavf/60.16.100", "ffprobe/7.0"):
            app = self._make_app((None, "downloading:Preparando..."))
            port = self._start_server(app)
            status, headers, _body = self._get(port, tok, ua)
            self.assertEqual(status, 503, ua)
            self.assertEqual(headers.get("Retry-After"), "10", ua)
            self.assertEqual(headers.get("Cache-Control"), "no-store", ua)
            app.resolver.render_placeholder.assert_not_called()

    def test_browser_player_still_receives_placeholder(self):
        tok = b64e("https://mediafire.com/file/x|tt1:1:2|tt1:1:2")
        with tempfile.NamedTemporaryFile(suffix=".mp4", delete=False) as tf:
            tf.write(b"fake-mp4-data")
            ph_path = tf.name
        self.addCleanup(lambda: os.path.exists(ph_path) and os.unlink(ph_path))

        app = self._make_app((None, "downloading:Preparando..."), ph_path=ph_path)
        port = self._start_server(app)
        status, headers, body = self._get(port, tok, "Mozilla/5.0 (Web0S; Linux/SmartTV)")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Cache-Control"), "no-store")
        self.assertEqual(body, b"fake-mp4-data")
        app.resolver.render_placeholder.assert_called_once_with(
            "https://mediafire.com/file/x", "Preparando...", is_probe=False
        )

    def test_fallback_downloading_also_returns_503_for_probe(self):
        tok = b64e("https://voe.sx/e/dead|tt1:1:2|tt1:1:2")
        app = self._make_app(
            (None, "error"),
            fallback_res=(None, "downloading:Preparando fallback..."),
        )
        port = self._start_server(app)
        status, headers, _body = self._get(port, tok, "Lavf/60.16.100")
        self.assertEqual(status, 503)
        self.assertEqual(headers.get("Retry-After"), "10")
        self.assertEqual(headers.get("Cache-Control"), "no-store")
        app.resolver.render_placeholder.assert_not_called()


if __name__ == "__main__":
    unittest.main()
