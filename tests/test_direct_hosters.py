"""Suite aislada (sin red) para el streaming directo de hosters en webdl-bridge.
Importa el server.py real con env ficticio y red mockeada en urllib.request.build_opener.
Cubre la cadena real: embed 200 -> get_video 302 -> CDN tapecontent.net 206."""
import email.message
import importlib.util
import io
import os
import sys
import tempfile
import time
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from webdl_bridge.app import BridgeApp
from webdl_bridge.direct.streamtape import streamtape_cdn_allowed
from webdl_bridge.http_server import MANIFEST
from webdl_bridge.torznab import build_stream_filename
import unittest
import urllib.error
import urllib.parse
import shutil
from unittest import mock

sys.dont_write_bytecode = True

spec = importlib.util.spec_from_file_location("wdlbridge", SERVER_PATH)
srv = importlib.util.module_from_spec(spec)
with mock.patch.dict(os.environ, {"TORBOX_API": "test", "JACKETT_APIKEY": "test", "INDEXERS": "test"}):
    spec.loader.exec_module(srv)

EMBED_ID = "y06AAQYKDGT1Qyq"
EMBED_URL = f"https://streamtape.com/e/{EMBED_ID}"
FUTURE_EXP = 9999999999
EXPECTED_URL = ("https://streamtape.com/get_video?id=y06AAQYKDGT1Qyq"
                f"&expires={FUTURE_EXP}&ip=F0qTKRSNEI9XKxR&token=dPGPL8fnfslN")
CDN_URL = ("https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq"
           "/a1b2c3d4e5f6/Garfield.S01E01.A.Catmas.Carol.1080p.mkv.mp4")
CDN_HEADERS = {"Content-Type": "video/mp4",
               "Content-Range": "bytes 0-1023/334561280"}
MP4_BODY = b"\x00\x00\x00\x18ftypisom" + b"\x00" * (1024 - 12)


def embed_html(robotlink_stmt):
    return ("<html><body><div id=\"robotlink\" style=\"display:none;\">"
            "/streamtape.com/get_video?id=decoy&expires=1&token=x</div>"
            f"<script>{robotlink_stmt}</script></body></html>").encode()


VALID_STMT = ("document.getElementById('robotlink').innerHTML = "
              "'//streamtape.com/get_video?id=y0'+ "
              "('xcd6AAQYKDGT1Qyq&expires=9999999999&ip=F0qTKRSNEI9XKxR"
              "&token=dPGPL8fnfslN').substring(2).substring(1);")


class FakeResp:
    """Respuesta con cursor real: read(n) consume y registra cada llamada."""

    def __init__(self, status, body=b"", headers=None):
        self.status = status
        self._body = body
        self._pos = 0
        self.headers = dict(headers or {})
        self.reads = []
        self.closed = False

    def read(self, n=-1):
        self.reads.append(n)
        if n is None or n < 0:
            n = len(self._body) - self._pos
        data = self._body[self._pos:self._pos + n]
        self._pos += len(data)
        return data

    def close(self):
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()
        return False


class FakeOpener:
    """Devuelve una copia fresca del FakeResp en cada open (cursor reiniciado)."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []
        self.resps = []

    def open(self, req, timeout=None):
        url = req.full_url
        self.calls.append((url, dict(req.headers), timeout))
        r = self.routes[url]
        if callable(r):
            r = r(req)
        if isinstance(r, Exception):
            raise r
        resp = FakeResp(r.status, r._body, r.headers)
        self.resps.append((url, resp))
        return resp

    def resp(self, url):
        for u, r in reversed(self.resps):
            if u == url:
                return r
        return None

    def urls(self):
        return [c[0] for c in self.calls]


def http_error(url, code, headers=None):
    m = email.message.Message()
    for k, v in (headers or {}).items():
        m[k] = v
    return urllib.error.HTTPError(url, code, "err", m, io.BytesIO(b""))


def cdn_206(body=MP4_BODY, headers=None):
    return FakeResp(206, body, dict(CDN_HEADERS) if headers is None else headers)


def gv_302(location=CDN_URL):
    return FakeResp(302, headers={"Location": location})


def routes_with(embed_body=None, get_video=None, cdn=None):
    return {
        EMBED_URL: FakeResp(200, embed_body if embed_body is not None
                            else embed_html(VALID_STMT)),
        EXPECTED_URL: get_video if get_video is not None else gv_302(),
        CDN_URL: cdn if cdn is not None else cdn_206(),
    }


GOOD_ROUTES = routes_with()


class DirectTestBase(unittest.TestCase):
    def setUp(self):
        self.app = BridgeApp.from_env({"TORBOX_API": "test", "JACKETT_APIKEY": "test", "INDEXERS": "test"})
        self.addCleanup(self.app.shutdown)
        self._save_p = mock.patch.object(self.app.state, "save_links")
        self._save_p.start()
        self.addCleanup(self._save_p.stop)

    def fake_net(self, routes):
        opener = FakeOpener(routes)
        p = mock.patch("urllib.request.build_opener", lambda *a, **k: opener)
        p.start()
        self.addCleanup(p.stop)
        return opener

    def clock_patch(self, values):
        ft = mock.Mock(wraps=time)
        ft.monotonic = mock.Mock(side_effect=list(values))
        p = mock.patch.object(self.app.direct, "clock", ft)
        p.start()
        self.addCleanup(p.stop)


class TestExtractor(DirectTestBase):
    def test_cdn_chain_ok(self):
        op = self.fake_net(GOOD_ROUTES)
        url, exp = self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4)
        self.assertEqual(url, EXPECTED_URL)
        self.assertEqual(exp, FUTURE_EXP)
        self.assertEqual(op.urls(), [EMBED_URL, EXPECTED_URL, CDN_URL])
        embed_r = op.resp(EMBED_URL)
        gv_r = op.resp(EXPECTED_URL)
        cdn_r = op.resp(CDN_URL)
        self.assertEqual(embed_r.reads, [self.app.settings.direct_embed_max_bytes + 1])
        self.assertTrue(embed_r.closed)
        self.assertEqual(gv_r.reads, [])
        self.assertTrue(gv_r.closed)
        self.assertEqual(cdn_r.reads, [1024])
        self.assertTrue(cdn_r.closed)

    def test_get_video_direct_206(self):
        op = self.fake_net(routes_with(get_video=cdn_206()))
        url, exp = self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4)
        self.assertEqual((url, exp), (EXPECTED_URL, FUTURE_EXP))
        self.assertEqual(op.urls(), [EMBED_URL, EXPECTED_URL])
        self.assertIsNone(op.resp(CDN_URL))

    def test_double_quotes_and_empty_concat(self):
        stmt = ('document.getElementById("robotlink").innerHTML = '
                '"//streamtape.com/get_video?id=y0" + \'\'+'
                " ('XX6AAQYKDGT1Qyq&expires=9999999999&ip=F0qTKRSNEI9XKxR"
                "&token=dPGPL8fnfslN').substring(2);")
        op = self.fake_net(routes_with(embed_body=embed_html(stmt)))
        url, exp = self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4)
        self.assertEqual((url, exp), (EXPECTED_URL, FUTURE_EXP))
        self.assertEqual(len(op.calls), 3)

    def test_no_match_returns_none(self):
        op = self.fake_net({EMBED_URL: FakeResp(200, b"<html>no robotlink</html>")})
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 1)

    def test_embed_http_error(self):
        op = self.fake_net({EMBED_URL: http_error(EMBED_URL, 404)})
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 1)

    def test_http_error_closed(self):
        err = http_error(EXPECTED_URL, 416)
        routes = routes_with(get_video=err)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertTrue(err.fp.closed)

    def test_embed_non_200_status(self):
        op = self.fake_net({EMBED_URL: FakeResp(500, b"err")})
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(op.resp(EMBED_URL).reads, [])

    def test_embed_too_large(self):
        big = embed_html(VALID_STMT) + b"x" * (self.app.settings.direct_embed_max_bytes + 1)
        op = self.fake_net({EMBED_URL: FakeResp(200, big)})
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(op.resp(EMBED_URL).reads,
                         [self.app.settings.direct_embed_max_bytes + 1])

    def test_embed_redirect_rejected(self):
        op = self.fake_net({EMBED_URL: http_error(EMBED_URL, 302)})
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 1)

    def test_get_video_non_206_rejected(self):
        for label, gv in (
            ("200", FakeResp(200, MP4_BODY, {"Content-Type": "video/mp4"})),
            ("416", http_error(EXPECTED_URL, 416)),
            ("301", http_error(EXPECTED_URL, 301, {"Location": CDN_URL})),
            ("307", http_error(EXPECTED_URL, 307, {"Location": CDN_URL})),
        ):
            with self.subTest(label=label):
                op = self.fake_net(routes_with(get_video=gv))
                self.assertIsNone(
                    self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
                self.assertEqual(op.urls(), [EMBED_URL, EXPECTED_URL])
                r = op.resp(EXPECTED_URL)
                if r is not None:
                    self.assertEqual(r.reads, [])

    def test_cdn_redirect_rejected_variants(self):
        bad_locations = [
            "http://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/h/f.mp4",
            "https://861137930.tapecontent.net:8443/radosgw/y06AAQYKDGT1Qyq/h/f.mp4",
            "https://user:pw@861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/h/f.mp4",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/h/f.mp4#frag",
            "https://861137930.tapecontent.net/",
            "https://evil.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/h/f.mp4",
            "https://861137930.tapecontent.net.evil.com/radosgw/y06AAQYKDGT1Qyq/h/f.mp4",
            "https://1.2.3.4/radosgw/y06AAQYKDGT1Qyq/h/f.mp4",
            "https://861137930.tapecontent.net/radosgw/WRONGID000000000/h/f.mp4",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/../x",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/%2e%2e/x",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/a%2fb",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/a%5cb",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/a%20b.mp4",
            "https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq/a b.mp4",
            "/radosgw/y06AAQYKDGT1Qyq/h/f.mp4",
            "",
        ]
        for loc in bad_locations:
            with self.subTest(loc=loc):
                routes = routes_with()
                routes[EXPECTED_URL] = FakeResp(302, headers={"Location": loc})
                op = self.fake_net(routes)
                self.assertIsNone(
                    self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
                self.assertEqual(op.urls(), [EMBED_URL, EXPECTED_URL])

    def test_get_video_302_without_location_rejected(self):
        routes = routes_with(get_video=FakeResp(302))
        op = self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(op.urls(), [EMBED_URL, EXPECTED_URL])

    def test_cdn_second_redirect_rejected(self):
        routes = routes_with(cdn=FakeResp(302, headers={"Location": CDN_URL}))
        op = self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 3)

    def test_cdn_non_206_rejected(self):
        for label, cdn in (
            ("200", FakeResp(200, MP4_BODY, {"Content-Type": "video/mp4"})),
            ("416", http_error(CDN_URL, 416)),
            ("404", http_error(CDN_URL, 404)),
        ):
            with self.subTest(label=label):
                op = self.fake_net(routes_with(cdn=cdn))
                self.assertIsNone(
                    self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
                self.assertEqual(len(op.calls), 3)
                r = op.resp(CDN_URL)
                if r is not None:
                    self.assertEqual(r.reads, [])

    def test_cdn_wrong_magic(self):
        bad = b"\x00\x00\x00\x18XXXXisom" + b"\x00" * (1024 - 12)
        op = self.fake_net(routes_with(cdn=cdn_206(bad)))
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(op.resp(CDN_URL).reads, [1024])

    def test_cdn_short_body(self):
        op = self.fake_net(routes_with(cdn=cdn_206(MP4_BODY[:500])))
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(op.resp(CDN_URL).reads, [1024])

    def test_cdn_content_range_strict(self):
        cases = [
            {"Content-Type": "video/mp4"},
            {"Content-Type": "video/mp4", "Content-Range": "bytes 0-1023/100"},
            {"Content-Type": "video/mp4", "Content-Range": "bytes 0-1023/*"},
            {"Content-Type": "video/mp4", "Content-Range": "items 0-1023/100"},
            {"Content-Type": "video/mp4", "Content-Range": "bytes 1-1024/334561280"},
            {"Content-Type": "text/html",
             "Content-Range": "bytes 0-1023/334561280"},
        ]
        for hdrs in cases:
            with self.subTest(hdrs=hdrs):
                op = self.fake_net(routes_with(cdn=cdn_206(headers=hdrs)))
                self.assertIsNone(
                    self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))

    def test_cdn_content_range_valid_total_1024(self):
        hdrs = {"Content-Type": "video/mp4",
                "Content-Range": "bytes 0-1023/1024"}
        op = self.fake_net(routes_with(cdn=cdn_206(headers=hdrs)))
        url, _ = self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4)
        self.assertEqual(url, EXPECTED_URL)

    def test_headers_preserved_on_video_requests(self):
        op = self.fake_net(GOOD_ROUTES)
        self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4)
        for url in (EXPECTED_URL, CDN_URL):
            hdrs = next(h for u, h, _t in op.calls if u == url)
            self.assertEqual(hdrs.get("Range"), "bytes=0-1023")
            self.assertTrue(any(k.lower() == "user-agent" and self.app.settings.direct_ua in v
                                for k, v in hdrs.items()))

    def test_expired_token(self):
        stmt = VALID_STMT.replace("expires=9999999999", "expires=1000000000")
        op = self.fake_net(routes_with(embed_body=embed_html(stmt)))
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 1)

    def test_external_host_rejected(self):
        stmt = VALID_STMT.replace("//streamtape.com/get_video", "//evil.example/get_video")
        op = self.fake_net(routes_with(embed_body=embed_html(stmt)))
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 1)

    def test_port_rejected(self):
        stmt = VALID_STMT.replace("//streamtape.com/get_video", "//streamtape.com:8443/get_video")
        op = self.fake_net(routes_with(embed_body=embed_html(stmt)))
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 1)

    def test_userinfo_rejected(self):
        stmt = VALID_STMT.replace("//streamtape.com/get_video", "//user:pw@streamtape.com/get_video")
        op = self.fake_net(routes_with(embed_body=embed_html(stmt)))
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() + 4))
        self.assertEqual(len(op.calls), 1)

    def test_deadline_no_io(self):
        op = self.fake_net(GOOD_ROUTES)
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, time.monotonic() - 1))
        self.assertEqual(op.calls, [])

    def test_deadline_after_embed_no_video_io(self):
        op = self.fake_net(GOOD_ROUTES)
        self.clock_patch([0, 10])
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, 4.0))
        self.assertEqual(op.urls(), [EMBED_URL])

    def test_deadline_after_redirect_no_cdn_io(self):
        op = self.fake_net(GOOD_ROUTES)
        self.clock_patch([0, 1, 10])
        self.assertIsNone(self.app.direct.extract_streamtape(EMBED_URL, 4.0))
        self.assertEqual(op.urls(), [EMBED_URL, EXPECTED_URL])

    def test_bad_input_link(self):
        op = self.fake_net(GOOD_ROUTES)
        for link in (
            "https://streamtape.com.evil.com/e/x",
            "http://streamtape.com/e/x",
            "https://streamtape.com/other/x",
            "https://streamtape.com/e/x/extra",
            "https://user:pw@streamtape.com/e/x",
            "https://streamtape.com:8443/e/x",
            "https://streamtape.com/e/x#frag",
            "",
            None,
        ):
            with self.subTest(link=link):
                self.assertIsNone(
                    self.app.direct.extract_streamtape(link, time.monotonic() + 4))
        self.assertEqual(op.calls, [])


class TestCdnAllowed(DirectTestBase):
    def test_allowed_variants(self):
        base = "/radosgw/y06AAQYKDGT1Qyq/h1/f1/f2/file.name.mp4"
        for url in (
            f"https://861137930.tapecontent.net{base}",
            f"https://861137930.tapecontent.net:443{base}",
            f"https://42.tapecontent.net{base}?sig=abc",
        ):
            with self.subTest(url=url):
                self.assertTrue(streamtape_cdn_allowed(url, EMBED_ID, self.app.settings.streamtape_cdn_host_res))

    def test_rejected_variants(self):
        for url in (
            "http://861137930.tapecontent.net/radoswg/x",
            "https://861137930.tapecontent.net:8443/radoswg/x",
            "https://u:p@861137930.tapecontent.net/radoswg/x",
            "https://861137930.tapecontent.net/radoswg/x#f",
            "https://861137930.tapecontent.net/",
            "https://tapecontent.net/radoswg/x",
            "https://evil.tapecontent.net/radoswg/x",
            "https://861137930.tapecontent.net.evil.com/radoswg/x",
            "https://127.0.0.1/radoswg/x",
            "/radoswg/x",
            "",
            None,
        ):
            with self.subTest(url=url):
                self.assertFalse(streamtape_cdn_allowed(url, EMBED_ID, self.app.settings.streamtape_cdn_host_res))

    def test_path_rules(self):
        p = "/radosgw/y06AAQYKDGT1Qyq"
        cases = {
            f"https://861137930.tapecontent.net{p}": False,
            f"https://861137930.tapecontent.net{p}/": False,
            f"https://861137930.tapecontent.net{p}/h/f.mp4": True,
            f"https://861137930.tapecontent.net{p}/../x": False,
            f"https://861137930.tapecontent.net{p}/./x": False,
            f"https://861137930.tapecontent.net{p}/%2e%2e/x": False,
            f"https://861137930.tapecontent.net{p}/a%2fb": False,
            f"https://861137930.tapecontent.net{p}/a%20b": False,
            f"https://861137930.tapecontent.net{p}/a b": False,
            f"https://861137930.tapecontent.net/radoswg/OTHERID/h/f.mp4": False,
        }
        for url, want in cases.items():
            with self.subTest(url=url):
                self.assertEqual(streamtape_cdn_allowed(url, EMBED_ID, self.app.settings.streamtape_cdn_host_res), want)


class TestTryDirect(DirectTestBase):
    def test_cache_hit_no_net(self):
        self.app.state.direct_cache[EMBED_URL] = {"url": EXPECTED_URL,
                                        "valid_until": time.time() + 300}
        op = self.fake_net({})
        self.assertEqual(self.app.direct.try_direct(EMBED_URL), EXPECTED_URL)
        self.assertEqual(op.calls, [])

    def test_cache_expired_resolves(self):
        self.app.state.direct_cache[EMBED_URL] = {"url": "https://streamtape.com/get_video?id=old",
                                        "valid_until": time.time() + 30}
        self.fake_net(GOOD_ROUTES)
        self.assertEqual(self.app.direct.try_direct(EMBED_URL), EXPECTED_URL)

    def test_disabled_host_ignores_cache(self):
        self.app.settings.active_direct = set()
        self.app.state.direct_cache[EMBED_URL] = {"url": EXPECTED_URL,
                                        "valid_until": time.time() + 300}
        op = self.fake_net({})
        self.assertIsNone(self.app.direct.try_direct(EMBED_URL))
        self.assertEqual(op.calls, [])

    def test_inactive_host_no_io(self):
        op = self.fake_net({})
        self.assertIsNone(self.app.direct.try_direct("https://mega.nz/file/abc123"))
        self.assertEqual(op.calls, [])

    def test_invalid_input_no_io(self):
        op = self.fake_net({})
        for link in ("http://streamtape.com/e/x",
                     "https://streamtape.com/e/x/extra",
                     "https://user:pw@streamtape.com/e/x",
                     "https://streamtape.com:8443/e/x"):
            with self.subTest(link=link):
                self.assertIsNone(self.app.direct.try_direct(link))
        self.assertEqual(op.calls, [])

    def test_cache_eviction(self):
        old = mock.patch.object(self.app.settings, "direct_cache_max", 2)
        old.start()
        self.addCleanup(old.stop)
        routes = {}
        links = []
        finals = []
        for i, vid in enumerate(("aaa111", "bbb222", "ccc333")):
            payload = ("XX" + vid[2:] + f"&expires={FUTURE_EXP}"
                       "&ip=F0qTKRSNEI9XKxR&token=dPGPL8fnfslN")
            stmt = ("document.getElementById('robotlink').innerHTML = "
                    f"'//streamtape.com/get_video?id={vid[:2]}'+ "
                    f"('{payload}').substring(2);")
            embed = f"https://streamtape.com/e/{vid}"
            final = (f"https://streamtape.com/get_video?id={vid}"
                     f"&expires={FUTURE_EXP}&ip=F0qTKRSNEI9XKxR&token=dPGPL8fnfslN")
            cdn = (f"https://861137930.tapecontent.net/radosgw/{vid}"
                   f"/h{i}/f{i}.mp4")
            links.append(embed)
            finals.append(final)
            routes[embed] = FakeResp(200, embed_html(stmt))
            routes[final] = gv_302(cdn)
            routes[cdn] = cdn_206()
        self.fake_net(routes)
        for link in links:
            self.assertIsNotNone(self.app.direct.try_direct(link))
        self.assertEqual(len(self.app.state.direct_cache), 2)
        self.assertNotIn(links[0], self.app.state.direct_cache)
        self.assertIn(links[1], self.app.state.direct_cache)
        self.assertIn(links[2], self.app.state.direct_cache)
        for link, final in zip(links[1:], finals[1:]):
            self.assertEqual(self.app.state.direct_cache[link]["url"], final)


class TestSupportedHost(DirectTestBase):
    def test_direct_host_short_circuits(self):
        p = mock.patch.object(self.app.torbox, "http_get",
                              side_effect=AssertionError("torbox hosters api called"))
        p.start()
        self.addCleanup(p.stop)
        self.assertTrue(self.app.torbox.supported_host(EMBED_URL))

    def test_invalid_direct_input_falls_to_allowlist(self):
        self.app.state.hosters["domains"] = set()
        self.app.state.hosters["ts"] = 0
        body = b'{"data":[{"status":true,"domains":["mega.nz"]}]}'
        p = mock.patch.object(self.app.torbox, "http_get", return_value=body)
        p.start()
        self.addCleanup(p.stop)
        self.assertFalse(self.app.torbox.supported_host("https://streamtape.com.evil.com/e/x"))
        self.assertFalse(self.app.torbox.supported_host("http://streamtape.com/e/x"))
        self.assertFalse(self.app.torbox.supported_host("https://streamtape.com:8443/e/x"))

    def test_allowlist_still_works(self):
        self.app.state.hosters["domains"] = set()
        self.app.state.hosters["ts"] = 0
        body = b'{"data":[{"status":true,"domains":["mega.nz"]}]}'
        p = mock.patch.object(self.app.torbox, "http_get", return_value=body)
        p.start()
        self.addCleanup(p.stop)
        self.assertTrue(self.app.torbox.supported_host("https://mega.nz/file/x"))
        self.assertFalse(self.app.torbox.supported_host("https://unknown.example/x"))


class TestDoResolve(DirectTestBase):
    def test_direct_success_no_torbox(self):
        self.fake_net(GOOD_ROUTES)
        self.app.torbox.ensure_webdl = mock.Mock(side_effect=AssertionError("torbox called"))
        self.app.state.failed[EMBED_URL] = time.time()
        kind, target = self.app.resolver.do_resolve(EMBED_URL)
        self.assertEqual(kind, "redirect")
        self.assertEqual(target, EXPECTED_URL)
        self.app.torbox.ensure_webdl.assert_not_called()
        self.assertNotIn(EMBED_URL, self.app.state.failed)

    def test_direct_failure_falls_back_once(self):
        self.fake_net({EMBED_URL: http_error(EMBED_URL, 404)})
        self.app.torbox.ensure_webdl = mock.Mock(return_value=(None, "123"))
        self.app.torbox.torbox_mylist = mock.Mock(return_value={
            "download_finished": True,
            "files": [{"id": 7, "name": "v.mp4", "size": 100}],
        })
        kind, target = self.app.resolver.do_resolve(EMBED_URL)
        self.assertEqual(kind, "redirect")
        self.assertIn("api.torbox.app", target)
        self.assertIn("web_id=123", target)
        self.assertIn("file_id=7", target)
        self.app.torbox.ensure_webdl.assert_called_once_with(EMBED_URL)

    def test_inactive_host_uses_torbox(self):
        link = "https://mega.nz/file/abc123"
        self.app.torbox.ensure_webdl = mock.Mock(return_value=(None, "55"))
        self.app.torbox.torbox_mylist = mock.Mock(return_value={
            "download_finished": True,
            "files": [{"id": 9, "name": "v.mkv", "size": 100}],
        })
        kind, target = self.app.resolver.do_resolve(link)
        self.assertEqual(kind, "redirect")
        self.assertIn("web_id=55", target)
        self.app.torbox.ensure_webdl.assert_called_once_with(link)

    def test_gate_uses_real_host_and_preserves_mapping(self):
        gate = "https://gate.example/go/abc"
        self.app.settings.resolver_hosts = {"gate.example"}
        self.app.state.links[gate] = {"gate_to": EMBED_URL, "gate_from": gate}
        self.fake_net(GOOD_ROUTES)
        self.app.torbox.ensure_webdl = mock.Mock(side_effect=AssertionError("torbox called"))
        self.app.state.failed[gate] = time.time()
        self.app.state.failed[EMBED_URL] = time.time()
        kind, target = self.app.resolver.do_resolve(gate)
        self.assertEqual(kind, "redirect")
        self.assertEqual(target, EXPECTED_URL)
        self.app.torbox.ensure_webdl.assert_not_called()
        self.assertEqual(self.app.state.links[gate].get("gate_to"), EMBED_URL)
        self.assertNotIn(gate, self.app.state.failed)
        self.assertNotIn(EMBED_URL, self.app.state.failed)


class TestResolveAsync(DirectTestBase):
    def _tmp_data(self):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        p = mock.patch.object(self.app.settings, "data_dir", tmp)
        p.start()
        self.addCleanup(p.stop)
        return tmp

    def test_direct_host_skips_local_fastpath(self):
        tmp = self._tmp_data()
        os.makedirs(os.path.join(tmp, "extracted", "99"))
        with open(os.path.join(tmp, "extracted", "99", "a.mp4"), "wb") as f:
            f.write(b"x" * 100)
        self.app.state.links[EMBED_URL] = {"web_id": "99", "files": ["a.mp4"]}
        self.fake_net(GOOD_ROUTES)
        self.app.torbox.ensure_webdl = mock.Mock(side_effect=AssertionError("torbox called"))
        kind, target = self.app.resolver.resolve_async(EMBED_URL)
        self.assertEqual(kind, "redirect")
        self.assertEqual(target, EXPECTED_URL)
        self.app.torbox.ensure_webdl.assert_not_called()

    def test_inactive_host_keeps_fastpath(self):
        tmp = self._tmp_data()
        os.makedirs(os.path.join(tmp, "extracted", "88"))
        with open(os.path.join(tmp, "extracted", "88", "b.mkv"), "wb") as f:
            f.write(b"y" * 100)
        link = "https://mega.nz/file/abc123"
        self.app.state.links[link] = {"web_id": "88", "files": ["b.mkv"]}
        self.app.torbox.ensure_webdl = mock.Mock(side_effect=AssertionError("torbox called"))
        kind, target = self.app.resolver.resolve_async(link)
        self.assertEqual(kind, "file")
        self.app.torbox.ensure_webdl.assert_not_called()


class TestContractUnchanged(DirectTestBase):
    def test_manifest_and_names_untouched(self):
        self.assertIn("WebDL Bridge", MANIFEST["name"])
        self.assertEqual(MANIFEST["resources"], ["stream"])
        it = {"title": "Winnie the Pooh (2026).(1988) Temporada 1"}
        fn = build_stream_filename(it, "series", ["Winnie the Pooh"], "1988")
        self.assertIsInstance(fn, str)
        self.assertIn("1988", fn)


