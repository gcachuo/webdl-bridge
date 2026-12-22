"""Suite aislada (sin red) para el streaming directo de VOE en webdl-bridge.
Importa el server.py real con env ficticio y red mockeada en urllib.request.build_opener.
Cubre: embed 200 (+salto literal al alias) -> config JSON ofuscada -> master.m3u8 CDN.
El fixture ofuscado se genera invirtiendo el algoritmo de produccion (no se importa el decoder).
"""
import base64
import codecs
import email.message
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import base64
import codecs
import email.message
import io
import json
import os
import shutil
import tempfile
import urllib.error
import urllib.parse
import socket
import time
import unittest
from unittest import mock
from webdl_bridge.app import BridgeApp
from webdl_bridge.direct.voe import voe_alias_allowed, voe_source_allowed
from webdl_bridge.http_utils import safe_log_host

VID = "abc123def456"
VOE_EMBED = f"https://voe.sx/e/{VID}"
VOE_ALIAS = f"https://juliaeachsomeone.com/e/{VID}"
CDN_HOST = "usercontent-media-cdn-w6d2d9pf6vphkjtcy3k5.latencywriter-uplink.com"
SOURCE = f"https://{CDN_HOST}/hls/{VID}/master.m3u8?t=tok&s=1797056113&e=14400"
WRONG_VID = "zzz999yyy888"

MASTER = (
    "#EXTM3U\n"
    "#EXT-X-TARGETDURATION:12\n"
    "#EXT-X-PLAYLIST-TYPE:VOD\n"
    '#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio0",NAME="Español",LANGUAGE="es",'
    'DEFAULT=YES,AUTOSELECT=YES,URI="index-a1.m3u8?t=es_tok"\n'
    '#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio0",NAME="English",LANGUAGE="en",'
    'AUTOSELECT=YES,URI="index-a2.m3u8?t=en_tok"\n'
    '#EXT-X-STREAM-INF:BANDWIDTH=2230081,RESOLUTION=1280x720,AUDIO="audio0"\n'
    "index-v1.m3u8?t=v_tok\n"
    "#EXT-X-ENDLIST\n"
).encode()


def obfuscate(cfg):
    """Inversa del pipeline del sitio: JSON -> b64 -> reverse -> +3 -> b64 -> markers -> rot13."""
    raw = base64.b64encode(json.dumps(cfg).encode())[::-1].decode()
    shifted = "".join(chr(ord(c) + 3) for c in raw)
    stage = base64.b64encode(shifted.encode()).decode()
    stage = "@$" + stage[:8] + "!!" + stage[8:] + "~@"
    return codecs.decode(stage, "rot_13")


def config_html(cfg):
    return ("<html><body><script type=\"application/json\">"
            + json.dumps([obfuscate(cfg)])
            + "</script></body></html>").encode()


def jump_html(target=VOE_ALIAS, repeats=2):
    parts = "".join(f"window.location.href='{target}';" for _ in range(repeats))
    return f"<html><body><script>{parts}</script></body></html>".encode()


GOOD_CFG = {"file_code": VID, "source": SOURCE, "multi_audio": False,
            "direct_access_allowed": False,
            "direct_access_url": f"https://{CDN_HOST}/dl/{VID}_n.mp4?t=tok"}

DIRECT_ROUTES = {
    VOE_EMBED: None,  # filled below
    SOURCE: None,
}
ALIAS_ROUTES = {}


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

    def urls(self):
        return [c[0] for c in self.calls]

    def resp(self, url):
        for u, r in reversed(self.resps):
            if u == url:
                return r
        return None


def http_error(url, code, headers=None):
    m = email.message.Message()
    for k, v in (headers or {}).items():
        m[k] = v
    return urllib.error.HTTPError(url, code, "err", m, io.BytesIO(b""))


def good_routes(direct=True):
    r = {SOURCE: FakeResp(200, MASTER)}
    if direct:
        r[VOE_EMBED] = FakeResp(200, config_html(GOOD_CFG))
    else:
        r[VOE_EMBED] = FakeResp(200, jump_html())
        r[VOE_ALIAS] = FakeResp(200, config_html(GOOD_CFG))
    return r


class VoeTestBase(unittest.TestCase):
    def setUp(self):
        self.app = BridgeApp.from_env({"TORBOX_API": "test", "JACKETT_APIKEY": "test", "INDEXERS": "test"})
        self.addCleanup(self.app.shutdown)
        self._save_p = mock.patch.object(self.app.state, "save_links")
        self._save_p.start()
        self.addCleanup(self._save_p.stop)
        self._dns_p = mock.patch.object(
            self.app.direct, "dns_resolver",
            return_value=[(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
        )
        self._dns_p.start()
        self.addCleanup(self._dns_p.stop)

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


class TestVoeExtractor(VoeTestBase):
    def test_direct_config_two_requests_returns_master(self):
        op = self.fake_net(good_routes(direct=True))
        res = self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4)
        self.assertEqual(res[0], SOURCE)
        # SOURCE lleva e=14400 -> expiry epoch aprox now+14400 (cache corta VOE)
        self.assertIsNotNone(res[1])
        self.assertAlmostEqual(res[1], time.time() + 14400, delta=5)
        self.assertEqual(op.urls(), [VOE_EMBED, SOURCE])
        # Lecturas exactas: embed limite+1, master limite+1
        self.assertEqual(op.resp(VOE_EMBED).reads, [self.app.settings.direct_embed_max_bytes + 1])
        self.assertEqual(op.resp(SOURCE).reads, [self.app.settings.voe_master_max_bytes + 1])
        for _, _, t in op.calls:
            self.assertGreater(t, 0)
            self.assertLessEqual(t, 4)

    def test_alias_jump_three_requests(self):
        op = self.fake_net(good_routes(direct=False))
        res = self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4)
        self.assertEqual(res[0], SOURCE)
        self.assertIsNotNone(res[1])
        self.assertEqual(op.urls(), [VOE_EMBED, VOE_ALIAS, SOURCE])

    def test_source_query_preserved_verbatim(self):
        src = SOURCE + "&extra=1"
        routes = {VOE_EMBED: FakeResp(200, config_html({**GOOD_CFG, "source": src})),
                  src: FakeResp(200, MASTER)}
        self.fake_net(routes)
        res = self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4)
        self.assertEqual(res[0], src)
        self.assertIsNotNone(res[1])

    def test_source_without_e_param_no_cache(self):
        src = SOURCE.split("?")[0] + "?t=tok"
        routes = {VOE_EMBED: FakeResp(200, config_html({**GOOD_CFG, "source": src})),
                  src: FakeResp(200, MASTER)}
        self.fake_net(routes)
        res = self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4)
        self.assertEqual(res, (src, None))

    def test_3xx_on_each_stage_fails(self):
        for target in (VOE_EMBED, VOE_ALIAS, SOURCE):
            routes = good_routes(direct=target != VOE_ALIAS)
            routes[target] = FakeResp(302, headers={"Location": "https://x.example/"})
            self.fake_net(routes)
            self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4), target)

    def test_oversized_stages_fail(self):
        big = b"<html>" + b"x" * self.app.settings.direct_embed_max_bytes + b"</html>"
        routes = {VOE_EMBED: FakeResp(200, big)}
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))
        big_master = b"#EXTM3U\n" + b"x" * self.app.settings.voe_master_max_bytes
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, big_master)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_embed_deadline_zero_no_io(self):
        op = self.fake_net(good_routes())
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() - 1))
        self.assertEqual(op.calls, [])

    def test_deadline_after_embed_no_master_io(self):
        op = self.fake_net(good_routes(direct=True))
        self.clock_patch([0, 999])
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, 100))
        self.assertEqual(op.urls(), [VOE_EMBED])

    def test_deadline_after_alias_no_master_io(self):
        op = self.fake_net(good_routes(direct=False))
        self.clock_patch([0, 50, 999])
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, 100))
        self.assertEqual(op.urls(), [VOE_EMBED, VOE_ALIAS])

    def test_no_js_execution_needed(self):
        # El embed de voe.sx con solo el salto literal NO usa cookies ni Referer.
        op = self.fake_net(good_routes(direct=False))
        self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4)
        for _, hdrs, _ in op.calls:
            self.assertNotIn("Cookie", hdrs)
            self.assertNotIn("Referer", hdrs)
            self.assertEqual(hdrs.get("User-agent") or hdrs.get("User-Agent"), self.app.settings.direct_ua)


class TestVoeDecodeNegatives(VoeTestBase):
    def _run(self, embed_body, alias_body=None):
        routes = {VOE_EMBED: FakeResp(200, embed_body), SOURCE: FakeResp(200, MASTER)}
        if alias_body is not None:
            routes[VOE_ALIAS] = FakeResp(200, alias_body)
        op = self.fake_net(routes)
        res = self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4)
        return res, op

    def test_missing_script(self):
        res, _ = self._run(b"<html><body>nothing</body></html>")
        self.assertIsNone(res)

    def test_script_not_array(self):
        body = b'<script type="application/json">{"a":1}</script>'
        res, _ = self._run(body)
        self.assertIsNone(res)

    def test_script_first_not_str(self):
        body = b'<script type="application/json">[123]</script>'
        res, _ = self._run(body)
        self.assertIsNone(res)

    def test_bad_base64_stage(self):
        body = ('<script type="application/json">' + json.dumps(["%%%notb64%%%"])
                + "</script>").encode()
        res, _ = self._run(body)
        self.assertIsNone(res)

    def test_chr_underflow_rejected(self):
        # shifted contiene \x01 -> chr(-2) invalido en el decoder productivo
        stage = base64.b64encode(b"\x01AAAA").decode()
        body = ('<script type="application/json">' + json.dumps([codecs.decode(stage, "rot_13")])
                + "</script>").encode()
        res, _ = self._run(body)
        self.assertIsNone(res)

    def test_file_code_mismatch(self):
        res, _ = self._run(config_html({**GOOD_CFG, "file_code": WRONG_VID}))
        self.assertIsNone(res)

    def test_source_missing_and_mp4_only(self):
        cfg = {"file_code": VID, "direct_access_url": "https://x/dl/v.mp4"}
        res, _ = self._run(config_html(cfg))
        self.assertIsNone(res)

    def test_source_wrong_type(self):
        res, _ = self._run(config_html({**GOOD_CFG, "source": 123}))
        self.assertIsNone(res)

    def test_source_bad_urls(self):
        bads = [
            "http://" + CDN_HOST + "/hls/x/master.m3u8",
            "https://" + CDN_HOST + ":8443/hls/x/master.m3u8",
            "https://user:pw@" + CDN_HOST + "/hls/x/master.m3u8",
            "https://" + CDN_HOST + "/hls/x/master.m3u8#frag",
            "https://evil.example/hls/x/master.m3u8",
            "https://" + CDN_HOST + "/hls/x/other.m3u8",
            "https://" + CDN_HOST + "/hls/x/master.m3u8\\evil",
            "https://" + CDN_HOST + "/hls/x/master.m3u8 token",
        ]
        for src in bads:
            res, op = self._run(config_html({**GOOD_CFG, "source": src}))
            self.assertIsNone(res, src)
            self.assertNotIn(src, op.urls())

    def test_jump_multiple_distinct_targets(self):
        body = (b"<html><script>"
                b"window.location.href='https://juliaeachsomeone.com/e/" + VID.encode() + b"';"
                b"window.location.href='https://juliaeachsomeone.com/e/otherid123456';"
                b"</script></html>")
        res, _ = self._run(body)
        self.assertIsNone(res)

    def test_jump_wrong_host(self):
        res, _ = self._run(jump_html(f"https://evil.example/e/{VID}"))
        self.assertIsNone(res)

    def test_jump_different_id(self):
        res, _ = self._run(jump_html(f"https://juliaeachsomeone.com/e/{WRONG_VID}"))
        self.assertIsNone(res)

    def test_jump_relative_rejected(self):
        res, _ = self._run(b"<html><script>location='/e/" + VID.encode() + b"';</script></html>")
        self.assertIsNone(res)

    def test_master_html_rejected(self):
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, b"<html><body>ad</body></html>")
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_master_media_playlist_no_variant(self):
        media = b"#EXTM3U\n#EXT-X-TARGETDURATION:12\nseg0.ts?t=x\n#EXT-X-ENDLIST\n"
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, media)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_master_streaminf_without_uri(self):
        bad = b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n#EXT-X-ENDLIST\n"
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, bad)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_master_uri_external_host_rejected(self):
        bad = (b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n"
               b"https://evil.example/x.m3u8\n")
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, bad)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_master_uri_attr_external_rejected(self):
        bad = ('#EXTM3U\n#EXT-X-MEDIA:URI="https://evil.example/a.m3u8"\n'
               "#EXT-X-STREAM-INF:BANDWIDTH=1\nindex-v1.m3u8?t=t\n").encode()
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, bad)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_master_uri_fragment_rejected(self):
        bad = b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nindex-v1.m3u8?t=t#x\n"
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, bad)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_master_uri_scheme_change_rejected(self):
        bad = b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nhttp://other/x.m3u8\n"
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, bad)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))

    def test_master_uri_userinfo_rejected(self):
        bad = (b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n"
               + f"https://u:p@{CDN_HOST}/x.m3u8\n".encode())
        routes = good_routes()
        routes[SOURCE] = FakeResp(200, bad)
        self.fake_net(routes)
        self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))


class TestVoeCacheAndIntegration(VoeTestBase):
    def test_voe_success_cached_by_e_param(self):
        self.fake_net(good_routes(direct=True))
        self.app.direct.try_direct(VOE_EMBED)
        self.assertIn(VOE_EMBED, self.app.state.direct_cache)
        op2 = self.fake_net(good_routes(direct=True))
        self.assertEqual(self.app.direct.try_direct(VOE_EMBED), SOURCE)
        # Segunda resolucion = cache-hit, sin nuevas requests
        self.assertEqual(op2.calls, [])

    def test_voe_no_e_param_not_cached(self):
        src = SOURCE.split("?")[0] + "?t=tok"
        routes = {VOE_EMBED: FakeResp(200, config_html({**GOOD_CFG, "source": src})),
                  src: FakeResp(200, MASTER)}
        self.fake_net(routes)
        self.app.direct.try_direct(VOE_EMBED)
        self.assertNotIn(VOE_EMBED, self.app.state.direct_cache)
        op2 = self.fake_net(routes)
        self.app.direct.try_direct(VOE_EMBED)
        self.assertEqual(op2.urls(), [VOE_EMBED, src])

    def test_streamtape_numeric_expiry_still_cached(self):
        stmt = ("document.getElementById('robotlink').innerHTML = "
                "'//streamtape.com/get_video?id=y0'+ "
                "('xcd6AAQYKDGT1Qyq&expires=9999999999&ip=F0qTKRSNEI9XKxR"
                "&token=dPGPL8fnfslN').substring(2).substring(1);")
        emb = "y06AAQYKDGT1Qyq"
        emb_url = f"https://streamtape.com/e/{emb}"
        gv = ("https://streamtape.com/get_video?id=y06AAQYKDGT1Qyq"
              "&expires=9999999999&ip=F0qTKRSNEI9XKxR&token=dPGPL8fnfslN")
        cdn = ("https://861137930.tapecontent.net/radosgw/y06AAQYKDGT1Qyq"
               "/a1b2/Garfield.mp4")
        body = ('<html><body><div id="robotlink" style="display:none;">x</div>'
                f"<script>{stmt}</script></body></html>").encode()
        mp4 = b"\x00\x00\x00\x18ftypisom" + b"\x00" * 1012
        routes = {
            emb_url: FakeResp(200, body),
            gv: FakeResp(302, headers={"Location": cdn}),
            cdn: FakeResp(206, mp4, {"Content-Type": "video/mp4",
                                     "Content-Range": "bytes 0-1023/334561280"}),
        }
        self.fake_net(routes)
        self.assertEqual(self.app.direct.try_direct(emb_url), gv)
        self.assertIn(emb_url, self.app.state.direct_cache)
        # Segunda llamada = cache-hit, sin nuevas requests
        op = self.fake_net(routes)
        self.assertEqual(self.app.direct.try_direct(emb_url), gv)
        self.assertEqual(op.calls, [])

    def test_supported_host_voe_short_circuits_torbox(self):
        p = mock.patch.object(self.app.torbox, "http_get",
                              side_effect=AssertionError("torbox hosters api called"))
        p.start()
        self.addCleanup(p.stop)
        self.assertTrue(self.app.torbox.supported_host(VOE_EMBED))

    def test_invalid_voe_inputs_not_direct(self):
        bads = [
            "http://voe.sx/e/" + VID,
            "https://voe.sx/e/" + VID + "?q=1",
            "https://voe.sx/e/" + VID + "#f",
            "https://voe.sx:8443/e/" + VID,
            "https://user:pw@voe.sx/e/" + VID,
            "https://voe.sx/e/" + VID[:-1],
            "https://voe.sx/e/" + VID.upper(),
            "https://voe.sx/v/" + VID,
            "https://voe.sx.evil/e/" + VID,
            "https://voe.sx/e/" + VID + "/x",
            "https://voe.sx/e/" + VID + "\\",
        ]
        for link in bads:
            self.assertIsNone(self.app.direct.input_host(link), link)

    def test_streamtape_path_now_validated_at_input(self):
        self.assertIsNone(self.app.direct.input_host("https://streamtape.com/foo"))
        self.assertEqual(self.app.direct.input_host("https://streamtape.com/e/abc123"),
                         "streamtape.com")
        self.assertEqual(self.app.direct.input_host("https://streamtape.com/v/abc123"),
                         "streamtape.com")

    def test_do_resolve_voe_success_no_torbox(self):
        self.fake_net(good_routes(direct=True))
        self.app.torbox.ensure_webdl = mock.Mock(side_effect=AssertionError("torbox called"))
        self.app.state.failed[VOE_EMBED] = time.time()
        kind, target = self.app.resolver.do_resolve(VOE_EMBED)
        self.assertEqual(kind, "redirect")
        self.assertEqual(target, SOURCE)
        self.app.torbox.ensure_webdl.assert_not_called()
        self.assertNotIn(VOE_EMBED, self.app.state.failed)
        self.assertNotIn(VOE_EMBED, self.app.state.links)

    def test_do_resolve_voe_miss_falls_back_once(self):
        self.fake_net({VOE_EMBED: http_error(VOE_EMBED, 404)})
        self.app.settings.torbox_unsupported_hosts = set()
        self.app.torbox.ensure_webdl = mock.Mock(return_value=(None, "77"))
        self.app.torbox.torbox_mylist = mock.Mock(return_value={
            "download_finished": True,
            "files": [{"id": 5, "name": "v.mp4", "size": 100}],
        })
        kind, target = self.app.resolver.do_resolve(VOE_EMBED)
        self.assertEqual(kind, "redirect")
        self.assertIn("web_id=77", target)
        self.app.torbox.ensure_webdl.assert_called_once_with(VOE_EMBED, progress_cb=mock.ANY)

    def test_do_resolve_voe_miss_skips_torbox_by_default(self):
        self.fake_net({VOE_EMBED: http_error(VOE_EMBED, 404)})
        self.app.torbox.ensure_webdl = mock.Mock(side_effect=AssertionError("torbox called"))
        with self.assertRaises(RuntimeError) as ctx:
            self.app.resolver.do_resolve(VOE_EMBED)
        self.assertIn("UNSUPPORTED_SITE", str(ctx.exception))
        self.app.torbox.ensure_webdl.assert_not_called()

    def test_resolve_async_voe_skips_local_fastpath(self):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        p = mock.patch.object(self.app.settings, "data_dir", tmp)
        p.start()
        self.addCleanup(p.stop)
        os.makedirs(os.path.join(tmp, "extracted", "99"))
        with open(os.path.join(tmp, "extracted", "99", "a.mp4"), "wb") as f:
            f.write(b"x" * 100)
        self.app.state.links[VOE_EMBED] = {"web_id": "99", "files": ["a.mp4"]}
        self.fake_net(good_routes(direct=True))
        self.app.torbox.ensure_webdl = mock.Mock(side_effect=AssertionError("torbox called"))
        kind, target = self.app.resolver.resolve_async(VOE_EMBED)
        self.assertEqual(kind, "redirect")
        self.assertEqual(target, SOURCE)
        self.app.torbox.ensure_webdl.assert_not_called()


class TestVoeEnvMatrix(unittest.TestCase):
    def _mod(self, env_extra):
        env = {"TORBOX_API": "test", "JACKETT_APIKEY": "test", "INDEXERS": "test"}
        env.update(env_extra or {})
        app = BridgeApp.from_env(env)
        self.addCleanup(app.shutdown)
        return app

    def test_default_activates_both(self):
        m = self._mod({})
        self.assertIn("voe.sx", m.settings.active_direct)
        self.assertIn("streamtape.com", m.settings.active_direct)

    def test_star_activates_both(self):
        m = self._mod({"WEBDL_DIRECT_HOSTERS": "*"})
        self.assertIn("voe.sx", m.settings.active_direct)

    def test_explicit_streamtape_excludes_voe(self):
        m = self._mod({"WEBDL_DIRECT_HOSTERS": "streamtape.com"})
        self.assertNotIn("voe.sx", m.settings.active_direct)
        self.assertIsNone(m.direct.input_host(VOE_EMBED))

    def test_empty_env_disables_direct(self):
        m = self._mod({"WEBDL_DIRECT_HOSTERS": ""})
        self.assertEqual(m.settings.active_direct, set())
        self.assertIsNone(m.direct.input_host(VOE_EMBED))
        self.assertIsNone(m.direct.input_host("https://streamtape.com/e/abc"))

    def test_alias_hosts_env_overrides_default(self):
        m = self._mod({"WEBDL_VOE_ALIAS_HOSTS": "a.example,b.example"})
        self.assertEqual(m.settings.voe_alias_hosts, {"a.example", "b.example"})
        self.assertTrue(voe_alias_allowed(f"https://a.example/e/{VID}", VID, m.settings))
        self.assertFalse(voe_alias_allowed(VOE_ALIAS, VID, m.settings))

    def test_cdn_host_res_env_overrides_default(self):
        m = self._mod({"WEBDL_VOE_CDN_HOST_RES": r"^cdn[.]example[.]com$"})
        self.assertTrue(voe_source_allowed("https://cdn.example.com/x/master.m3u8", m.settings))
        self.assertFalse(voe_source_allowed(SOURCE, m.settings))

    def test_voe_hosts_env_adds_input_host(self):
        m = self._mod({
            "WEBDL_DIRECT_HOSTERS": "*",
            "WEBDL_VOE_HOSTS": "voe.sx,voe.unblocked.example"})
        self.assertEqual(m.direct.extractors["voe.unblocked.example"],
                      m.direct.extract_voe)
        self.assertEqual(
            m.direct.input_host(f"https://voe.unblocked.example/e/{VID}"),
            "voe.unblocked.example")
        self.assertEqual(m.direct.host_family["voe.unblocked.example"], "voe")

    def test_streamtape_hosts_env_adds_input_host(self):
        m = self._mod({
            "WEBDL_DIRECT_HOSTERS": "*",
            "WEBDL_STREAMTAPE_HOSTS": "streamtape.com,streamta.pe"})
        self.assertEqual(
            m.direct.input_host("https://streamta.pe/e/abc123"),
            "streamta.pe")
        self.assertEqual(m.direct.host_family["streamta.pe"], "streamtape")

    def test_unlisted_host_not_activated_by_family_env(self):
        m = self._mod({
            "WEBDL_DIRECT_HOSTERS": "voe.sx",
            "WEBDL_VOE_HOSTS": "voe.sx,voe2.example"})
        self.assertIsNone(m.direct.input_host(f"https://voe2.example/e/{VID}"))

    def test_hls_rewrite_absolutizes_variant_and_tag_uris(self):
        app = self._mod({})
        master = ("#EXTM3U\n"
                  '#EXT-X-MEDIA:TYPE=AUDIO,URI="audio/idx.m3u8?k=1",LANGUAGE="es"\n'
                  "#EXT-X-STREAM-INF:RESOLUTION=1280x720\n"
                  "index-v1.m3u8?t=abc&s=1\n").encode()
        with mock.patch.object(app.direct, "http_get_bounded",
                               return_value=(200, {}, master)):
            out = app.direct.fetch_hls_rewritten(SOURCE)
        text = out.decode()
        base = f"https://{CDN_HOST}/hls/{VID}/"
        self.assertIn(f'URI="{base}audio/idx.m3u8?k=1"', text)
        self.assertIn(f"{base}index-v1.m3u8?t=abc&s=1", text)
        self.assertTrue(text.startswith("#EXTM3U"))

    def test_hls_rewrite_keeps_absolute_uris(self):
        app = self._mod({})
        master = ("#EXTM3U\n#EXT-X-STREAM-INF:RESOLUTION=1280x720\n"
                  "https://other.example/v.m3u8\n").encode()
        with mock.patch.object(app.direct, "http_get_bounded",
                               return_value=(200, {}, master)):
            out = app.direct.fetch_hls_rewritten(SOURCE)
        self.assertIn("https://other.example/v.m3u8", out.decode())

    def test_hls_rewrite_rejects_non_playlist(self):
        app = self._mod({})
        for ret in [(404, {}, b""), (200, {}, b"<html>"), (200, {}, b" #EXTM3U")]:
            with mock.patch.object(app.direct, "http_get_bounded", return_value=ret):
                self.assertIsNone(app.direct.fetch_hls_rewritten(SOURCE), ret)

    def test_hls_rewrite_skips_non_m3u8(self):
        app = self._mod({})
        with mock.patch.object(app.direct, "http_get_bounded") as g:
            self.assertIsNone(app.direct.fetch_hls_rewritten("https://x/y/get_video"))
        g.assert_not_called()


class TestVoeRotatingAliasAndSSRF(VoeTestBase):
    def test_rotating_alias_succeeds_with_default_wildcard(self):
        new_alias = f"https://allisonargueworker.com/e/{VID}"
        routes = {
            VOE_EMBED: FakeResp(200, jump_html(new_alias)),
            new_alias: FakeResp(200, config_html(GOOD_CFG)),
            SOURCE: FakeResp(200, MASTER),
        }
        op = self.fake_net(routes)
        res = self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4)
        self.assertEqual(res[0], SOURCE)
        self.assertEqual(op.urls(), [VOE_EMBED, new_alias, SOURCE])

    def test_deadline_after_embed_jump_skips_dns(self):
        new_alias = f"https://allisonargueworker.com/e/{VID}"
        routes = {
            VOE_EMBED: FakeResp(200, jump_html(new_alias)),
            new_alias: FakeResp(200, config_html(GOOD_CFG)),
            SOURCE: FakeResp(200, MASTER),
        }
        op = self.fake_net(routes)
        self.clock_patch([0, 999])
        with mock.patch.object(self.app.direct, "dns_resolver",
                               side_effect=AssertionError("dns called after deadline")):
            self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, 100))
        self.assertEqual(op.urls(), [VOE_EMBED])

    def test_pure_fqdn_rejects_ips_reserved_tlds_and_self_host(self):
        bads = [
            f"https://127.0.0.1/e/{VID}",
            f"https://93.184.216.34/e/{VID}",
            f"https://0177.0.0.1/e/{VID}",
            f"https://0x7f.1/e/{VID}",
            f"https://host.local/e/{VID}",
            f"https://host.internal/e/{VID}",
            f"https://host.localhost/e/{VID}",
            f"https://evil.example/e/{VID}",
            f"https://voe.sx/e/{VID}",
            f"https://allisonargueworker.com./e/{VID}",
        ]
        with mock.patch.object(self.app.direct, "dns_resolver",
                               side_effect=AssertionError("dns called on syntactic reject")):
            for url in bads:
                self.assertFalse(voe_alias_allowed(url, VID, self.app.settings), url)

    def test_dns_ssrf_blocks_non_public_ips_and_errors(self):
        new_alias = f"https://allisonargueworker.com/e/{VID}"
        bad_ips = [
            "127.0.0.1", "10.0.0.5", "192.168.1.10", "169.254.169.254",
            "100.108.182.60", "0.0.0.0", "::1", "fc00::1", "fe80::1",
            "::ffff:127.0.0.1", "::ffff:100.108.182.60",
        ]
        for ip in bad_ips:
            op = self.fake_net({VOE_EMBED: FakeResp(200, jump_html(new_alias))})
            with mock.patch.object(
                self.app.direct, "dns_resolver",
                return_value=[(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 443))],
            ):
                self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4), ip)
            self.assertEqual(op.urls(), [VOE_EMBED], ip)

        # Mixed public + private -> reject
        op = self.fake_net({VOE_EMBED: FakeResp(200, jump_html(new_alias))})
        with mock.patch.object(
            self.app.direct, "dns_resolver",
            return_value=[
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443)),
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.1", 443)),
            ],
        ):
            self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))
        self.assertEqual(op.urls(), [VOE_EMBED])

        # DNS error -> fail-closed
        op = self.fake_net({VOE_EMBED: FakeResp(200, jump_html(new_alias))})
        with mock.patch.object(self.app.direct, "dns_resolver", side_effect=socket.gaierror("fail")):
            self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))
        self.assertEqual(op.urls(), [VOE_EMBED])

    def test_pinning_csv_and_empty_disable_without_dns(self):
        m = BridgeApp.from_env({"TORBOX_API": "test", "JACKETT_APIKEY": "test", "INDEXERS": "test", "WEBDL_VOE_ALIAS_HOSTS": "juliaeachsomeone.com"})
        self.addCleanup(m.shutdown)
        with mock.patch.object(m.direct, "dns_resolver",
                               side_effect=AssertionError("dns called in pinned mode")):
            self.assertTrue(voe_alias_allowed(VOE_ALIAS, VID, m.settings))
            self.assertFalse(voe_alias_allowed(f"https://allisonargueworker.com/e/{VID}", VID, m.settings))

        m_off = BridgeApp.from_env({"TORBOX_API": "test", "JACKETT_APIKEY": "test", "INDEXERS": "test", "WEBDL_VOE_ALIAS_HOSTS": ""})
        self.addCleanup(m_off.shutdown)
        with mock.patch.object(m_off.direct, "dns_resolver",
                               side_effect=AssertionError("dns called when disabled")):
            self.assertFalse(voe_alias_allowed(VOE_ALIAS, VID, m_off.settings))

    def test_safe_log_host_and_miss_logs(self):
        self.assertEqual(safe_log_host("https://evil\x1b[31m.com/x"), "?")
        self.assertEqual(safe_log_host("https://evil reason=ok.com/x"), "evil?reason?ok.com")
        self.assertEqual(safe_log_host("https://evil\x1b31m.com/x"), "evil?31m.com")

        bad_src = "https://evil.cdn.example/hls/x/master.m3u8?t=secret_tok"
        self.fake_net({VOE_EMBED: FakeResp(200, config_html({**GOOD_CFG, "source": bad_src}))})
        logs = []
        with mock.patch.object(self.app.direct, "log", side_effect=logs.append):
            self.assertIsNone(self.app.direct.extract_voe(VOE_EMBED, time.monotonic() + 4))
        self.assertTrue(any("voe miss: reason=source_rejected host=evil.cdn.example" in l for l in logs), logs)
        self.assertFalse(any("secret_tok" in l or "master.m3u8" in l for l in logs), logs)


