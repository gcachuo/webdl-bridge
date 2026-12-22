"""Unit tests for StreamResolver permanent error classification and failed-mirror ranking."""

import unittest

from webdl_bridge.config import load_settings
from webdl_bridge.resolver import StreamResolver
from webdl_bridge.state import BridgeState
from webdl_bridge.torbox import TorBoxClient
from webdl_bridge.torznab import query_titles


class _StubDirect:
    def input_host(self, _link):
        return None


class _StubTorbox:
    def is_resolver(self, _link):
        return False


def _make_resolver():
    settings = load_settings(
        {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1", "FAILED_TTL": "21600"}
    )
    state = BridgeState(settings)
    return StreamResolver(settings, state, _StubDirect(), None, None, _StubTorbox())


class TestStreamResolver(unittest.TestCase):
    def test_is_permanent_resolve_error_torbox_dead_links(self):
        dead_mega = (
            'HTTP 500: {"success":false,"detail":"Failed to decrypt file attributes. '
            'This may be due to an invalid link or key.","error":"DOWNLOAD_SERVER_ERROR","data":null}'
        )
        self.assertTrue(StreamResolver.is_permanent_resolve_error(dead_mega))
        self.assertTrue(
            StreamResolver.is_permanent_resolve_error(
                "HTTP 500: Request URL is missing an 'http://' or 'https://' protocol"
            )
        )
        self.assertTrue(StreamResolver.is_permanent_resolve_error("HTTP 404: Not Found"))
        self.assertTrue(
            StreamResolver.is_permanent_resolve_error(
                'HTTP 500: {"success":false,"detail":"This file was not found on Streamtape."}'
            )
        )
        self.assertTrue(StreamResolver.is_permanent_resolve_error("extraction failed"))
        self.assertTrue(StreamResolver.is_permanent_resolve_error("gate page format not recognized"))

    def test_is_permanent_resolve_error_transient_cases(self):
        transient = (
            'HTTP 500: {"success":false,"detail":"Upstream timeout","error":"DOWNLOAD_SERVER_ERROR"}'
        )
        self.assertFalse(StreamResolver.is_permanent_resolve_error(transient))
        self.assertFalse(StreamResolver.is_permanent_resolve_error("HTTP 502: Bad Gateway"))
        self.assertFalse(StreamResolver.is_permanent_resolve_error("HTTP 429: Too Many Requests"))
        self.assertFalse(StreamResolver.is_permanent_resolve_error(""))
        self.assertFalse(StreamResolver.is_permanent_resolve_error(None))

    def test_mark_failed_demotes_dead_mirror_below_untouched_mirror(self):
        resolver = _make_resolver()
        mega = {"link": "https://mega.nz/file/dead#key", "_season_matched": True}
        mediafire = {"link": "https://www.mediafire.com/file/alive/ep.rar/file", "_season_matched": True}

        self.assertEqual(resolver.item_ready_state(mega), (2, False))
        self.assertEqual(resolver.item_ready_state(mediafire), (2, False))

        resolver.mark_failed(mega["link"])
        self.assertTrue(resolver.is_failed(mega["link"]))
        self.assertEqual(resolver.item_ready_state(mega), (3, False))
        self.assertEqual(resolver.item_ready_state(mediafire), (2, False))

        ranked = sorted(
            [mega, mediafire],
            key=lambda it: (resolver.item_ready_state(it)[0], not it.get("_season_matched", False)),
        )
        self.assertEqual([it["link"] for it in ranked], [mediafire["link"], mega["link"]])

    def test_query_titles_filters_non_latin_and_deduplicates(self):
        self.assertEqual(
            query_titles(["ドラゴンボールゼット", "Dragon Ball Z"]),
            ["Dragon Ball Z"],
        )
        self.assertEqual(
            query_titles(["The Office", "the office", "  The Office  "]),
            ["The Office"],
        )
        self.assertEqual(
            query_titles(["ドラゴンボールゼット"]),
            ["ドラゴンボールゼット"],
        )

    def test_ensure_webdl_retries_active_limit_then_succeeds(self):
        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        state.save_links = lambda: None
        client = TorBoxClient(settings, state, _StubDirect(), log_fn=lambda _m: None)
        calls = []
        sleeps = []
        progress = []

        def fake_create(_link):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError('HTTP 429: {"success":false,"error":"ACTIVE_LIMIT"}')
            return {"success": True, "data": {"webdownload_id": 42}}

        client.create_webdl = fake_create
        item, web_id = client.ensure_webdl(
            "https://example.com/file",
            progress_cb=lambda ph, pc: progress.append((ph, pc)),
            sleep_fn=sleeps.append,
        )
        self.assertIsNone(item)
        self.assertEqual(web_id, 42)
        self.assertEqual(len(calls), 2)
        self.assertEqual(sleeps, [5])
        self.assertEqual(progress, [("Servidor ocupado, reintentando...", None)])

    def test_ensure_webdl_does_not_retry_other_errors(self):
        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        client = TorBoxClient(settings, state, _StubDirect(), log_fn=lambda _m: None)
        sleeps = []

        for err in ("HTTP 404: Not Found", "HTTP 500: Internal Server Error"):
            calls = []

            def fake_create(_link, msg=err):
                calls.append(1)
                raise RuntimeError(msg)

            client.create_webdl = fake_create
            with self.assertRaises(RuntimeError):
                client.ensure_webdl("https://example.com/file", sleep_fn=sleeps.append)
            self.assertEqual(len(calls), 1)
            self.assertEqual(sleeps, [])

    def test_ensure_webdl_reraises_after_max_retries(self):
        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        client = TorBoxClient(settings, state, _StubDirect(), log_fn=lambda _m: None)
        calls = []
        sleeps = []

        def fake_create(_link):
            calls.append(1)
            raise RuntimeError('HTTP 429: {"success":false,"error":"ACTIVE_LIMIT"}')

        client.create_webdl = fake_create
        with self.assertRaises(RuntimeError):
            client.ensure_webdl(
                "https://example.com/file", max_retries=2, retry_delays=(5, 10), sleep_fn=sleeps.append
            )
        self.assertEqual(len(calls), 3)
        self.assertEqual(sleeps, [5, 10])

    def test_is_stalled_active(self):
        self.assertTrue(
            TorBoxClient.is_stalled_active(
                {"active": True, "download_finished": False, "download_state": "stalled (no seeds)"}
            )
        )
        self.assertTrue(
            TorBoxClient.is_stalled_active(
                {"active": True, "download_finished": False, "download_state": "checking"}
            )
        )
        self.assertTrue(
            TorBoxClient.is_stalled_active(
                {"active": True, "download_finished": False, "download_state": "queued"}
            )
        )
        self.assertFalse(
            TorBoxClient.is_stalled_active(
                {"active": True, "download_finished": False, "download_state": "downloading"}
            )
        )
        self.assertFalse(
            TorBoxClient.is_stalled_active(
                {"active": False, "download_finished": False, "download_state": "failed"}
            )
        )
        self.assertFalse(
            TorBoxClient.is_stalled_active(
                {"active": True, "download_finished": True, "download_state": "stalled"}
            )
        )

    def test_evict_stalled_downloads_only_evicts_stalled_active(self):
        import json as _json

        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        deleted = []

        def fake_get(url, **_kw):
            if "webdl/mylist" in url:
                return _json.dumps(
                    {
                        "data": [
                            {"id": 1, "active": False, "download_finished": False, "download_state": "failed"},
                            {"id": 2, "active": True, "download_finished": False, "download_state": "downloading"},
                            {"id": 3, "active": True, "download_finished": False, "download_state": "stalled"},
                        ]
                    }
                ).encode()
            return _json.dumps({"data": []}).encode()

        def fake_post_json(url, payload, **_kw):
            deleted.append((url, payload))
            return 200, b'{"success":true}'

        client = TorBoxClient(
            settings,
            state,
            _StubDirect(),
            http_get_fn=fake_get,
            http_post_json_fn=fake_post_json,
            log_fn=lambda _m: None,
        )
        evicted = client.evict_stalled_downloads(max_evict=1)
        self.assertEqual(evicted, 1)
        self.assertEqual(len(deleted), 1)
        self.assertIn("controlwebdownload", deleted[0][0])
        self.assertEqual(deleted[0][1], {"webdl_id": 3, "operation": "delete"})

    def test_ensure_webdl_uses_short_sleep_after_evicting_stalled(self):
        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        state.save_links = lambda: None
        client = TorBoxClient(settings, state, _StubDirect(), log_fn=lambda _m: None)
        client.evict_stalled_downloads = lambda max_evict=1: 1
        calls = []
        sleeps = []

        def fake_create(_link):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError('HTTP 429: {"success":false,"error":"ACTIVE_LIMIT"}')
            return {"success": True, "data": {"webdownload_id": 99}}

        client.create_webdl = fake_create
        _, web_id = client.ensure_webdl("https://example.com/file", sleep_fn=sleeps.append)
        self.assertEqual(web_id, 99)
        self.assertEqual(sleeps, [1])

    def test_resolve_fallback_mirror_then_aiostreams_non_bridge(self):
        from webdl_bridge.http_utils import b64e

        settings = load_settings(
            {
                "TORBOX_API": "tb",
                "JACKETT_APIKEY": "jk",
                "INDEXERS": "ix1",
                "AIOSTREAMS_URL": "http://localhost:4000/stremio/u/t",
            }
        )
        state = BridgeState(settings)
        resolver = StreamResolver(settings, state, _StubDirect(), None, None, _StubTorbox(), log_fn=lambda _m: None)

        dead = "https://voe.sx/e/dead"
        alive = "https://streamtape.com/e/alive"
        resolver.streams_for = lambda _mt, _rid, **_kw: [
            {"name": "[TB+] ⚡\nWebDL\ncinehdplus", "url": f"http://localhost:4001/bridge/r/{b64e(dead + '|tt0121220:1:1|tt0121220:1:1')}"},
            {"name": "[TB+] ⚡\nWebDL\ncinehdplus", "url": f"http://localhost:4001/bridge/r/{b64e(alive + '|tt0121220:1:1|tt0121220:1:1')}"},
        ]
        resolver.resolve_async = lambda link, _ctx: (
            ("redirect", "https://cdn.example/alive.mp4") if link == alive else (None, "error")
        )
        kind, target = resolver.resolve_fallback(dead, "tt0121220:1:1", "tt0121220:1:1")
        self.assertEqual((kind, target), ("redirect", "https://cdn.example/alive.mp4"))

        # When all instant bridge mirrors fail, prefer Spanish Perfil 1 torrents over slow hoster downloads
        mf = "https://www.mediafire.com/file/slow.rar/file"
        resolver.streams_for = lambda _mt, _rid, **_kw: [
            {"name": "[TB] ⏳\nWebDL\nlamovie", "url": f"http://localhost:4001/bridge/r/{b64e(mf + '|tt0121220:1:1|tt0121220:1:1')}"},
        ]
        resolver.fetch_aiostreams_streams = lambda _mt, _rid, **_kw: [
            {"url": f"http://localhost:4001/bridge/r/{b64e(dead + '|tt0121220:1:1|tt0121220:1:1')}"},
            {"name": "1080p 🗣️Español 🇲🇽", "url": "https://comet.example/resolve/video.mkv"},
        ]
        kind, target = resolver.resolve_fallback(dead, "tt0121220:1:1", "tt0121220:1:1")
        self.assertEqual((kind, target), ("redirect", "https://comet.example/resolve/video.mkv"))

        # When Perfil 1 only has non-Spanish torrent, prefer Spanish hoster download first
        resolver.fetch_aiostreams_streams = lambda _mt, _rid, **_kw: [
            {"name": "DVDRip 🗣️Inglés 🇺🇸", "url": "https://comet.example/resolve/eng.avi"},
        ]
        resolver.resolve_async = lambda link, _ctx: (None, "downloading:Preparando tu video...") if link == mf else (None, "error")
        kind, target = resolver.resolve_fallback(dead, "tt0121220:1:1", "tt0121220:1:1")
        self.assertEqual((kind, target), (None, "downloading:Preparando tu video..."))

        # When hoster download also fails, fall back to non-Spanish Perfil 1 torrent
        resolver.resolve_async = lambda _link, _ctx: (None, "error")
        kind, target = resolver.resolve_fallback(dead, "tt0121220:1:1", "tt0121220:1:1")
        self.assertEqual((kind, target), ("redirect", "https://comet.example/resolve/eng.avi"))

        # When Perfil 1 also returns nothing, fall back to slow hoster download
        resolver.fetch_aiostreams_streams = lambda _mt, _rid, **_kw: []
        resolver.resolve_async = lambda link, _ctx: (None, "downloading:Preparando tu video...") if link == mf else (None, "error")
        kind, target = resolver.resolve_fallback(dead, "tt0121220:1:1", "tt0121220:1:1")
        self.assertEqual((kind, target), (None, "downloading:Preparando tu video..."))

    def test_resolve_fallback_uses_aiostreams_fallback_url(self):
        settings = load_settings(
            {
                "TORBOX_API": "tb",
                "JACKETT_APIKEY": "jk",
                "INDEXERS": "ix1",
                "AIOSTREAMS_URL": "http://localhost:4000/stremio/main/tok",
                "AIOSTREAMS_FALLBACK_URL": "http://localhost:4000/stremio/nobridge/tok",
            }
        )
        state = BridgeState(settings)
        resolver = StreamResolver(settings, state, _StubDirect(), None, None, _StubTorbox(), log_fn=lambda _m: None)
        resolver.streams_for = lambda _mt, _rid: []
        seen_urls = []

        def fake_fetch(_mt, _rid, *, base_url=None):
            seen_urls.append(base_url)
            return [{"url": "https://comet.example/resolve/fallback.mkv"}]

        resolver.fetch_aiostreams_streams = fake_fetch
        kind, target = resolver.resolve_fallback("https://voe.sx/e/dead", "tt0121220:1:1", "tt0121220:1:1")
        self.assertEqual(seen_urls, ["http://localhost:4000/stremio/nobridge/tok"])
        self.assertEqual((kind, target), ("redirect", "https://comet.example/resolve/fallback.mkv"))

    def test_ensure_webdl_rate_limit_exceeded_activates_cooldown(self):
        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        client = TorBoxClient(
            settings, state, _StubDirect(), log_fn=lambda _m: None, rate_limit_cooldown=60
        )
        calls = []

        def fake_create(_link):
            calls.append(1)
            raise RuntimeError('HTTP 429: {"success":false,"error":"RATE_LIMIT_EXCEEDED"}')

        client.create_webdl = fake_create
        with self.assertRaises(RuntimeError):
            client.ensure_webdl("https://example.com/1")
        with self.assertRaises(RuntimeError) as ctx:
            client.ensure_webdl("https://example.com/2")
        self.assertIn("cooldown active", str(ctx.exception))
        self.assertEqual(len(calls), 1)

    def test_streams_for_empty_falls_back_to_aiostreams_fallback_url(self):
        import time as _time
        from webdl_bridge.http_utils import b64e

        settings = load_settings(
            {
                "TORBOX_API": "tb",
                "JACKETT_APIKEY": "jk",
                "INDEXERS": "ix1",
                "AIOSTREAMS_URL": "http://localhost:4000/stremio/main/tok",
                "AIOSTREAMS_FALLBACK_URL": "http://localhost:4000/stremio/p1/tok",
            }
        )
        state = BridgeState(settings)
        state.stream_cache[("movie", "tt0133093")] = (_time.time(), [], None)

        class _StubMeta:
            def cinemeta_meta(self, _mt, _id):
                return {"name": "The Matrix", "original_name": "The Matrix", "year": "1999"}

        resolver = StreamResolver(
            settings, state, _StubDirect(), _StubMeta(), None, _StubTorbox(), log_fn=lambda _m: None
        )
        seen = []

        def fake_fetch(mt, rid, *, base_url=None):
            seen.append((mt, rid, base_url))
            return [
                {"url": f"http://localhost:4001/bridge/r/{b64e('https://voe.sx/e/x|tt0133093|tt0133093')}"},
                {"url": "https://comet.example/resolve/matrix.mkv"},
            ]

        resolver.fetch_aiostreams_streams = fake_fetch
        out = resolver.streams_for("movie", "tt0133093")
        self.assertEqual(seen, [("movie", "tt0133093", "http://localhost:4000/stremio/p1/tok")])
        self.assertEqual(out, [{"url": "https://comet.example/resolve/matrix.mkv"}])

    def test_item_matches_request_rejects_remake_years_for_season_1(self):
        from webdl_bridge.torznab import item_matches_request

        titles = ["The Office", "La Oficina"]
        self.assertFalse(
            item_matches_request(
                {"title": "La oficina (2026) S01E01 1080p Latino", "link": "https://x/a", "cats": ["5000"]},
                "series",
                titles,
                "2005",
                season=1,
            )
        )
        self.assertFalse(
            item_matches_request(
                {"title": "La oficina (2024) S01E01 1080p Latino", "link": "https://x/b", "cats": ["5000"]},
                "series",
                titles,
                "2005",
                season=1,
            )
        )
        self.assertTrue(
            item_matches_request(
                {"title": "La Oficina (2005) S01E01 1080p Latino", "link": "https://x/c", "cats": ["5000"]},
                "series",
                titles,
                "2005",
                season=1,
            )
        )
        self.assertTrue(
            item_matches_request(
                {"title": "The Office (2013) S09E01 1080p Latino", "link": "https://x/d", "cats": ["5000"]},
                "series",
                titles,
                "2005",
                season=9,
            )
        )

    def test_render_placeholder_uses_thread_id_and_short_duration(self):
        import os
        import threading
        from unittest import mock

        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        resolver = StreamResolver(
            settings, state, _StubDirect(), None, None, _StubTorbox(), log_fn=lambda _m: None
        )
        captured = {}

        def fake_run(cmd, check, timeout):
            captured["cmd"] = cmd
            captured["timeout"] = timeout
            with open(cmd[-1], "wb") as f:
                f.write(b"mp4")

        with mock.patch("webdl_bridge.resolver.subprocess.run", side_effect=fake_run):
            out = resolver.render_placeholder("https://example.com/unique-ph-test", "Preparando...")
        self.addCleanup(lambda: os.path.exists(out) and os.unlink(out))
        cmd = captured["cmd"]
        tmp_path = cmd[-1]
        self.assertIn(f".{threading.get_ident()}.tmp.mp4", tmp_path)
        self.assertIn("color=c=0x101018:s=1280x720:r=0.2:d=60", cmd)
        self.assertEqual(captured["timeout"], 20)

    def test_do_resolve_aborts_and_deletes_stalled_zero_progress_webdl(self):
        from unittest import mock

        settings = load_settings(
            {
                "TORBOX_API": "tb",
                "JACKETT_APIKEY": "jk",
                "INDEXERS": "ix1",
                "WEBDL_STALL_TIMEOUT": "1",
                "BG_RESOLVE_TIMEOUT": "10",
            }
        )
        state = BridgeState(settings)
        torbox = _StubTorbox()
        torbox.is_resolver = lambda _link: False
        torbox.ensure_webdl = lambda _link, progress_cb=None: (
            {"id": 777, "download_state": "downloading", "progress": 0, "download_speed": 0, "size": 100},
            777,
        )
        torbox.webdl_ready = lambda _item: False
        torbox.delete_webdl = mock.Mock(return_value=True)
        direct = _StubDirect()
        direct.try_direct = lambda _link: None
        resolver = StreamResolver(
            settings, state, direct, None, None, torbox, log_fn=lambda _m: None
        )
        t_seq = iter([0.0, 0.0, 0.1, 2.0, 2.0, 2.0])
        with mock.patch("webdl_bridge.resolver.time.time", side_effect=lambda: next(t_seq, 2.0)):
            with self.assertRaises(TimeoutError) as ctx:
                resolver.do_resolve("https://mega.nz/file/stalled")
        self.assertIn("stalled at 0%", str(ctx.exception))
        torbox.delete_webdl.assert_called_once_with(777)

    def test_audio_lang_rank_classifies_latino_neutral_and_sub(self):
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 BLU-RAY 720P.español latino.MEGA"), 0)
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 HD Latino VOE"), 0)
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 Dual Audio"), 0)
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 1080p"), 1)
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 BDRIP.japonés.sub.MEGA"), 2)
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 subtitulado"), 2)
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 VOSE"), 2)
        self.assertEqual(StreamResolver._audio_lang_rank("FMA S01E01 sub español"), 2)

    def test_resolve_fallback_prefers_latino_download_over_cached_sub(self):
        from webdl_bridge.http_utils import b64e

        settings = load_settings(
            {"TORBOX_API": "tb", "JACKETT_APIKEY": "jk", "INDEXERS": "ix1"}
        )
        state = BridgeState(settings)
        resolver = StreamResolver(
            settings, state, _StubDirect(), None, None, _StubTorbox(), log_fn=lambda _m: None
        )
        sub_link = "https://mega.nz/file/sub_cached"
        lat_link = "https://mega.nz/file/latino_dl"
        resolver.streams_for = lambda _mt, _rid, **_kw: [
            {
                "name": "[TB+] ⚡\nWebDL\nlamovie",
                "behaviorHints": {"filename": "FMA.S01E01.BDRIP.japonés.sub.MEGA-LaMovie"},
                "url": f"http://localhost:4001/bridge/r/{b64e(sub_link + '|tt1355642:1:1|tt1355642:1:1')}",
            },
            {
                "name": "[TB] ⏳\nWebDL\nlamovie",
                "behaviorHints": {"filename": "FMA.S01E01.BLU-RAY 720P.español latino.MEGA-LaMovie"},
                "url": f"http://localhost:4001/bridge/r/{b64e(lat_link + '|tt1355642:1:1|tt1355642:1:1')}",
            },
        ]
        resolver.fetch_aiostreams_streams = lambda _mt, _rid, **_kw: []
        resolver.resolve_async = lambda link, _ctx: (
            (None, "downloading:Preparando...") if link == lat_link else ("redirect", "https://cdn/sub.mp4")
        )
        kind, target = resolver.resolve_fallback("https://voe.sx/e/dead", "tt1355642:1:1", "tt1355642:1:1")
        self.assertEqual((kind, target), (None, "downloading:Preparando..."))

        # When latino download fails, fall back to subbed stream
        resolver.resolve_async = lambda link, _ctx: (
            ("redirect", "https://cdn/sub.mp4") if link == sub_link else (None, "error")
        )
        kind, target = resolver.resolve_fallback("https://voe.sx/e/dead", "tt1355642:1:1", "tt1355642:1:1")
        self.assertEqual((kind, target), ("redirect", "https://cdn/sub.mp4"))


if __name__ == "__main__":
    unittest.main()
