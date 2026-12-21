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


if __name__ == "__main__":
    unittest.main()
