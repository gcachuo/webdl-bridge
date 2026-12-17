"""Unit tests for StreamResolver permanent error classification and failed-mirror ranking."""

import unittest

from webdl_bridge.config import load_settings
from webdl_bridge.resolver import StreamResolver
from webdl_bridge.state import BridgeState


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


if __name__ == "__main__":
    unittest.main()
