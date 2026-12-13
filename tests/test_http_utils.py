"""Unit tests for DRY/DIP helpers: parse_https_url, http_get_deadline, load_settings, net_guard, and BridgeApp isolation."""

import socket
import sys
from pathlib import Path
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from webdl_bridge.app import BridgeApp
from webdl_bridge.config import load_settings
from webdl_bridge.direct.net_guard import is_public_fqdn, is_public_host_dns
from webdl_bridge.http_utils import (
    DeadlineExceeded,
    http_get_deadline,
    parse_https_url,
    safe_log_host,
)


class TestHttpUtils(unittest.TestCase):
    def test_parse_https_url_flags(self):
        self.assertIsNotNone(parse_https_url("https://example.com/a?x=1"))
        self.assertIsNotNone(parse_https_url("https://example.com:443/a"))
        self.assertIsNone(parse_https_url("http://example.com/a"))
        self.assertIsNone(parse_https_url("https://u:p@example.com/a"))
        self.assertIsNone(parse_https_url("https://example.com:8443/a"))
        self.assertIsNone(parse_https_url("https://example.com/a#frag"))
        self.assertIsNone(parse_https_url("https://example.com/a?x=1", allow_query=False))
        self.assertIsNone(parse_https_url("https://example.com/a b", check_bad_chars=True))
        self.assertIsNotNone(parse_https_url("https://example.com/a b", check_bad_chars=False))
        self.assertIsNone(parse_https_url(""))
        self.assertIsNone(parse_https_url(None))

    def test_http_get_deadline_respects_clock_and_cap(self):
        calls = []

        def fake_get(url, timeout, max_bytes, headers=None):
            calls.append((url, timeout, max_bytes, headers))
            return 200, {}, b"ok"

        st, _, body = http_get_deadline(
            "https://example.com/x",
            deadline=100.0,
            max_bytes=128,
            cap_timeout=10,
            http_get_fn=fake_get,
            clock=lambda: 50.0,
        )
        self.assertEqual((st, body), (200, b"ok"))
        self.assertEqual(calls[0][1], 10)

        with self.assertRaises(DeadlineExceeded):
            http_get_deadline(
                "https://example.com/x",
                deadline=100.0,
                max_bytes=128,
                http_get_fn=fake_get,
                clock=lambda: 100.0,
            )

    def test_safe_log_host_sanitizes(self):
        self.assertEqual(safe_log_host("https://evil\x1b[31m.com/x"), "?")
        self.assertEqual(safe_log_host("https://evil reason=ok.com/x"), "evil?reason?ok.com")
        self.assertEqual(safe_log_host("https://cdn.example.com/x"), "cdn.example.com")


class TestDIPAndIsolation(unittest.TestCase):
    def test_load_settings_from_isolated_dict(self):
        s = load_settings({
            "TORBOX_API": "tb_key",
            "JACKETT_APIKEY": "jk_key",
            "INDEXERS": "idx1, idx2",
            "WEBDL_DIRECT_HOSTERS": "voe.sx",
        })
        self.assertEqual(s.torbox_api, "tb_key")
        self.assertEqual(s.indexers, ["idx1", "idx2"])
        self.assertEqual(s.active_direct, {"voe.sx"})

    def test_is_public_host_dns_injected_resolver(self):
        self.assertTrue(
            is_public_host_dns(
                "cdn.example.com",
                resolver=lambda h, p, type=None: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
            )
        )
        self.assertFalse(
            is_public_host_dns(
                "cdn.example.com",
                resolver=lambda h, p, type=None: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))],
            )
        )
        self.assertTrue(is_public_fqdn("allisonargueworker.com", {"voe.sx"}))
        self.assertFalse(is_public_fqdn("voe.sx", {"voe.sx"}))

    def test_bridge_app_instances_are_isolated(self):
        a = BridgeApp.from_env({"TORBOX_API": "a", "JACKETT_APIKEY": "a", "INDEXERS": "a"})
        b = BridgeApp.from_env({"TORBOX_API": "b", "JACKETT_APIKEY": "b", "INDEXERS": "b"})
        self.addCleanup(a.shutdown)
        self.addCleanup(b.shutdown)
        a.state.direct_cache["k"] = {"url": "https://x", "valid_until": 9999999999}
        self.assertNotIn("k", b.state.direct_cache)

    def test_resolve_async_timeout_returns_downloading_prefix(self):
        import threading
        app = BridgeApp.from_env({"TORBOX_API": "a", "JACKETT_APIKEY": "a", "INDEXERS": "a", "RESOLVE_FAILFAST": "0"})
        self.addCleanup(app.shutdown)
        ev = threading.Event()
        with mock.patch.object(app.resolver, "start_resolve", return_value=ev):
            kind, target = app.resolver.resolve_async("https://mega.nz/file/abc", "1:1")
        self.assertIsNone(kind)
        self.assertTrue(target.startswith("downloading:"), target)

    def test_pick_episode_and_pick_extracted_pack(self):
        import os, tempfile, shutil
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        app = BridgeApp.from_env({"TORBOX_API": "a", "JACKETT_APIKEY": "a", "INDEXERS": "a", "DATA_DIR": tmp})
        self.addCleanup(app.shutdown)
        ed = app.torbox.extract_dir("42")
        os.makedirs(ed, exist_ok=True)
        for fn in ("Show.S01E01.mp4", "Show.S01E02.mp4"):
            with open(os.path.join(ed, fn), "wb") as f:
                f.write(b"x" * 10)
        kind, info = app.resolver.pick_extracted("42", ["Show.S01E01.mp4", "Show.S01E02.mp4"], "1:2")
        self.assertEqual(kind, "file")
        self.assertEqual(info[1], "Show.S01E02.mp4")

        kind2, err2 = app.resolver.pick_extracted("42", ["Show.S01E01.mp4", "Show.S01E02.mp4"], "1:99")
        self.assertIsNone(kind2)
        self.assertEqual(err2, "episode-not-in-pack")

    def test_parse_ep_ctx_roundtrip(self):
        from webdl_bridge.resolver import StreamResolver
        self.assertEqual(StreamResolver.parse_ep_ctx("tt1234:1:2"), (1, 2, None))
        self.assertEqual(StreamResolver.parse_ep_ctx("1:2"), (1, 2, None))
        self.assertEqual(StreamResolver.parse_ep_ctx("tt1234:1:3~2/13/26"), (1, 3, (2, 13, 26)))
        self.assertEqual(StreamResolver.parse_ep_ctx("1:3~2/13/26"), (1, 3, (2, 13, 26)))
