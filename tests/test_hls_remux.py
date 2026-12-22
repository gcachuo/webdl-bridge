import hashlib
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

from webdl_bridge.resolver import StreamResolver


def _make_resolver(scratch_dir, hls_remux_enabled=True, hls_remux_timeout=180):
    settings = SimpleNamespace(
        scratch_dir=scratch_dir,
        hls_remux_enabled=hls_remux_enabled,
        hls_remux_timeout=hls_remux_timeout,
        extract_ttl=3600,
    )
    state = SimpleNamespace(
        lock=mock.MagicMock(),
        failed={},
        links={},
    )
    state.lock.__enter__ = mock.Mock(return_value=None)
    state.lock.__exit__ = mock.Mock(return_value=False)
    direct = mock.Mock()
    torbox = mock.Mock()
    return StreamResolver(
        settings=settings,
        state=state,
        direct=direct,
        torbox=torbox,
        meta=mock.Mock(),
        torznab=mock.Mock(),
        http_get_fn=mock.Mock(),
        log_fn=mock.Mock(),
    )


class TestHlsRemux(unittest.TestCase):
    def test_cache_hit_skips_ffmpeg(self):
        with tempfile.TemporaryDirectory() as tmp:
            link = "https://voe.sx/e/abc123"
            hls_url = "https://cdn.example/master.m3u8"
            key = hashlib.sha256(link.encode()).hexdigest()[:16]
            hls_dir = os.path.join(tmp, "hls")
            os.makedirs(hls_dir, exist_ok=True)
            fpath = os.path.join(hls_dir, f"{key}.mp4")
            with open(fpath, "wb") as f:
                f.write(b"fake-mp4-data")

            resolver = _make_resolver(tmp)
            with mock.patch("webdl_bridge.resolver.subprocess.run") as m_run:
                res = resolver.remux_hls_to_mp4(link, hls_url)
                m_run.assert_not_called()
            self.assertEqual(res, (key, f"{key}.mp4", fpath, len(b"fake-mp4-data")))

    def test_remux_success_writes_atomic_mp4(self):
        with tempfile.TemporaryDirectory() as tmp:
            link = "https://voe.sx/e/def456"
            hls_url = "https://cdn.example/master.m3u8"
            key = hashlib.sha256(link.encode()).hexdigest()[:16]
            expected_path = os.path.join(tmp, "hls", f"{key}.mp4")

            def fake_run(cmd, timeout, check):
                part_path = cmd[-1]
                self.assertTrue(part_path.endswith(".part"))
                with open(part_path, "wb") as f:
                    f.write(b"remuxed-mp4")
                return SimpleNamespace(returncode=0)

            resolver = _make_resolver(tmp)
            with mock.patch("webdl_bridge.resolver.subprocess.run", side_effect=fake_run) as m_run:
                res = resolver.remux_hls_to_mp4(link, hls_url)
                m_run.assert_called_once()
            self.assertEqual(res, (key, f"{key}.mp4", expected_path, len(b"remuxed-mp4")))
            self.assertTrue(os.path.isfile(expected_path))
            self.assertFalse(os.path.exists(expected_path + ".part"))

    def test_remux_failure_cleans_part_and_returns_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            link = "https://voe.sx/e/ghi789"
            hls_url = "https://cdn.example/master.m3u8"
            key = hashlib.sha256(link.encode()).hexdigest()[:16]
            part_path = os.path.join(tmp, "hls", f"{key}.mp4.part")

            def fake_run(cmd, timeout, check):
                with open(cmd[-1], "wb") as f:
                    f.write(b"partial")
                return SimpleNamespace(returncode=1)

            resolver = _make_resolver(tmp)
            with mock.patch("webdl_bridge.resolver.subprocess.run", side_effect=fake_run):
                res = resolver.remux_hls_to_mp4(link, hls_url)
            self.assertIsNone(res)
            self.assertFalse(os.path.exists(part_path))

    def test_skip_when_disabled_or_no_scratch(self):
        link = "https://voe.sx/e/jkl000"
        hls_url = "https://cdn.example/master.m3u8"
        with mock.patch("webdl_bridge.resolver.subprocess.run") as m_run:
            r_disabled = _make_resolver("/tmp", hls_remux_enabled=False)
            self.assertIsNone(r_disabled.remux_hls_to_mp4(link, hls_url))
            r_noscratch = _make_resolver("", hls_remux_enabled=True)
            self.assertIsNone(r_noscratch.remux_hls_to_mp4(link, hls_url))
            m_run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
