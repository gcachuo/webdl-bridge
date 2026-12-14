"""Unit tests for META_EPISODE_GROUPS and MetaClient episode group overrides."""

import json
import unittest

from webdl_bridge.config import _env_episode_groups, load_settings
from webdl_bridge.meta import MetaClient
from webdl_bridge.resolver import StreamResolver
from webdl_bridge.state import BridgeState


def _base_env():
    return {
        "TORBOX_API": "tb",
        "JACKETT_APIKEY": "jk",
        "INDEXERS": "ix1",
        "TMDB_API": "tmdb_key",
        "META_EPISODE_GROUPS": "tt0115200=grp123:2,tmdb:537=grp123:2",
    }


class TestMetaEpisodeGroups(unittest.TestCase):
    def test_env_parser(self):
        parsed = _env_episode_groups(
            {"META_EPISODE_GROUPS": " tt0115200 = grp1:20 , tmdb:99 = grp2 "},
            "META_EPISODE_GROUPS",
        )
        self.assertEqual(parsed, {"tt0115200": ("grp1", 20), "tmdb:99": ("grp2", None)})

    def test_chunking_sanitize_and_next_episode(self):
        settings = load_settings(_base_env())
        state = BridgeState(settings, log_fn=lambda *_: None)

        eg_payload = {
            "groups": [
                {
                    "order": 1,
                    "episodes": [
                        {"order": 1, "name": "Seg 1", "runtime": 12, "overview": "O1", "air_date": "1996-10-07", "still_path": "/s1.jpg"},
                        {"order": 2, "name": "Seg 2", "runtime": 12, "overview": "O2", "air_date": "1996-10-07", "still_path": "/s2.jpg"},
                        {"order": 3, "name": "Seg 3", "runtime": 11, "overview": "O3", "air_date": "1996-10-09", "still_path": "/s3.jpg"},
                        {"order": 4, "name": "Seg 4", "runtime": 11, "overview": "O4", "air_date": "1996-10-09", "still_path": "/s4.jpg"},
                        {"order": 5, "name": "Spec 5", "runtime": 25, "overview": "O5", "air_date": "1996-12-14", "still_path": "/s5.jpg"},
                    ],
                },
                {
                    "order": 2,
                    "episodes": [
                        {"order": 1, "name": "Seg 6", "runtime": 11, "overview": "O6", "air_date": "1997-01-01", "still_path": "/s6.jpg"},
                        {"order": 2, "name": "Seg 7", "runtime": 11, "overview": "O7", "air_date": "1997-01-01", "still_path": "/s7.jpg"},
                    ],
                },
            ]
        }

        def fake_get(url, timeout=10, headers=None):
            if "/tv/episode_group/grp123" in url:
                return json.dumps(eg_payload).encode("utf-8")
            if "/find/tt0115200" in url:
                return json.dumps({"tv_results": [{"id": 537, "name": "Hey Arnold!", "first_air_date": "1996-10-07"}]}).encode("utf-8")
            raise AssertionError(f"unexpected url: {url}")

        meta = MetaClient(settings, state, http_get_fn=fake_get, log_fn=lambda *_: None)
        raw_meta = json.dumps({
            "meta": {
                "id": "tt0115200",
                "imdb_id": "tt0115200",
                "videos": [
                    {"id": "tt0115200:0:1", "season": 0, "episode": 1, "name": "Pilot"},
                    {"id": "tt0115200:1:1", "season": 1, "episode": 1, "name": "Old"},
                ],
            }
        }).encode("utf-8")

        out = json.loads(meta.sanitize_series_meta_bytes(raw_meta, req_id="tt0115200"))
        vids = out["meta"]["videos"]
        self.assertEqual(len(vids), 5)  # 1 special + 4 chunked (2+2)
        self.assertEqual(vids[0]["season"], 0)
        self.assertEqual([(v["season"], v["episode"], v["name"]) for v in vids[1:]], [
            (1, 1, "Seg 1 / Seg 2"),
            (1, 2, "Seg 3 / Seg 4"),
            (2, 1, "Spec 5"),
            (2, 2, "Seg 6 / Seg 7"),
        ])

        ep_map, pt, rt = meta.build_paired_episode_map(
            [{"episode_number": i, "runtime": 12} for i in range(1, 5)],
            series_ids=("tt0115200",),
        )
        self.assertEqual((pt, rt), (2, 4))
        self.assertEqual(ep_map[2], 2)

        resolver = StreamResolver(settings, state, torbox=None, meta=meta, torznab=None, direct=None, log_fn=lambda *_: None)
        self.assertEqual(resolver.resolve_next_episode_id("tt0115200:1:1"), "tt0115200:1:2")
        self.assertEqual(resolver.resolve_next_episode_id("tt0115200:1:2"), "tt0115200:2:1")
        self.assertIsNone(resolver.resolve_next_episode_id("tt0115200:2:2"))
        state.shutdown(wait=False)


if __name__ == "__main__":
    unittest.main()
