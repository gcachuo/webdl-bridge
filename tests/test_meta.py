"""Unit tests for META_EPISODE_GROUPS and MetaClient episode group overrides."""

import json
import unittest

from webdl_bridge.config import _env_episode_groups, _env_split_double_ids, load_settings
from webdl_bridge.meta import MetaClient, split_long_merged_episodes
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


class TestSplitDoubleEpisodes(unittest.TestCase):
    def test_env_split_double_ids_parser(self):
        parsed = _env_split_double_ids(
            {"META_SPLIT_DOUBLE_IDS": "tt0386676:3;4, tmdb:2316:3;5, tt9999999"},
            "META_SPLIT_DOUBLE_IDS",
        )
        self.assertEqual(parsed, {"tt0386676": {3, 4}, "tmdb:2316": {3, 5}, "tt9999999": None})

    def test_split_long_merged_episodes_by_runtime(self):
        vids = []
        for i in range(1, 24):
            rt = "42min" if i == 10 else ("43min" if i == 23 else "22min")
            name = "A Benihana Christmas" if i == 10 else ("The Job" if i == 23 else f"Ep {i}")
            vids.append({"id": f"tt0386676:3:{i}", "season": 3, "episode": i, "number": i, "name": name, "runtime": rt})

        # Disabled by default
        self.assertIsNone(split_long_merged_episodes(vids, 3, "tt0386676", split_double_by_runtime=False))

        # Enabled: 23 -> 25 episodes
        out = split_long_merged_episodes(vids, 3, "tt0386676", split_double_by_runtime=True)
        self.assertIsNotNone(out)
        self.assertEqual(len(out), 25)
        self.assertEqual(out[9]["name"], "A Benihana Christmas (Parte 1)")
        self.assertEqual(out[10]["name"], "A Benihana Christmas (Parte 2)")
        self.assertEqual(out[11]["name"], "Ep 11")
        self.assertEqual(out[11]["id"], "tt0386676:3:12")
        self.assertEqual(out[23]["name"], "The Job (Parte 1)")
        self.assertEqual(out[24]["name"], "The Job (Parte 2)")

    def test_split_double_relative_median_threshold(self):
        # S07-like sitcom (median 23m in upstream): 37m splits into 2, 31m extended does NOT
        sitcom = [
            {"id": f"tt0386676:7:{i}", "season": 7, "episode": i, "number": i, "name": f"Ep {i}",
             "runtime": "37min" if i == 2 else ("31min" if i == 3 else "23min")}
            for i in range(1, 8)
        ]
        out = split_long_merged_episodes(sitcom, 7, "tt0386676", split_double_by_runtime=True)
        self.assertEqual(len(out), 8)
        self.assertEqual(out[1]["name"], "Ep 2 (Parte 1)")
        self.assertEqual(out[2]["name"], "Ep 2 (Parte 2)")
        self.assertEqual(out[3]["name"], "Ep 3")

        # Drama (median 45m): 90m splits into 2, 60m does NOT
        drama = [
            {"id": f"tt0000001:1:{i}", "season": 1, "episode": i, "number": i, "name": f"Ep {i}",
             "runtime": "90min" if i == 2 else ("60min" if i == 3 else "45min")}
            for i in range(1, 8)
        ]
        out_d = split_long_merged_episodes(drama, 1, "tt0000001", split_double_by_runtime=True)
        self.assertEqual(len(out_d), 8)
        self.assertEqual(out_d[1]["name"], "Ep 2 (Parte 1)")
        self.assertEqual(out_d[2]["name"], "Ep 2 (Parte 2)")
        self.assertEqual(out_d[3]["name"], "Ep 3")


if __name__ == "__main__":
    unittest.main()
