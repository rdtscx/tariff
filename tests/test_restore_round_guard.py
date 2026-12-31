#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""「收敛残留分片不得复活旧轮次」回归测试。

背景：collapse_round_history 把同一抓取轮次的多条摘要合并成一条后，被合并
记录的详情分片仍留在 <site>/data/hist/ 里。build_site 的兜底逻辑原先按目录
全量扫描「摘要缺失但分片还在」的 ts 并补回历史，于是每次构建都可能把已收敛
的轮次复活成多条刷屏记录，与「每轮次只出现一条变化历史」冲突。

覆盖：
  - restorable_ts 纯函数：整轮缺失才恢复、同轮已有记录不恢复、同轮多候选只留一条
  - build_site._restore_history_from_shards 集成：残留分片不复活、整轮误删仍可补救
"""
import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "scripts"), os.path.join(ROOT, "pipelines")]
from round_history import restorable_ts, round_key, shard_name  # noqa: E402
from site_compact import pack_shard  # noqa: E402
import build_site  # noqa: E402


def dump(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))


def details(name="A"):
    return {"quanguo": {"added_details": {name: {"编号": "JT1"}}}}


class TestRestorableTs(unittest.TestCase):
    def test_01_whole_round_missing_can_restore(self):
        have = {"2026-12-22 10:05:00"}
        cand = ["2026-12-22 04:30:00", "2026-12-22 16:30:00"]
        self.assertEqual(restorable_ts(have, cand), cand)

    def test_02_same_round_shard_never_revives(self):
        have = {"2026-12-22 10:05:00"}
        # 10:38 与 10:05 同属一个 4 小时轮次，属于收敛残留
        cand = ["2026-12-22 10:38:01", "2026-12-22 11:59:59"]
        self.assertEqual(restorable_ts(have, cand), [])
        self.assertEqual(round_key("2026-12-22 10:38:01"),
                         round_key("2026-12-22 10:05:00"))

    def test_03_multiple_candidates_in_one_round_keep_one(self):
        have = set()
        cand = ["2026-12-22 08:15:00", "2026-12-22 09:40:00",
                "2026-12-22 13:05:00"]
        out = restorable_ts(have, cand)
        self.assertEqual(out, ["2026-12-22 08:15:00", "2026-12-22 13:05:00"])
        self.assertEqual(len({round_key(t) for t in out}), len(out))

    def test_04_unparsable_ts_ignored(self):
        self.assertEqual(restorable_ts(set(), ["garbage", "2026-12-22 08:15:00"]),
                         ["2026-12-22 08:15:00"])

    def test_05_dict_of_ts_to_filename_is_accepted(self):
        # build_site 里传入的是 candidates={ts: 文件名}，按 key 迭代
        have = {"2026-12-22 10:05:00"}
        cand = {"2026-12-22 10:38:01": "2026-12-22-10-38-01.json",
                "2026-12-22 16:15:00": "2026-12-22-16-15-00.json"}
        self.assertEqual(restorable_ts(have, cand), ["2026-12-22 16:15:00"])


class TestRestoreFromShards(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="restore-guard-")
        self.data = os.path.join(self.tmp, "data")
        self.hist_dir = os.path.join(self.data, "hist")
        os.makedirs(self.hist_dir)

    def tearDown(self):
        import shutil
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _shard(self, ts, name="A", packed=False):
        fn = shard_name(ts)
        obj = pack_shard(details(name)) if packed else details(name)
        dump(os.path.join(self.hist_dir, fn), obj)
        return fn

    def test_01_converged_round_residue_not_revived(self):
        history = [{"ts": "2026-12-22 10:05:00", "quanguo": {"added": 1}}]
        self._shard("2026-12-22 10:38:01", "残片A")
        self._shard("2026-12-22 11:20:00", "残片B")
        out = build_site._restore_history_from_shards(history, self.data)
        self.assertEqual([r["ts"] for r in out], ["2026-12-22 10:05:00"])
        self.assertEqual(len({round_key(r["ts"]) for r in out}), len(out))

    def test_02_whole_round_still_recovered(self):
        history = [{"ts": "2026-12-22 10:05:00", "quanguo": {"added": 1}}]
        self._shard("2026-12-22 16:15:00", "补回A", packed=True)
        out = build_site._restore_history_from_shards(history, self.data)
        self.assertEqual(len(out), 2)
        rec = [r for r in out if r["ts"] == "2026-12-22 16:15:00"][0]
        self.assertTrue(rec.get("recovered"))
        self.assertEqual(rec["quanguo"]["added"], 1)
        self.assertEqual(len({round_key(r["ts"]) for r in out}), 2)

    def test_03_empty_shard_skipped(self):
        dump(os.path.join(self.hist_dir, shard_name("2026-12-22 08:15:00")), {})
        out = build_site._restore_history_from_shards([], self.data)
        self.assertEqual(out, [])

    def test_04_mixed_residue_and_real_loss(self):
        history = [{"ts": "2026-12-22 10:05:00"}, {"ts": "2026-12-22 12:30:00"}]
        self._shard("2026-12-22 10:38:01", "残片A")
        self._shard("2026-12-22 13:10:00", "残片B")
        self._shard("2026-12-22 04:15:00", "补回A")
        out = build_site._restore_history_from_shards(history, self.data)
        rounds = [round_key(r["ts"]) for r in out]
        self.assertEqual(len(rounds), len(set(rounds)))
        self.assertEqual(len(out), 3)
        self.assertIn("2026-12-22 04:15:00", [r["ts"] for r in out])
        self.assertNotIn("2026-12-22 10:38:01", [r["ts"] for r in out])
        self.assertNotIn("2026-12-22 13:10:00", [r["ts"] for r in out])


if __name__ == "__main__":
    unittest.main(verbosity=2)
