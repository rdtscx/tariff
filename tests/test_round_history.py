#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""「按抓取轮次汇总」回归测试。

覆盖：轮次归桶、板块/记录/分片合并、历史遗留收敛幂等、worker 轮次判定，
以及临时 git 仓库里的端到端「一轮多省产物 → 一条变化历史 + 一次提交」。
"""
import datetime
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "scripts"), os.path.join(ROOT, "pipelines")]
from round_history import (  # noqa: E402
    round_key, merge_block, merge_records, merge_shards, collapse_history,
    shard_name, history_version, history_recent,
)
from site_compact import unpack_shard, pack_shard  # noqa: E402


def sh(args, cwd=None):
    r = subprocess.run(args, cwd=cwd, text=True, capture_output=True)
    if r.returncode:
        raise AssertionError("命令失败 %s: %s" % (" ".join(args), (r.stderr or r.stdout)[-800:]))
    return r.stdout


def dump(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))


def load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


class TestRoundPure(unittest.TestCase):
    def test_round_key_two_hour_buckets(self):
        self.assertEqual(round_key("2026-12-22 02:01:31"), round_key("2026-12-22 03:59:59"))
        self.assertNotEqual(round_key("2026-12-22 03:59:59"), round_key("2026-12-22 04:00:00"))
        # 主站北京时间与子站 UTC 相差 8 小时，恰为轮次跨度整数倍，分组边界一致
        self.assertEqual(round_key("2026-12-22 10:01:31") - round_key("2026-12-22 02:01:31"), 2)
        self.assertIsNone(round_key("bad"))

    def test_merge_block_dedup_names_and_provs(self):
        a = {"added": 2, "added_names": ["A", "B"],
             "removed_provs": {"X": ["anhui", "hunan"]},
             "added_details": {"A": {"fields": {"f": 1}}}, "note": "baseline"}
        b = {"added": 3, "added_names": ["B", "C"],
             "removed_provs": {"X": ["hunan", "beijing"]},
             "added_details": {"C": {"fields": {"f": 2}}}}
        out = merge_block(dict(a), b)
        self.assertEqual(out["added"], 3)
        self.assertEqual(out["added_names"], ["A", "B", "C"])
        self.assertEqual(out["removed_provs"], {"X": ["anhui", "hunan", "beijing"]})
        self.assertEqual(set(out["added_details"]), {"A", "C"})
        self.assertNotIn("note", out)

    def test_merge_records_to_one(self):
        recs = [
            {"ts": "2026-12-22 02:01:01", "beijing": {"added": 1, "added_names": ["BJ"]},
             "quanguo": {"removed": 1, "removed_names": ["JT"],
                         "removed_provs": {"JT": ["beijing"]}}},
            {"ts": "2026-12-22 02:01:02", "hunan": {"modified": 1, "modified_names": ["HN"]},
             "quanguo": {"removed": 1, "removed_names": ["JT"],
                         "removed_provs": {"JT": ["hunan"]}}},
        ]
        out = merge_records(recs)
        self.assertEqual(out["ts"], "2026-12-22 02:01:02")
        self.assertEqual(out["beijing"]["added"], 1)
        self.assertEqual(out["hunan"]["modified"], 1)
        self.assertEqual(out["quanguo"]["removed"], 1)
        self.assertEqual(out["quanguo"]["removed_provs"]["JT"], ["beijing", "hunan"])

    def test_merge_shards(self):
        a = {"beijing": {"added_details": {"A": {"fields": {"f": 1}}}}}
        b = {"hunan": {"modified_before": {"H": {"fields": {"f": 2}}}},
             "beijing": {"added_details": {"A": {"fields": {"f": 1}}}}}
        out = merge_shards([pack_shard(a), pack_shard(b)])
        self.assertEqual(set(out), {"beijing", "hunan"})
        self.assertEqual(set(out["beijing"]["added_details"]), {"A"})
        self.assertIn("H", out["hunan"]["modified_before"])

    def test_collapse_history_idempotent(self):
        hist = [
            {"ts": "2026-12-22 02:01:01", "beijing": {"added": 1}},
            {"ts": "2026-12-22 02:02:02", "hunan": {"removed": 1}},
            {"ts": "2026-12-22 04:03:03", "quanguo": {"modified": 1}},
        ]
        out, ts_map = collapse_history(hist)
        self.assertEqual(len(out), 2)
        self.assertEqual(ts_map, {"2026-12-22 02:01:01": "2026-12-22 02:02:02"})
        self.assertEqual(set(out[0]), {"ts", "beijing", "hunan"})
        again, again_map = collapse_history(out)
        self.assertEqual(again, out)
        self.assertEqual(again_map, {})
        self.assertEqual(history_version(out), {"count": 2, "last_ts": "2026-12-22 04:03:03"})
        self.assertEqual(len(history_recent(out)), 2)

    def test_shard_name_shift(self):
        self.assertEqual(shard_name("2026-12-22 02:01:01"), "2026-12-22-02-01-01.json")
        self.assertEqual(shard_name("2026-12-22 02:01:01", 8), "2026-12-22-10-01-01.json")


class TestPipelineContracts(unittest.TestCase):
    def test_change_summary_tolerates_partial_blocks(self):
        """全国收敛后的块可能没有 removed/added 键，日志打印不得抛 KeyError。"""
        for p in ("pipelines/unicom_pipeline.py", "pipelines/telecom_pipeline.py",
                  "pipelines/gb_pipeline.py"):
            s = open(os.path.join(ROOT, p), encoding="utf-8").read()
            self.assertNotIn('(v["added"], v["removed"], v["modified"])', s, p)
            self.assertIn('v.get("removed") or 0', s, p)
            self.assertIn('if isinstance(v, dict)', s, p)


class TestCollapseScript(unittest.TestCase):
    """历史回改脚本：分片迁移 + 幂等。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="roundcollapse_")
        self.data = os.path.join(self.tmp, "data")
        os.makedirs(os.path.join(self.data, "hist"))
        dump(os.path.join(self.data, "history.json"), [
            {"ts": "2026-12-22 02:01:01", "beijing": {"added": 1}},
            {"ts": "2026-12-22 02:02:02", "hunan": {"removed": 1}},
        ])
        dump(os.path.join(self.data, "hist", "2026-12-22-02-01-01.json"),
             pack_shard({"beijing": {"added_details": {"A": {"fields": {"f": 1}}}}}))
        dump(os.path.join(self.data, "hist", "2026-12-22-02-02-02.json"),
             pack_shard({"hunan": {"removed_details": {"B": {"fields": {"f": 2}}}}}))
        dump(os.path.join(self.data, "history_recent.json"), [])
        dump(os.path.join(self.data, "history_version.json"), {"count": 2, "last_ts": "x"})

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_apply_and_idempotent(self):
        import collapse_round_history as crh
        crh.SITES = {"mobile": (self.data, 0)}     # 传绝对目录
        st = crh.process_site("mobile", True)
        self.assertEqual(st["merged"], 1)
        h = load(os.path.join(self.data, "history.json"))
        self.assertEqual(len(h), 1)
        self.assertEqual(h[0]["ts"], "2026-12-22 02:02:02")
        self.assertFalse(os.path.isfile(os.path.join(self.data, "hist", "2026-12-22-02-01-01.json")))
        det = unpack_shard(load(os.path.join(self.data, "hist", "2026-12-22-02-02-02.json")))
        self.assertIn("A", det["beijing"]["added_details"])
        self.assertIn("B", det["hunan"]["removed_details"])
        self.assertEqual(load(os.path.join(self.data, "history_version.json"))["count"], 1)
        st2 = crh.process_site("mobile", True)
        self.assertEqual(st2["merged"], 0)


class TestWorkerRoundLogic(unittest.TestCase):
    def setUp(self):
        # 共享模块对象的 mock 会在单进程 discover 下跨类/跨文件泄漏，逐个用例恢复
        import prov_commit_worker as w
        self._api, self._repos = w.api, w.source_repos
        self.addCleanup(setattr, w, "api", self._api)
        self.addCleanup(setattr, w, "source_repos", self._repos)

    def test_artifact_round_and_active_filter(self):
        import prov_commit_worker as w
        base = int(datetime.datetime(2026, 12, 22, 2, 0,
                                    tzinfo=datetime.timezone.utc).timestamp())
        a = {"created_at": "2026-12-22T02:35:11Z"}
        self.assertEqual(w.artifact_round(a), base // 14400)
        self.assertEqual(w.artifact_round({"created_at": "2026-12-22T03:59:59Z"}), base // 14400)
        self.assertEqual(w.artifact_round({"created_at": "2026-12-22T04:00:01Z"}), base // 14400 + 1)
        calls = []

        def fake(method, path, binary=False, repo=None):
            calls.append(path)
            if "actions/runs" in path and "page=1" in path:
                return {"workflow_runs": [
                    {"path": ".github/workflows/prov-mobile-beijing.yml",
                     "run_started_at": "2026-12-22T02:01:00Z", "status": "completed"},
                    {"path": ".github/workflows/prov-gb-shenzhen.yml",
                     "run_started_at": "2026-12-22T02:10:00Z", "status": "in_progress"},
                    # 汇聚器自身不能被算成分省任务
                    {"path": ".github/workflows/prov-commit-worker.yml",
                     "run_started_at": "2026-12-22T02:10:00Z", "status": "in_progress"},
                    # 上一轮启动的残留任务不算本轮
                    {"path": ".github/workflows/prov-mobile-hunan.yml",
                     "run_started_at": "2026-12-22T00:10:00Z", "status": "in_progress"},
                ]}
            return {"workflow_runs": []}
        w.api = fake
        # 该用例只验证单仓库的轮次过滤；多仓库源由 test_round_sources.py 覆盖
        w.source_repos = lambda: ["rdtscx/tariff"]
        n, act = w.active_prov_runs(base)
        self.assertEqual(n, 1)
        self.assertEqual(act[0]["path"], ".github/workflows/prov-gb-shenzhen.yml")
        self.assertTrue(any("created=%3E%3D" in c for c in calls))


class TestRoundCommitEndToEnd(unittest.TestCase):
    """临时 git 仓库：一轮三个省份产物 → 一条历史 + 一次提交，重跑幂等。"""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="roundcommit_")
        cls.remote = os.path.join(cls.tmp, "remote.git")
        cls.work = os.path.join(cls.tmp, "work")
        sh(["git", "init", "--bare", "-q", cls.remote])
        sh(["git", "init", "-q", cls.work])
        for sub in ("scripts", "pipelines"):
            os.makedirs(os.path.join(cls.work, sub), exist_ok=True)
        for f in ("merge_round_commit.py", "merge_prov_commit.py", "round_history.py",
                  "build_update_pack.py", "dedup_history_business.py"):
            shutil.copy(os.path.join(ROOT, "scripts", f), os.path.join(cls.work, "scripts", f))
        for f in ("site_compact.py", "national_items.py", "pipeline_common.py",
                  "business_event_dedup.py"):
            shutil.copy(os.path.join(ROOT, "pipelines", f),
                        os.path.join(cls.work, "pipelines", f))
        cls.base_hist = [{"ts": "2026-01-01 00:00:00", "beijing": {"added": 1}}]
        # 四站基础数据（主站 data，三子站 lt/dx/gd/data）
        for rel in ("data", "lt/data", "dx/data", "gd/data"):
            d = os.path.join(cls.work, rel)
            os.makedirs(os.path.join(d, "hist"), exist_ok=True)
            secs = [{"section": s, "name": s, "total": 3, "onsale": 3,
                     "updated": "2026-01-01 00:00:00"}
                    for s in ("quanguo", "beijing", "shanghai", "hunan")]
            dump(os.path.join(d, "latest.json"),
                 {"sections": secs, "default": "beijing", "quanguo_total": 3,
                  "prov_total": 9, "prov_stats": {}, "updated": "2026-01-01 00:00:00",
                  "timestamp": "2026-01-01 00:00:00"})
            dump(os.path.join(d, "history.json"), cls.base_hist)
            dump(os.path.join(d, "history_version.json"),
                 {"count": 1, "last_ts": "2026-01-01 00:00:00"})
            if rel == "data":
                dump(os.path.join(d, "history_recent.json"), cls.base_hist)
            for s in ("quanguo", "beijing", "shanghai", "hunan"):
                dump(os.path.join(d, s + ".json"),
                     {"timestamp": "2026-01-01 00:00:00",
                      "items": [{"name": s + str(i), "fields": {}} for i in range(3)]})
            dump(os.path.join(d, "_miss.json"), {})
        sh(["git", "config", "user.name", "t"], cwd=cls.work)
        sh(["git", "config", "user.email", "t@t"], cwd=cls.work)
        sh(["git", "add", "-A"], cwd=cls.work)
        sh(["git", "commit", "-qm", "base"], cwd=cls.work)
        sh(["git", "branch", "-M", "main"], cwd=cls.work)
        sh(["git", "remote", "add", "origin", cls.remote], cwd=cls.work)
        sh(["git", "push", "-q", "-u", "origin", "main"], cwd=cls.work)
        cls.arts = os.path.join(cls.tmp, "arts")
        cls.make_parts()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    @classmethod
    def make_parts(cls):
        shutil.rmtree(cls.arts, ignore_errors=True)
        os.makedirs(cls.arts)
        specs = [("beijing", "02:01:01", 101), ("shanghai", "02:01:02", 102),
                 ("hunan", "02:01:03", 103)]
        for scope, hms, aid in specs:
            ts = "2026-12-22 " + hms
            p = os.path.join(cls.arts, "prov-mobile-%s__%d" % (scope, aid))
            os.makedirs(os.path.join(p, "hist"))
            dump(os.path.join(p, scope + ".json"),
                 {"timestamp": ts, "items": [{"name": scope + str(i), "fields": {}}
                                             for i in range(4)]})
            latest = load(os.path.join(cls.work, "data", "latest.json"))
            for s in latest["sections"]:
                if s["section"] == scope:
                    s.update({"total": 4, "onsale": 4, "updated": ts})
            latest.setdefault("prov_stats", {})[scope] = {"total": 4, "onsale": 4}
            dump(os.path.join(p, "latest.json"), latest)
            dump(os.path.join(p, "history.json"), cls.base_hist + [
                {"ts": ts, scope: {"added": 1, "removed": 0, "modified": 0,
                                   "added_names": [scope + "NEW"]},
                 "quanguo": {"removed": 1, "removed_names": ["JT业务"],
                             "removed_provs": {"JT业务": [scope]}}}])
            dump(os.path.join(p, "hist", shard_name(ts)),
                 pack_shard({scope: {"added_details": {scope + "NEW": {"fields": {"f": 1}}}},
                             "quanguo": {"removed_details": {"JT业务": {"fields": {"f": 2}}}}}))
            dump(os.path.join(p, "_miss.json"), {scope: {}})
            dump(os.path.join(p, "_snapshot.json"), {"timestamp": ts, "items": []})
            if scope == "beijing":
                # 真实产物会带全量旧历史分片与 _prev 基线里的旧记录；
                # 汇总时必须全部忽略，不能把它们复活到线上。
                hp = os.path.join(p, "history.json")
                hj = load(hp)
                hj.insert(1, {"ts": "2025-01-01 00:00:00", "beijing": {"added": 9}})
                dump(hp, hj)
                dump(os.path.join(p, "hist", "2020-01-01-00-00-00.json"),
                     pack_shard({"beijing": {"added_details": {"OLD": {"fields": {"f": 9}}}}}))
        # 三个子站：分片文件名按 +8 小时口径，验证四站同时汇总
        aid = 200
        for site, rel, shift in (("unicom", "lt/data", 8),
                                 ("telecom", "dx/data", 8), ("gb", "gd/data", 8)):
            for scope, hms in (("beijing", "02:01:04"), ("shanghai", "02:01:05")):
                aid += 1
                ts = "2026-12-22 " + hms
                p = os.path.join(cls.arts, "prov-%s-%s__%d" % (site, scope, aid))
                os.makedirs(os.path.join(p, "hist"))
                dump(os.path.join(p, scope + ".json"),
                     {"timestamp": ts, "items": [{"title": scope + str(i), "id": i}
                                                 for i in range(4)]})
                latest = load(os.path.join(cls.work, rel, "latest.json"))
                for s in latest["sections"]:
                    if s["section"] == scope:
                        s.update({"total": 4, "onsale": 4, "updated": ts})
                latest.setdefault("prov_stats", {})[scope] = {"total": 4, "onsale": 4}
                dump(os.path.join(p, "latest.json"), latest)
                dump(os.path.join(p, "history.json"), cls.base_hist + [
                    {"ts": ts, scope: {"added": 1, "added_names": [scope + "NEW"]}}])
                dump(os.path.join(p, "hist", shard_name(ts, shift)),
                     pack_shard({scope: {"added_details": {scope + "NEW": {"fields": {"f": 1}}}}}))
                dump(os.path.join(p, "_miss.json"), {scope: {}})

    def run_commit(self):
        return subprocess.run([sys.executable, "scripts/merge_round_commit.py",
                               "--arts", self.arts, "--round", "999"],
                              cwd=self.work, text=True, capture_output=True)

    def test_01_one_history_one_commit(self):
        before = len(sh(["git", "log", "--oneline"], cwd=self.work).splitlines())
        r = self.run_commit()
        self.assertEqual(r.returncode, 0, (r.stdout or "") + (r.stderr or ""))
        after = len(sh(["git", "log", "--oneline"], cwd=self.work).splitlines())
        self.assertEqual(after - before, 1, "一轮只应产生一次提交")
        h = load(os.path.join(self.work, "data", "history.json"))
        self.assertEqual(len(h), 2, "基线 1 条 + 本轮 1 条（旧记录不得复活）")
        self.assertNotIn("2025-01-01 00:00:00", [r["ts"] for r in h])
        self.assertFalse(os.path.isfile(os.path.join(
            self.work, "data", "hist", "2020-01-01-00-00-00.json")),
            "产物携带的旧分片不得写回线上")
        rec = h[-1]
        self.assertEqual(rec["ts"], "2026-12-22 02:01:03")
        for s in ("beijing", "shanghai", "hunan"):
            self.assertEqual(rec[s]["added"], 1, s)
        self.assertEqual(rec["quanguo"]["removed"], 1)
        self.assertEqual(rec["quanguo"]["removed_provs"]["JT业务"],
                         ["beijing", "shanghai", "hunan"])
        det = unpack_shard(load(os.path.join(self.work, "data", "hist",
                                             shard_name(rec["ts"]))))
        self.assertEqual(set(det), {"beijing", "shanghai", "hunan", "quanguo"})
        # 四站 latest 各板块均已更新（本例主站三个省份）
        latest = load(os.path.join(self.work, "data", "latest.json"))
        for s in ("beijing", "shanghai", "hunan"):
            self.assertEqual(next(x for x in latest["sections"] if x["section"] == s)["total"], 4)
        # 三子站：每站也只增一条历史，且分片按 +8 小时口径落到正确文件
        for rel, shift in (("lt/data", 8), ("dx/data", 8), ("gd/data", 8)):
            h = load(os.path.join(self.work, rel, "history.json"))
            self.assertEqual(len(h), 2, rel)
            self.assertEqual(h[-1]["ts"], "2026-12-22 02:01:05", rel)
            self.assertEqual(set(k for k in h[-1] if k != "ts"), {"beijing", "shanghai"}, rel)
            det = unpack_shard(load(os.path.join(
                self.work, rel, "hist", shard_name(h[-1]["ts"], shift))))
            self.assertEqual(set(det), {"beijing", "shanghai"}, rel)
        # 远端确实收到这次提交
        remote_hist = sh(["git", "show", "origin/main:data/history.json"], cwd=self.work)
        self.assertEqual(len(json.loads(remote_hist)), 2)

    def test_02_rerun_is_idempotent(self):
        r = self.run_commit()
        self.assertEqual(r.returncode, 0, (r.stdout or "") + (r.stderr or ""))
        h = load(os.path.join(self.work, "data", "history.json"))
        self.assertEqual(len(h), 2, "重跑不得追加第二条本轮历史")


if __name__ == "__main__":
    unittest.main(verbosity=2)
