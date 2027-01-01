#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""四站点加速仓库接入 + 耗时降序启动顺序 回归测试。"""
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "scripts"), os.path.join(ROOT, "pipelines")]
import prov_commit_worker as w  # noqa: E402
import gen_prov_workflows as g  # noqa: E402


class TestSourceRepos(unittest.TestCase):
    def setUp(self):
        # 共享模块对象的 mock 会在单进程 discover 下跨类/跨文件泄漏，逐个用例恢复
        self._api, self._repos = w.api, w.source_repos
        self.addCleanup(setattr, w, "api", self._api)
        self.addCleanup(setattr, w, "source_repos", self._repos)

    def test_01_config_lists_four_site_repos(self):
        with open(os.path.join(ROOT, ".github", "autorecover", "prov-sources.json"),
                  encoding="utf-8") as f:
            cfg = json.load(f)
        self.assertEqual(set(cfg["sites"]), {"mobile", "unicom", "telecom", "gb"})
        self.assertEqual(len(cfg["repos"]), 4)
        repos = w.source_repos()
        self.assertEqual(repos[0], "rdtscx/tariff")
        for r in cfg["repos"]:
            self.assertIn(r, repos)
        self.assertEqual(len(repos), 5)

    def test_02_pending_tags_repo_and_sorts_by_id(self):
        calls = []

        def fake(method, path, binary=False, repo=None):
            calls.append((path, repo))
            if "artifacts?per_page" in path and "page=1" in path:
                idx = ["rdtscx/tariff", "rdtscx/tariff-yidong",
                       "rdtscx/tariff-liantong", "rdtscx/tariff-dianxin",
                       "rdtscx/tariff-guangdian"].index(repo)
                return {"artifacts": [
                    {"id": 100 + idx, "name": "prov-mobile-beijing",
                     "created_at": "2026-12-22T12:20:00Z", "size_in_bytes": 10},
                ]}
            return {"artifacts": []}
        w.source_repos = lambda: ["rdtscx/tariff", "rdtscx/tariff-yidong",
                                 "rdtscx/tariff-liantong", "rdtscx/tariff-dianxin",
                                 "rdtscx/tariff-guangdian"]
        w.api = fake
        out = w.pending()
        self.assertEqual([x["id"] for x in out], [100, 101, 102, 103, 104])
        self.assertEqual(out[1]["repo"], "rdtscx/tariff-yidong")
        self.assertTrue(all(x.get("repo") for x in out))
        self.assertTrue(all(r is not None for _p, r in calls))

    def test_03_active_runs_aggregates_all_repos(self):
        def fake(method, path, binary=False, repo=None):
            if "actions/runs" in path and "page=1" in path:
                if repo == "rdtscx/tariff-guangdian":
                    return {"workflow_runs": [
                        {"path": ".github/workflows/prov-gb-shenzhen.yml",
                         "run_started_at": "2026-12-22T12:10:00Z", "status": "in_progress"},
                    ]}
                return {"workflow_runs": []}
            return {"workflow_runs": []}
        w.source_repos = lambda: ["rdtscx/tariff", "rdtscx/tariff-guangdian"]
        w.api = fake
        n, act = w.active_prov_runs(1797940800)  # 2026-12-22 12:00 UTC 轮次起点
        self.assertEqual(n, 1)
        self.assertEqual(act[0]["repo"], "rdtscx/tariff-guangdian")

    def test_04_api_error_is_not_treated_as_finished(self):
        def fake(method, path, binary=False, repo=None):
            raise RuntimeError("401")
        w.source_repos = lambda: ["rdtscx/tariff", "rdtscx/tariff-yidong"]
        w.api = fake
        n, act = w.active_prov_runs(1797940800)
        self.assertEqual(n, 2)
        self.assertTrue(all(x.get("unknown") for x in act))


class TestDrainDedup(unittest.TestCase):
    def setUp(self):
        self._api, self._extract, self._run = w.api, w.extract, w.subprocess.run
        self.deleted = []
        w.extract = lambda aid, dest, repo=None: os.makedirs(dest, exist_ok=True)
        w.api = lambda method, path, binary=False, repo=None: (
            self.deleted.append((method, path, repo)) if method == "DELETE" else {})
        w.subprocess.run = lambda *a, **k: mock.Mock(returncode=0, stdout="", stderr="")

    def tearDown(self):
        w.api, w.extract, w.subprocess.run = self._api, self._extract, self._run

    def _items(self):
        return [
            {"id": 100, "name": "prov-mobile-beijing", "repo": "rdtscx/tariff-yidong"},
            {"id": 200, "name": "prov-mobile-beijing", "repo": "rdtscx/tariff-yidong"},
            {"id": 300, "name": "prov-gb-shenzhen", "repo": "rdtscx/tariff-guangdian"},
        ]

    def test_01_same_scope_only_latest_mapped_and_olds_cleaned(self):
        ok, bad = w.drain_round(249714, self._items(), time.time() + 120, {})
        self.assertEqual((ok, bad), (2, 0))
        deleted_ids = {int(p.split("/")[-1]) for m, p, r in self.deleted if m == "DELETE"}
        # 100 是去重淘汰的旧产物，200/300 是成功映射的产物
        self.assertEqual(deleted_ids, {100, 200, 300})
        self.assertTrue(all(r for m, p, r in self.deleted))

    def test_02_deadline_interrupt_keeps_unattempted_artifacts(self):
        ok, bad = w.drain_round(249714, self._items(), time.time() - 1, {})
        self.assertEqual((ok, bad), (0, 0))
        self.assertEqual([m for m, p, r in self.deleted if m == "DELETE"], [])


class TestSiteRoundDispatch(unittest.TestCase):
    """四仓库轮次启动保底：幂等、只在节拍窗口内补发。"""
    def setUp(self):
        sys.path.insert(0, os.path.join(ROOT, "scripts"))
        import site_round_dispatch as srd
        self.srd = srd
        self._call, self._configs, self._token = srd.call, srd.configs, srd.TOKEN
        srd.TOKEN = "fake"
        srd.configs = lambda: ["rdtscx/tariff-yidong"]
        self.calls = []
        self.runs = []

        def fake(method, path, repo, body=None):
            self.calls.append((method, path, repo, body))
            if path.startswith("/actions/workflows?"):
                return {"workflows": [
                    {"path": ".github/workflows/prov-mobile-beijing.yml"},
                    {"path": ".github/workflows/prov-mobile-tianjin.yml"}]}
            if path.startswith("/actions/runs?"):
                return {"workflow_runs": self.runs}
            return {}
        srd.call = fake

    def tearDown(self):
        s = self.srd
        s.call, s.configs, s.TOKEN = self._call, self._configs, self._token

    def _now(self, offset):
        return (int(time.time() // 14400) * 14400) + offset

    def test_01_no_dispatch_when_round_already_started(self):
        self.runs = [
            {"path": ".github/workflows/prov-mobile-beijing.yml"},
            {"path": ".github/workflows/prov-mobile-tianjin.yml"}]
        with mock.patch.object(self.srd.time, "time", return_value=self._now(600)):
            self.srd.main()
        posts = [c for c in self.calls if c[0] == "POST"]
        self.assertEqual(posts, [])

    def test_02_missing_tasks_dispatched_with_force(self):
        self.runs = [{"path": ".github/workflows/prov-mobile-beijing.yml"}]
        with mock.patch.object(self.srd.time, "time", return_value=self._now(600)):
            self.srd.main()
        posts = [c for c in self.calls if c[0] == "POST"]
        self.assertEqual(len(posts), 1)
        self.assertIn("prov-mobile-tianjin.yml/dispatches", posts[0][1])
        self.assertEqual(posts[0][3]["inputs"]["force"], "true")

    def test_03_outside_window_does_not_dispatch(self):
        with mock.patch.object(self.srd.time, "time", return_value=self._now(9500)):
            self.srd.main()
        self.assertEqual([c for c in self.calls if c[0] == "POST"], [])


class TestDurationOrder(unittest.TestCase):
    def test_01_longest_pipeline_starts_first(self):
        fd, path = tempfile.mkstemp(suffix=".json")
        os.close(fd)
        old = g.DURATION_LEDGER
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"ledger": {
                    "slow": {"site": "mobile", "scope": "guangdong", "avg_seconds": 900},
                    "fast": {"site": "mobile", "scope": "beijing", "avg_seconds": 60},
                    "mid": {"site": "unicom", "scope": "beijing", "avg_seconds": 300},
                }}, f)
            g.DURATION_LEDGER = path
            plan = g.minute_plan()
            self.assertEqual(plan["prov-mobile-guangdong.yml"], 0)
            self.assertLessEqual(plan["prov-unicom-beijing.yml"],
                                 plan["prov-mobile-beijing.yml"])
            self.assertLessEqual(max(plan.values()), 32)
            # 每分钟不超过 4 个任务，保持原有错峰密度
            from collections import Counter
            self.assertLessEqual(max(Counter(plan.values()).values()), 4)
        finally:
            g.DURATION_LEDGER = old

    def test_02_missing_ledger_falls_back_to_fixed_order(self):
        old = g.DURATION_LEDGER
        try:
            g.DURATION_LEDGER = "/nonexistent/prov-durations.json"
            plan = g.minute_plan()
            self.assertEqual(plan["prov-mobile-beijing.yml"], 1)
            self.assertEqual(len(plan), 129)
        finally:
            g.DURATION_LEDGER = old


class TestWorkerWakeup(unittest.TestCase):
    """汇聚器唤醒保底：worker schedule 静默但有产物时按一次 dispatch 补发。"""
    def setUp(self):
        sys.path.insert(0, os.path.join(ROOT, "scripts"))
        import prov_worker_dispatch as p
        self.p = p
        self._call, self._call_repo, self._repos, self._token = (
            p.call, p.call_repo, p.source_repos, p.TOKEN)
        p.TOKEN = "fake"
        p.source_repos = lambda: ["rdtscx/tariff", "rdtscx/tariff-yidong"]
        self.calls = []

        def fake(method, path, body=None):
            self.calls.append((method, path, body))
            if path.startswith("/actions/workflows/prov-commit-worker.yml/runs"):
                return {"workflow_runs": self.worker_runs}
            return {}

        p.call = fake
        self.worker_runs = []

        def fake_repo(method, path, repo):
            if path.startswith("/actions/artifacts"):
                return {"artifacts": [{"name": "prov-mobile-beijing"},
                                     {"name": "prov-gb-shenzhen"}]
                        if self.artifacts else []}
            return {}

        p.call_repo = fake_repo
        self.artifacts = True

    def tearDown(self):
        p = self.p
        p.call, p.call_repo, p.source_repos, p.TOKEN = (
            self._call, self._call_repo, self._repos, self._token)

    def test_01_wake_when_silent_with_artifacts(self):
        self.p.main()
        posts = [c for c in self.calls if c[0] == "POST"]
        self.assertEqual(len(posts), 1)
        self.assertIn("prov-commit-worker.yml/dispatches", posts[0][1])
        self.assertEqual(posts[0][2], {"ref": "main"})

    def test_02_no_wake_when_worker_active(self):
        self.worker_runs = [{"status": "in_progress"}]
        self.p.main()
        self.assertEqual([c for c in self.calls if c[0] == "POST"], [])
        # 已有 worker 时甚至不需要跨仓库扫描产物
        self.assertEqual([c for c in self.calls if c[0] == "GET"], [self.calls[0]])

    def test_03_no_wake_without_artifacts(self):
        self.artifacts = False
        self.p.main()
        self.assertEqual([c for c in self.calls if c[0] == "POST"], [])

    def test_04_cross_repo_artifacts_aggregated(self):
        # 两个源仓库各 2 份 -> 共 4 份，仍只 dispatch 一次
        self.p.main()
        self.assertEqual(len([c for c in self.calls if c[0] == "POST"]), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
