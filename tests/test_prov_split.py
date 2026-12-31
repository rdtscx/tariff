#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""分省分散抓取链路回归：工作流完整性 + 增量合并提交并行安全。"""
import glob
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import gen_prov_workflows as gen  # noqa: E402
import yaml  # noqa: E402

WF = os.path.join(ROOT, ".github", "workflows")
EXPECTED = gen.expected()


def sh(args, cwd=None):
    r = subprocess.run(args, cwd=cwd, text=True, capture_output=True)
    if r.returncode:
        raise AssertionError("命令失败 %s: %s" % (" ".join(args), (r.stderr or r.stdout)[-500:]))
    return r.stdout


def read(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


def dump(path, obj):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f)


class TestProvWorkflows(unittest.TestCase):
    def test_01_count(self):
        self.assertEqual(len(EXPECTED), 129)
        fs = {os.path.basename(p) for p in glob.glob(os.path.join(WF, "prov-*.yml"))}
        self.assertEqual(fs - {"prov-pack-sync.yml", "prov-commit-worker.yml"}, set(EXPECTED))

    def test_02_generated_identical(self):
        for fn, text in EXPECTED.items():
            self.assertEqual(read(os.path.join(WF, fn)),
                             text, fn)

    def test_03_scope_coverage(self):
        for site, _op, _d in gen.SITES:
            scopes = {s for s, _c in gen.scope_list(site)}
            got = {fn[len("prov-%s-" % site):-4] for fn in EXPECTED
                   if fn.startswith("prov-%s-" % site)}
            self.assertEqual(got, scopes, site)
            self.assertEqual(len(got), 33 if site == "gb" else 32)

    def test_04_cron_stagger(self):
        minutes = {}
        four_repo = gen.four_repo_mode()
        for fn, text in EXPECTED.items():
            d = yaml.safe_load(text)
            on = d.get("on", d.get(True))
            if four_repo:
                # 四仓库加速模式：主仓库不自动定时，只留手动兜底避免重复抓取
                self.assertNotIn("schedule", on, fn)
                self.assertIn("workflow_dispatch", on, fn)
            else:
                c = on["schedule"][0]["cron"]
                self.assertEqual(c.split()[1:], ["*/4", "*", "*", "*"], fn)
                minutes[fn] = int(c.split()[0])
                self.assertLessEqual(minutes[fn], 32)
            # 唯一写入仓库的是 Province Commit Worker；分省任务只有 fetch job
            self.assertEqual(list(d["jobs"]), ["fetch"], fn)
            self.assertNotIn("outputs", d["jobs"]["fetch"], fn)
            self.assertNotIn("concurrency", d, fn)
            # V33：timeout-minutes 必须是字面数字（条件表达式会让 GitHub 判
            # 工作流无效并丢失 workflow_dispatch 触发器），统一 45 分钟
            tm = d["jobs"]["fetch"]["timeout-minutes"]
            self.assertEqual(tm, 45, (fn, tm))
            on = d.get("on", d.get(True)) or {}
            self.assertIn("workflow_dispatch", on, (fn, "缺手动派发触发器"))
        if minutes:
            self.assertEqual(set(minutes.values()), set(range(0, 33)))
            # 同一运营商内部分钟不重复（错峰）
            for site, _op, _d in gen.SITES:
                ms = [m for fn, m in minutes.items() if fn.startswith("prov-%s-" % site)]
                self.assertEqual(len(ms), len(set(ms)), site)
        # 每日 4 回节拍窗口 token + 产物上传契约
        for fn, text in EXPECTED.items():
            for t in ("0 4 12 16", "5400", "prov_art.tar.gz", "actions/upload-artifact@v4"):
                self.assertIn(t, text, (fn, t))
            self.assertNotIn("merge_prov_commit.py", text, fn)
            self.assertNotIn("actions/download-artifact@v4", text, fn)
            self.assertNotIn("git push", text, fn)

    def test_05_site_specific_scrape(self):
        self.assertIn("SCRAPE_SECTIONS: \"beijing\"", EXPECTED["prov-mobile-beijing.yml"])
        self.assertIn("--scopes beijing", EXPECTED["prov-unicom-beijing.yml"])
        self.assertIn("--scopes beijing", EXPECTED["prov-telecom-beijing.yml"])
        self.assertIn("--scopes beijing", EXPECTED["prov-gb-beijing.yml"])
        for fn in ("prov-mobile-beijing.yml", "prov-unicom-beijing.yml"):
            t = EXPECTED[fn]
            self.assertIn("name: prov-" + fn.split("-", 1)[1][:-4], t)
            self.assertIn("path: /tmp/prov_art.tar.gz", t)
            self.assertIn("test -s \"$STAGE/beijing.json\"", t)
            self.assertIn("-newermt \"@$START\"", t)
        self.assertIn("unicom-poolgz-", EXPECTED["prov-unicom-beijing.yml"])
        self.assertIn("pip install pycryptodome", EXPECTED["prov-telecom-beijing.yml"])
        self.assertIn("pip install pycryptodome", EXPECTED["prov-mobile-beijing.yml"])
        self.assertIn("_site/data/_snapshot.json", EXPECTED["prov-mobile-beijing.yml"])
        self.assertIn("本板块快照新鲜度门禁", EXPECTED["prov-mobile-beijing.yml"])
        self.assertIn("set -eo pipefail", EXPECTED["prov-mobile-beijing.yml"])
        self.assertIn("set -eo pipefail", EXPECTED["prov-telecom-beijing.yml"])

    def test_07_legacy_full_build_stands_down(self):
        """四家整站工作流在 V33 跨仓分省编排正常时必须让位，避免整目录覆盖。"""
        for f, site in (("mobile-build.yml", "mobile"), ("unicom-build.yml", "unicom"),
                        ("telecom-build.yml", "telecom"), ("gb-build.yml", "gb")):
            s = read(os.path.join(WF, f))
            # V33：分省任务全在加速仓，旧主仓 PROV_OK 判定会把正常链路误判成
            # 停摆，退回不写变化历史的整站兜底，必须彻底移除。
            self.assertIn("heavy_dispatch.py --site %s" % site, s, f)
            self.assertNotIn("PROV_OK=$(curl", s, f)
        wd = read(os.path.join(WF, "build-watchdog.yml"))
        self.assertIn('startswith("分省抓取")', wd)
        self.assertIn("Province Commit Worker", wd)
        self.assertIn("45 minutes ago", wd)

    def test_09_worker_contract(self):
        """汇聚提交器是唯一串行写入者，且产物消费顺序/失败隔离要正确。"""
        wp = os.path.join(WF, "prov-commit-worker.yml")
        d = yaml.safe_load(read(wp))
        on = d.get("on", d.get(True))
        self.assertEqual(on["schedule"][0]["cron"], "*/8 * * * *")
        self.assertEqual(d["concurrency"]["group"], "tariff-prov-commit")
        self.assertFalse(d["concurrency"]["cancel-in-progress"])
        self.assertEqual(d["permissions"]["actions"], "write")
        s = read(wp)
        for t in ("prov_commit_worker.py --budget 1500 --wait 720", "steps.drain.outputs.merged",
                  "prov-pack-sync.yml/dispatches", "actions: write"):
            self.assertIn(t, s, t)
        w = read(os.path.join(ROOT, "scripts", "prov_commit_worker.py"))
        for t in ('NAME_RE = re.compile(r"^prov-(mobile|unicom|telecom|gb)-([a-z]+)$")',
                  "out.sort(key=lambda x: x[\"id\"])",
                  'f.write("merged=%d\\n" % total)',
                  'api("DELETE", "/actions/artifacts/%d" % it["id"], repo=it.get("repo"))',
                  'def source_repos(', 'prov-sources.json',
                  'for repo in source_repos():', 'repo=it.get("repo")',
                  "class StripAuthOnRedirect", "OPENER = urllib.request.build_opener",
                  'new.headers.pop("Authorization", None)', "::error::本轮",
                  # 按轮次等齐、超时保底、单省重试跳过、一次汇总提交
                  "def artifact_round(", "def active_prov_runs(", "ROUND_TIMEOUT = 100 * 60",
                  "retries=3", "def drain_round(", "merge_round_commit.py",
                  "等待全部完成后再总结映射", "[保底超时]", "per_page=100&page=%d",
                  "def scan_once(", "WAIT_STEP = 45", '"--wait"',
                  'quote(">=%s" % since, safe="")'):
            self.assertIn(t, w, t)

    def test_10_upstream_resilience(self):
        """上游 indexData/业务接口限流时的韧性：错峰、索引兜底、干净降级。"""
        for fn, t in EXPECTED.items():
            self.assertIn("抓取错峰抖动", t, fn)
            self.assertIn("$GITHUB_RUN_ID % 41", t, fn)
            self.assertIn("上游降级探测", t, fn)
            self.assertEqual(t.count("steps.degraded.outputs.skip != '1'"), 2, fn)
        u = read(os.path.join(ROOT, "pipelines", "unicom_pipeline.py"))
        for tok in ("FALLBACK_INDEX = {", "def load_index(", "def is_network_error(",
                    "def mark_degraded(", "NETWORK_FAILURES", "UNICOM_INDEX_RETRIES",
                    "random.uniform(0, 2.0)", "build_jobs(_index)",
                    "build_categories(_index)", "采集遇上游网络故障"):
            self.assertIn(tok, u, tok)
        sys.path.insert(0, os.path.join(ROOT, "pipelines"))
        import unicom_pipeline as up
        d = {"data": up.FALLBACK_INDEX}
        self.assertTrue(up.valid_index(d))
        self.assertEqual(len(up.build_jobs(d)), 32)
        self.assertEqual(len(up.build_categories(d)), 22)
        self.assertTrue(up.is_network_error(TimeoutError("timed out")))
        self.assertFalse(up.is_network_error(KeyError("x")))

    def test_08_merge_retry_budget(self):
        s = read(os.path.join(ROOT, "scripts", "merge_prov_commit.py"))
        self.assertIn('"--retries", type=int, default=16', s)
        self.assertIn("random.uniform", s)

    def test_06_check_schedule(self):
        out = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "check_schedule.py"),
                              "--strict"], text=True, capture_output=True)
        self.assertEqual(out.returncode, 0, out.stdout[-800:])


class TestMergeCommit(unittest.TestCase):
    """在临时 git 仓库里模拟两个省份任务交错合并，验证互不覆盖。"""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="provsplit_")
        cls.remote = os.path.join(cls.tmp, "remote.git")
        cls.work = os.path.join(cls.tmp, "work")
        sh(["git", "init", "--bare", "-q", cls.remote])
        sh(["git", "init", "-q", cls.work])
        os.makedirs(os.path.join(cls.work, "scripts"), exist_ok=True)
        os.makedirs(os.path.join(cls.work, "lt", "data"), exist_ok=True)
        for f in ("merge_prov_commit.py", "build_update_pack.py", "round_history.py",
                  "dedup_history_business.py"):
            shutil.copy(os.path.join(ROOT, "scripts", f),
                        os.path.join(cls.work, "scripts", f))
        os.makedirs(os.path.join(cls.work, "pipelines"), exist_ok=True)
        for f in ("site_compact.py", "national_items.py", "pipeline_common.py"):
            shutil.copy(os.path.join(ROOT, "pipelines", f),
                        os.path.join(cls.work, "pipelines", f))
        d = os.path.join(cls.work, "lt", "data")
        sect = [{"section": s, "name": s, "total": 10, "onsale": 10, "updated": "2026-01-01 00:00:00"}
                for s in ("quanguo", "beijing", "shanghai")]
        dump(os.path.join(d, "latest.json"),
             {"sections": sect, "default": "beijing", "quanguo_total": 10,
              "prov_total": 20, "prov_stats": {}, "updated": "2026-01-01 00:00:00",
              "timestamp": "2026-01-01 00:00:00"})
        dump(os.path.join(d, "history.json"),
             [{"ts": "2026-01-01 00:00:00", "beijing": {"added": 1, "removed": 0, "modified": 0}}])
        for s in ("quanguo", "beijing", "shanghai"):
            dump(os.path.join(d, s + ".json"),
                 {"timestamp": "2026-01-01 00:00:00",
                  "items": [{"title": s + str(i), "id": i} for i in range(10)]})
        dump(os.path.join(d, "_miss.json"), {"beijing": {}, "shanghai": {}})
        sh(["git", "config", "user.name", "t"], cwd=cls.work)
        sh(["git", "config", "user.email", "t@t"], cwd=cls.work)
        sh(["git", "add", "-A"], cwd=cls.work)
        sh(["git", "commit", "-qm", "base"], cwd=cls.work)
        sh(["git", "branch", "-M", "main"], cwd=cls.work)
        sh(["git", "remote", "add", "origin", cls.remote], cwd=cls.work)
        sh(["git", "push", "-q", "-u", "origin", "main"], cwd=cls.work)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def built(self, scope, n, extra_hist=True):
        """构造「本轮抓取产物」目录：模拟管线就地更新 lt/data 后拷出的副本。"""
        p = os.path.join(self.tmp, "built_" + scope)
        shutil.rmtree(p, ignore_errors=True)
        os.makedirs(os.path.join(p, "hist"), exist_ok=True)
        d = os.path.join(self.work, "lt", "data")
        shutil.copy(os.path.join(d, "latest.json"), p)
        shutil.copy(os.path.join(d, "history.json"), p)
        shutil.copy(os.path.join(d, "_miss.json"), p)
        dump(os.path.join(p, scope + ".json"),
             {"timestamp": "2026-12-22 00:00:00",
              "items": [{"title": scope + str(i), "id": i} for i in range(n)]})
        latest = json.loads(read(os.path.join(p, "latest.json")))
        for s in latest["sections"]:
            if s["section"] == scope:
                s["total"] = n
                s["onsale"] = n
                s["updated"] = "2026-12-22 00:00:00"
        latest.setdefault("prov_stats", {})[scope] = {"total": n, "onsale": n, "dist": {}}
        dump(os.path.join(p, "latest.json"), latest)
        hist = json.loads(read(os.path.join(p, "history.json")))
        if extra_hist:
            hist.append({"ts": "2026-12-22 00:00:%02d" % n,
                         scope: {"added": n, "removed": 0, "modified": 0}})
            dump(os.path.join(p, "history.json"), hist)
            dump(os.path.join(p, "hist", "2026-12-22-00-00-%02d.json" % n), {"detail": 1})
        miss = json.loads(read(os.path.join(p, "_miss.json")))
        miss[scope] = {"id:x": 2}
        dump(os.path.join(p, "_miss.json"), miss)
        return p

    def merge(self, scope, built):
        out = subprocess.run([sys.executable, "scripts/merge_prov_commit.py",
                              "--site", "unicom", "--scope", scope,
                              "--built", built, "--retries", "3"],
                             cwd=self.work, text=True, capture_output=True)
        return out

    def test_11_first_merge(self):
        b = self.built("beijing", 11)
        r = self.merge("beijing", b)
        self.assertEqual(r.returncode, 0, (r.stdout, r.stderr))
        d = os.path.join(self.work, "lt", "data")
        self.assertEqual(len(json.loads(read(os.path.join(d, "beijing.json")))["items"]), 11)
        latest = json.loads(read(os.path.join(d, "latest.json")))
        self.assertEqual(len(latest["sections"]), 3)
        self.assertEqual(next(s for s in latest["sections"] if s["section"] == "beijing")["total"], 11)
        self.assertEqual(latest["prov_stats"]["beijing"]["total"], 11)
        hist = json.loads(read(os.path.join(d, "history.json")))
        self.assertEqual(len(hist), 2)
        self.assertEqual(json.loads(read(os.path.join(d, "_miss.json")))["beijing"], {"id:x": 2})

    def test_12_second_scope_keeps_first(self):
        """另一省任务在旧基线之上合并：不能抹掉第一省的数据与历史。"""
        b = self.built("shanghai", 12)
        r = self.merge("shanghai", b)
        self.assertEqual(r.returncode, 0, (r.stdout, r.stderr))
        d = os.path.join(self.work, "lt", "data")
        self.assertEqual(len(json.loads(read(os.path.join(d, "beijing.json")))["items"]), 11)
        self.assertEqual(len(json.loads(read(os.path.join(d, "shanghai.json")))["items"]), 12)
        latest = json.loads(read(os.path.join(d, "latest.json")))
        self.assertEqual(len(latest["sections"]), 3)
        totals = {s["section"]: s["total"] for s in latest["sections"]}
        self.assertEqual(totals, {"quanguo": 10, "beijing": 11, "shanghai": 12})
        hist = json.loads(read(os.path.join(d, "history.json")))
        self.assertEqual(len(hist), 3)
        self.assertEqual(set(os.listdir(os.path.join(d, "hist"))),
                         {"2026-12-22-00-00-11.json", "2026-12-22-00-00-12.json"})
        miss = json.loads(read(os.path.join(d, "_miss.json")))
        self.assertEqual(miss["beijing"], {"id:x": 2})
        self.assertEqual(miss["shanghai"], {"id:x": 2})

    def test_13_no_empty_overwrite(self):
        b = self.built("beijing", 0)
        r = self.merge("beijing", b)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("为空或格式异常", r.stdout + r.stderr)

    def test_14_remote_contains_both(self):
        """远端 main 上两省的产物同时存在（提交确实推送成功）。"""
        r = sh(["git", "show", "origin/main:lt/data/latest.json"], cwd=self.work)
        latest = json.loads(r)
        self.assertEqual({s["section"]: s["total"] for s in latest["sections"]},
                         {"quanguo": 10, "beijing": 11, "shanghai": 12})


class TestHistoryDedup(unittest.TestCase):
    """历史去重：不同轮次相同内容必须入库；重跑只推进 ts 不得追加重复。"""

    def setUp(self):
        import merge_prov_commit as m
        self.m = m
        self.tmp = tempfile.mkdtemp(prefix="histdedup_")
        self.d = os.path.join(self.tmp, "lt", "data")
        self.art = os.path.join(self.tmp, "art")
        os.makedirs(self.d)
        os.makedirs(self.art)
        self.saved = (m.ROOT, m.ART, m.git_show)
        base = [{"ts": "2026-01-01 00:00:00",
                 "beijing": {"added": 1, "removed": 0, "modified": 0}}]
        with open(os.path.join(self.d, "history.json"), "w") as f:
            json.dump(base, f)
        m.ROOT, m.ART = self.tmp, self.art
        m.git_show = lambda rel: json.loads(read(os.path.join(self.tmp, rel)))
        self.base = base

    def tearDown(self):
        self.m.ROOT, self.m.ART, self.m.git_show = self.saved
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_merge(self, built):
        with open(os.path.join(self.art, "history.json"), "w") as f:
            json.dump(built, f)
        return self.m.merge_history(self.d)

    def test_31_same_content_new_round_kept(self):
        """连续两轮同为新增 1 条：内容签名相同但不是重跑，必须保留。"""
        built = self.base + [{"ts": "2026-01-02 00:00:00",
                              "beijing": {"added": 1, "removed": 0, "modified": 0}}]
        added, total = self.run_merge(built)
        self.assertEqual((added, total), (1, 2))
        with open(os.path.join(self.d, "history.json")) as f:
            self.assertEqual([r["ts"] for r in json.load(f)],
                             ["2026-01-01 00:00:00", "2026-01-02 00:00:00"])

    def test_32_ts_only_roll_not_duplicated(self):
        """管线只把上一条 ts 推进（built 不增长）：不得追加重复记录。"""
        built = [{"ts": "2026-01-03 00:00:00",
                  "beijing": {"added": 1, "removed": 0, "modified": 0}}]
        added, total = self.run_merge(built)
        self.assertEqual((added, total), (0, 1))

    def test_33_distinct_change_kept(self):
        built = self.base + [{"ts": "2026-01-04 00:00:00",
                              "shanghai": {"added": 2, "removed": 1, "modified": 0}}]
        self.assertEqual(self.run_merge(built), (1, 2))


class TestPipelineParams(unittest.TestCase):
    def test_21_mobile_scrape_sections(self):
        p = os.path.join(ROOT, "pipelines", "mobile")
        out = subprocess.run([sys.executable, "-c", "import config;print(','.join(config.SECTIONS))"],
                             cwd=p, text=True, capture_output=True,
                             env=dict(os.environ, SCRAPE_SECTIONS="hunan"))
        self.assertEqual(out.stdout.strip().splitlines()[-1], "hunan")

    def test_22_telecom_scopes_arg(self):
        out = subprocess.run([sys.executable, "telecom_pipeline.py", "--help"],
                             cwd=os.path.join(ROOT, "pipelines"), text=True, capture_output=True)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("--scopes", out.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
