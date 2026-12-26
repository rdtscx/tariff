#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：四站抓取状态动态进度条一致性（__V31_PROGRESS_FIX）。

根因：ProgressReporter._put 把「progress/<site>.json 尚不存在」的 GET 404
当成上报失败，四站真实板块进度从未落库；叠加汇总器分省窗口过窄与前端弹窗
仅在已 running 时轮询，导致只有中国移动偶然出现动态进度条。
"""
import importlib.util
import json
import os
import sys
import urllib.error
from pathlib import Path

ROOT = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ok = fail = 0


def check(cond, label):
    global ok, fail
    if cond:
        ok += 1
    else:
        fail += 1
        print("FAIL:", label)


def load_module(name, relpath):
    spec = importlib.util.spec_from_file_location(name, str(ROOT / relpath))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


class _Resp:
    def __init__(self, obj):
        self.obj = obj

    def read(self):
        return json.dumps(self.obj).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def main():
    rep = load_module("rep_v31", "pipelines/fetch_progress_reporter.py")
    prog = load_module("prog_v31", "scripts/build_fetch_progress.py")

    # 1) 上报器：首次创建 progress/ 目录时 GET 404 必须继续 PUT
    env_keys = ("TARIFF_PROGRESS_SITE", "GITHUB_TOKEN", "GITHUB_RUN_ID")
    old_env = {k: os.environ.get(k) for k in env_keys}
    orig_urlopen = rep.urllib.request.urlopen
    try:
        os.environ.update(TARIFF_PROGRESS_SITE="unicom", GITHUB_TOKEN="fake", GITHUB_RUN_ID="777")
        calls = []

        def fake_urlopen(req, timeout=15):
            calls.append((req.get_method(), req.full_url))
            if req.get_method() == "GET":
                raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, None)
            body = json.loads(req.data.decode("utf-8"))
            assert body["content"]
            return _Resp({"content": body["content"]})

        rep.urllib.request.urlopen = fake_urlopen
        r = rep.ProgressReporter("unicom", 32)
        calls.clear()          # 排除构造时 start() 的初始上报
        r._last_sig = None
        out = r._put(7)
        check([c[0] for c in calls] == ["GET", "PUT"],
              "GET 404 后继续执行 PUT 创建进度文件")
        check(out["done"] == 7 and out["pct"] == 22 and out["run_id"] == "777",
              "首次创建即写入真实板块计数")
        check(r._last_sig[0] == 7, "上报成功后记录去重签名")

        # 409 冲突重试后仍可成功
        calls.clear()
        attempts = {"n": 0}

        def conflict_once(req, timeout=15):
            calls.append(req.get_method())
            if req.get_method() == "GET":
                return _Resp({"sha": "oldsha"})
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise urllib.error.HTTPError(req.full_url, 409, "Conflict", {}, None)
            return _Resp({"content": "ok"})

        rep.urllib.request.urlopen = conflict_once
        r._last_sig = None
        r._put(9)
        check(calls.count("PUT") == 2, "写入冲突自动重试")
    finally:
        rep.urllib.request.urlopen = orig_urlopen
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    # 2) 汇总器：四站同口径，且运行中优先采纳匹配 run_id 的真实上报
    running = {"id": 777, "status": "in_progress"}
    completed = {"id": 777, "status": "completed", "conclusion": "success"}
    orig_report = prog.real_report_of
    try:
        prog.real_report_of = lambda *a, **kw: {
            "site": "unicom", "run_id": "777", "done": 12, "total": 32}
        infos = {}
        for key, label in (("mobile", "移动"), ("unicom", "联通"),
                           ("telecom", "电信"), ("gb", "广电")):
            infos[key] = prog.compute_site(key, label, running, [],
                                           False, "rdtscx/tariff", "", "04:25:46", {})
        check(all(infos[k][1] == "report" and infos[k][0]["state"] == "running"
                  and infos[k][0]["pct"] == 38 for k in infos),
              "四站运行中均以真实上报驱动动态进度")
        # 主工作流短暂 completed 但上报仍属本轮时，不提前跳成 100%
        check(prog.compute_site("gb", "广电", completed, [], False,
                                "rdtscx/tariff", "", "04:25:46", {})[1] == "report",
              "运行上报优先于短暂 completed 判定")
        # 切到下一轮 run_id 后旧上报不得冒用
        prog.real_report_of = lambda *a, **kw: {"run_id": "999", "done": 30, "total": 32}
        for key, label in (("mobile", "移动"), ("unicom", "联通"),
                           ("telecom", "电信"), ("gb", "广电")):
            info, src = prog.compute_site(key, label, running, [],
                                          False, "rdtscx/tariff", "", "04:25:46", {})
            check(src == "unknown" and info["pct"] is None,
                  "%s 拒绝旧轮次上报" % key)
    finally:
        prog.real_report_of = orig_report

    prog_src = (ROOT / "scripts/build_fetch_progress.py").read_text("utf-8")
    check('created=>=%s' in prog_src and "for page in range(1, 9)" in prog_src,
          "分省运行检测按节拍窗口分页而非固定 200 条")

    # 3) 四站管线与工作流接入一致
    for rel, site in (
        ("pipelines/mobile/fetcher.py", "mobile"),
        ("pipelines/unicom_pipeline.py", "unicom"),
        ("pipelines/telecom_pipeline.py", "telecom"),
        ("pipelines/gb_pipeline.py", "gb"),
    ):
        src = (ROOT / rel).read_text("utf-8")
        check("ProgressReporter(\"%s\"" % site in src and
              ("rep.advance(" in src or "rep.update(" in src),
              "%s 逐板块真实上报" % rel)
        wf = (ROOT / ".github/workflows" / (
            {"mobile": "mobile-build.yml", "unicom": "unicom-build.yml",
             "telecom": "telecom-build.yml", "gb": "gb-build.yml"}[site])).read_text("utf-8")
        check('TARIFF_PROGRESS_SITE: "%s"' % site in wf and "GITHUB_TOKEN:" in wf,
              "%s 工作流注入上报凭据" % site)

    # 4) 前端：四站统一动态进度条 + 打开弹窗持续轮询
    html = (ROOT / "index.html").read_text("utf-8")
    check(".st-pg.run{" in html and "@keyframes stpgFlow" in html,
          "运行中进度条轨道与填充均有动态条纹动画")
    check(".st-pgf.run{background-color:var(--ac);background-image:linear-gradient" in html,
          "动态条纹进度条使用主题色")
    check("stStopProgressPoll()" in html and "ST.pTimer = setInterval(stLoadProgress, 20000)" in html,
          "弹窗打开期间持续轮询四站进度")
    check('body += \'<div class="st-pg\' + (running ? " run" : "")' in html,
          "四站 running 状态统一添加动态条类")
    check("openStatus()" in html and "closeStatus()" in html,
          "弹窗开关绑定轮询生命周期")

    # 5) Pages 保底部署：框架版本哈希变化也必须触发重建，避免前端修复长期落后线上
    guard = (ROOT / "scripts/pages_deploy_guard.py").read_text("utf-8")
    check('"framework.json"' in guard and 'if path == "framework.json":' in guard,
          "Pages 保底比对框架版本哈希")

    print("RESULT %d/%d" % (ok, ok + fail))
    return 0 if not fail else 1


if __name__ == "__main__":
    sys.exit(main())
