#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：V33 变化历史与抓取状态同步守门 + 二次抓取核验取消确认。

杜绝「抓取状态已更新、变化历史仍是旧版本」：
  1) 四站启动脚本不再用主仓 PROV_OK 误判跨仓分省链路；
  2) heavy_dispatch 一次性编排全站点（繁重 boost + 轻量），幂等且失败返回 2；
  3) prov_commit_worker --check-pending 只读输出待汇聚产物；
  4) fetch-status 写入 hist_pending 并在有未汇聚产物时补派发汇聚器；
  5) 汇聚成功后回刷 fetch-status 清除标记，前端据此提示并重新拉历史；
  6) 五项历史变化二次抓取验证已彻底取消，无任何残留引用。
"""
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, str(ROOT / "scripts"))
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


import yaml

dispatch = load_module("hd_v33", "scripts/heavy_dispatch.py")
worker = load_module("pcw_v33", "scripts/prov_commit_worker.py")

# 1. 四站启动脚本：跨仓总编排、无主仓 PROV_OK 误判
for site, fn in [("mobile", "mobile-build.yml"), ("unicom", "unicom-build.yml"),
                 ("telecom", "telecom-build.yml"), ("gb", "gb-build.yml")]:
    txt = (ROOT / ".github/workflows" / fn).read_text(encoding="utf-8")
    check("PROV_OK=$(curl" not in txt, "%s 无主仓 PROV_OK 误判" % fn)
    check("heavy_dispatch.py --site %s" % site in txt, "%s 接入 V33 总编排" % fn)
    check("TARIFF_CROSS_TOKEN" in txt and "-eq 2" in txt, "%s 跨仓令牌与失败兜底" % fn)
    d = yaml.safe_load(txt)
    on = d.get("on", d.get(True)) or {}
    check([x["cron"] for x in (on.get("schedule") or [])] == ["0 0,4,12,16 * * *"],
          "%s 保持每日 4 回一次" % fn)
    for s in d["jobs"]["build"]["steps"]:
        if "run" in s and "heavy_dispatch.py" in s["run"]:
            subprocess.run(["bash", "-n"], input=s["run"], text=True, check=True)
            ok += 1

# 2. heavy_dispatch 批量幂等查询（离线 mock，不发真实网络请求）
calls = []


def fake_call(method, path, repo, token, body=None):
    calls.append((method, path, body))
    if method == "GET" and "/actions/runs?" in path:
        return {"workflow_runs": [
            {"path": ".github/workflows/prov-mobile-beijing.yml",
             "event": "workflow_dispatch", "created_at": "2026-12-27T02:01:00Z"},
            {"path": ".github/workflows/prov-mobile-shanghai.yml",
             "event": "push", "created_at": "2026-12-27T02:27:00Z"},
            {"path": ".github/workflows/prov-mobile-xizang.yml",
             "event": "schedule", "created_at": "2026-12-26T00:01:00Z"},
        ]}
    if method == "GET" and "/actions/workflows?" in path:
        return {"workflows": [
            {"path": ".github/workflows/prov-mobile-beijing.yml"},
            {"path": ".github/workflows/prov-mobile-shanghai.yml"},
            {"path": ".github/workflows/prov-mobile-xizang.yml"},
            {"path": ".github/workflows/mobile-build.yml"},
        ]}
    return {}


start = dispatch.iso("2026-12-27T02:00:00Z")
old_call = dispatch.call
dispatch.call = fake_call
try:
    have = dispatch.runs_since("rdtscx/tariff-yidong", start, "tok")
    check(have == {"prov-mobile-beijing.yml"}, "runs_since 只计本轮桶内工作流")
    want = dispatch.site_workflows("rdtscx/tariff-yidong", "mobile", "tok")
    check(want == ["prov-mobile-beijing.yml", "prov-mobile-shanghai.yml",
                   "prov-mobile-xizang.yml"], "site_workflows 精确过滤本站点")
finally:
    dispatch.call = old_call

# 3. prov_commit_worker --check-pending 只读模式
old_pending = worker.pending
worker.pending = lambda: [
    {"id": 1, "name": "prov-mobile-beijing", "repo": "rdtscx/tariff-yidong",
     "created_at": "2026-12-27T02:10:00Z", "size": 100},
    {"id": 2, "name": "prov-unicom-jiangsu", "repo": "rdtscx/tariff-liantong",
     "created_at": "2026-12-27T00:10:00Z", "size": 200},
]
old_argv = sys.argv
sys.argv = ["prov_commit_worker.py", "--check-pending"]
try:
    rc = worker.main()
finally:
    worker.pending = old_pending
    sys.argv = old_argv
check(rc == 0, "--check-pending 返回 0")
check(worker.artifact_round({"created_at": "2026-12-27T02:10:00Z"}) ==
      worker.artifact_round({"created_at": "2026-12-27T03:50:00Z"}),
      "artifact_round 归属同一 4 小时轮次桶")

# 4. fetch-status 与汇聚器、前端的同步守门闭环
fs = (ROOT / ".github/workflows/fetch-status.yml").read_text(encoding="utf-8")
check("--check-pending" in fs, "fetch-status 检测待汇聚分省产物")
check('"hist_pending": hist_pending' in fs, "fetch-status 输出 hist_pending")
check("hist_pending=%d" in fs and "steps.status.outputs.hist_pending == '1'" in fs,
      "有未汇聚产物时触发守门步骤")
check("WF=prov-commit-worker.yml" in fs, "守门补派发汇聚器")
pcw = (ROOT / ".github/workflows/prov-commit-worker.yml").read_text(encoding="utf-8")
check("WF=fetch-status.yml" in pcw and "hist_pending" in pcw,
      "汇聚成功后回刷抓取状态清除标记")
idx = (ROOT / "index.html").read_text(encoding="utf-8")
check("ST.last.hist_pending" in idx and "|hist:\"" in idx,
      "前端显示同步中提示且汇聚完成后刷新历史")
for fn, txt in [("fetch-status.yml", fs), ("prov-commit-worker.yml", pcw)]:
    d = yaml.safe_load(txt)
    for job in d["jobs"].values():
        for s in job["steps"]:
            if "run" in s:
                subprocess.run(["bash", "-n"], input=s["run"], text=True, check=True)
    ok += 1

# 5. V35 恢复全局二次抓取核验（历史同步守门保持不变）
check((ROOT / ".github/workflows/refetch-verify.yml").exists(), "核验工作流已恢复")
check((ROOT / "scripts/verify_change_refetch.py").exists(), "核验脚本已恢复")
all_wf = "\n".join(p.read_text(encoding="utf-8", errors="ignore")
                   for p in (ROOT / ".github/workflows").glob("*.yml"))
check("refetch-verify" in all_wf and "REFETCH_" in all_wf,
      "全局五项标签核验已接回工作流")
cs = (ROOT / "scripts/check_schedule.py").read_text(encoding="utf-8")
check("refetch-verify.yml" in cs, "调度清单已纳入二次核验")

# 6. 调度严格校验
r = subprocess.run([sys.executable, str(ROOT / "scripts/check_schedule.py"), "--strict"],
                   capture_output=True, text=True)
check(r.returncode == 0, "check_schedule.py --strict 通过")

print("V33 历史同步守门 + V35 核验恢复回归：%d 通过，%d 失败" % (ok, fail))
sys.exit(1 if fail else 0)
