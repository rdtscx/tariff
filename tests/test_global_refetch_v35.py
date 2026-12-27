#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：V35 恢复全局五项标签二次抓取核验 + 与 V34 河南界限并存。

  1) refetch-verify.yml / verify_change_refetch.py 恢复且接线完整；
  2) 汇聚器在派生同步前派发全局核验，且与 workflow_run 去重；
  3) rebase 冲突保留本地已核验产物（-X theirs）；
  4) 河南独立裁决窗口内全局核验暂缓写回，避免两套核验同写一轮历史；
  5) 移动网关 OpenSSL 3 旧版重协商修复，定向二次抓取可用。
"""
import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "pipelines" / "mobile"))

ok = fail = 0


def check(cond, label):
    global ok, fail
    if cond:
        ok += 1
    else:
        fail += 1
        print("FAIL:", label)


def rd(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


wf = rd(".github/workflows/refetch-verify.yml")
worker = rd(".github/workflows/prov-commit-worker.yml")
vs = rd("scripts/verify_change_refetch.py")
sched = rd("scripts/check_schedule.py")

# 1) 恢复文件与工作流接线
check("name: Change Refetch Verify" in wf, "全局核验工作流名称")
check('"Province Commit Worker"' in wf and "workflow_dispatch:" in wf,
      "事件触发 + 手动兜底")
check("group: framework-bundle" in wf, "与派生打包共用串行组")
check("REFETCH_TARGETED" in wf and "verify_change_refetch.py --apply --skip-packs" in wf,
      "定向二次抓取并交由工作流统一刷新流式包")
check("TARGETED_REFEXCHERS" in vs and "apply_corrections" in vs,
      "四站定向抓取器与误判修正存在")
check("import uuid\n\nROOT" in vs, "清理重复 import")
check("refetch-verify.yml" in sched and "V35 全局二次抓取核验恢复" in sched,
      "调度归类与严格校验纳入全局核验")

# 2) 汇聚器派发位置与去重
i_refetch = worker.find("WF=refetch-verify.yml")
i_provpack = worker.find("prov-pack-sync.yml")
i_histpack = worker.find("history-pack-sync.yml")
check(0 < i_refetch < i_provpack < i_histpack,
      "全局核验在所有派生同步之前派发")
check("RECENT=" in worker and '"ref":"main"' in worker,
      "与 workflow_run 触发去重，避免重复排队")
check("不恢复已取消的全局二次抓取核验" not in worker,
      "汇聚器注释与恢复后的现状一致")

# 3) rebase 冲突策略
check("-X theirs" in wf and "-X ours" not in wf,
      "rebase 冲突优先保留本地已核验产物")
check('REFETCH_DEADLINE: "2700"' in wf and "timeout-minutes: 70" in wf,
      "预算覆盖移动多轮积压且工作流超时留有余量")

# 4) 河南裁决窗口保护
import henan_guard as hg  # noqa: E402
import verify_change_refetch as vcr  # noqa: E402

args = argparse.Namespace(history_ts="", force=False, max_rounds=1,
                          max_scopes=1, deadline=10, full_scope=False, apply=True)
orig_load = hg.load_state
try:
    hg.load_state = lambda root=None: {"pending": {"mobile": "verifying"}}
    check(vcr.verify_site("mobile", args) is None,
          "河南待裁决时全局核验跳过该站")
finally:
    hg.load_state = orig_load
check("henan_guard" in vs and "STATE_ACTIVE" in vs, "核验脚本接入河南状态机")

# 5) 移动网关 OpenSSL 3 旧版重协商修复
import fetcher  # noqa: E402
import urllib.request  # noqa: E402

opener = fetcher._build_opener()
ctx = next(h._context for h in opener.handlers
           if isinstance(h, urllib.request.HTTPSHandler) and getattr(h, "_context", None))
check(bool(ctx.options & 0x40000),
      "移动 opener 允许旧版 TLS 重协商（避免 UNSAFE_LEGACY_RENEGOTIATION_DISABLED）")

# 6) 调度严格校验与语法
r = subprocess.run([sys.executable, str(ROOT / "scripts" / "check_schedule.py"), "--strict"],
                   cwd=str(ROOT), capture_output=True, text=True)
check(r.returncode == 0, "调度严格检查通过")
for p in ("scripts/verify_change_refetch.py", "scripts/check_schedule.py",
          "scripts/henan_guard.py", "pipelines/mobile/fetcher.py"):
    c = subprocess.run([sys.executable, "-m", "py_compile", str(ROOT / p)],
                       capture_output=True, text=True)
    check(c.returncode == 0, "语法检查：%s" % p)

print("全局核验恢复 V35 回归：通过 %d，失败 %d" % (ok, fail))
raise SystemExit(1 if fail else 0)
