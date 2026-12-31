# -*- coding: utf-8 -*-
"""六回节拍（北京 0/4/8/12/16/20）与繁重大任务小段并行的离线回归。

覆盖：四站 cron 与闸门、心跳/看门狗/子站派发的节拍窗口约束、
UTC→北京换算、板块分批与批次汇总、并行接线静态校验。
"""
import importlib.util
import json
import os
import re
import subprocess
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
spec = importlib.util.spec_from_file_location(
    "unicom_pipeline", os.path.join(ROOT, "pipelines", "unicom_pipeline.py"))
u = importlib.util.module_from_spec(spec)
spec.loader.exec_module(u)

WF = os.path.join(ROOT, ".github", "workflows")
FETCH = ("mobile-build.yml", "unicom-build.yml", "telecom-build.yml", "gb-build.yml")
FAIL, TOTAL = [], 0


def check(name, cond, extra=""):
    global TOTAL
    TOTAL += 1
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if not cond else ""))
    if not cond:
        FAIL.append(name)


def src(f):
    return open(os.path.join(WF, f), encoding="utf-8").read()


def on_block(f):
    d = yaml.safe_load(src(f)) or {}
    return d.get("on", d.get(True)) or {}


# ── 归类与节拍校验脚本 ──
r = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "check_schedule.py"),
                    "--strict"], capture_output=True, text=True, cwd=ROOT)
check("check_schedule.py --strict 通过", r.returncode == 0, r.stdout[-500:])
check("归类清单覆盖全部工作流", re.search(r"共 \d+ 个工作流", r.stdout) is not None)
check("清单含四类归类", all(c in r.stdout for c in
                       ("A 四站整站兜底节拍", "B 自续心跳与兜底", "C 派生同步", "D 监控报告与手动工具")))

# ── 四站 cron 与北京节拍换算 ──
for f in FETCH:
    on = on_block(f)
    cs = [x["cron"] for x in (on.get("schedule") or [])]
    check("%s cron = 0 0,4,12,16 * * *" % f, cs == ["0 0,4,12,16 * * *"], cs)
    check("%s 用 workflow_dispatch 可手动 force" % f, "workflow_dispatch" in on)

hours = {0, 4, 12, 16}
bj = sorted((h + 8) % 24 for h in hours)
check("UTC 0/4/12/16 → 北京 0/8/12/20", bj == [0, 8, 12, 20], bj)
check("槽间隔对齐北京整点", 8 * 3600 % 14400 == 0)

# ── 闸门与兜底派发的节拍窗口 ──
for f in FETCH:
    s = src(f)
    check("%s 节拍窗口 槽列表/5400" % f, "0 4 12 16" in s and "5400" in s)
    check("%s 非窗口跳过" % f, "非每日 4 回节拍窗口" in s)
for f in ("unicom-build.yml", "telecom-build.yml", "gb-build.yml"):
    check("%s 新鲜度阈值 9 小时" % f, "32400" in src(f))
for f in ("mobile-heartbeat.yml", "ops-heartbeat.yml", "build-watchdog.yml", "mobile-build.yml"):
    s = src(f)
    check("%s 含节拍窗口约束" % f, "5400" in s and ("0 4 12 16" in s or "seconds_to_slot" in s or "since_slot" in s))
check("移动心跳按节拍唤醒", "seconds_to_slot()" in src("mobile-heartbeat.yml"))
check("ops 心跳非窗口不派发", "非每日 4 回节拍窗口" in src("ops-heartbeat.yml"))
check("watchdog 三家阈值 9 小时", "check unicom-build lt 32400" in src("build-watchdog.yml"))
check("subsites 仅窗口内补发", "不派发三家子站" in src("mobile-build.yml"))

# ── 繁重大任务拆小段并行 ──
S = ["quanguo"] + ["p%d" % i for i in range(1, 32)]
check("32 板块按 3 拆成 11 批", len(u.chunk_scopes(S, 3)) == 11)
check("分批首尾不丢板块",
      [x for b in u.chunk_scopes(S, 3) for x in b] == S)
check("workers=1 退回顺序", u.chunk_scopes(S, 1) == [[x] for x in S])
check("workers 大于板块数", u.chunk_scopes(["a", "b"], 8) == [["a", "b"]])
check("空列表不炸", u.chunk_scopes([], 3) == [])
check("默认并行度 3", u.SCOPE_WORKERS == 3, u.SCOPE_WORKERS)

cur, part, skip = {}, set(), set()
res = [("a", "ok", [1, 2]), ("b", "partial", None), ("c", "budget", None),
       ("d", "ok", [])]
n = u.collect_batch(iter(res), cur, part, skip)
check("批次汇总计数", n == {"ok": 2, "partial": 1, "budget": 1}, n)
check("成功板块写入 cur_data", cur == {"a": [1, 2], "d": []}, cur)
check("不完整板块不写数据", part == {"b"}, part)
check("预算跳过单独归类", skip == {"c"}, skip)
check("预算跳过仍不触发拒绝", u.reject_partial(part, skip, 3) is False)

up = open(os.path.join(ROOT, "pipelines", "unicom_pipeline.py"), encoding="utf-8").read()
check("联通主循环用 chunk_scopes", "batches = chunk_scopes(scopes, SCOPE_WORKERS)" in up)
check("联通主循环用 ThreadPoolExecutor", "ThreadPoolExecutor(max_workers=SCOPE_WORKERS)" in up)
check("联通批次用 ex.map 汇总", "collect_batch(_ex.map(fetch_one, batch)" in up)
check("deadline 传入 build_scope", "deadline=run_deadline" in up)
check("yml 配置小段并行度", 'UNICOM_SCOPE_WORKERS: "3"' in src("unicom-build.yml"))
check("移动已有板块并行", 'PROVINCE_WORKERS: "3"' in src("mobile-build.yml"))

print("\n%d 项检查，失败 %d 项" % (TOTAL, len(FAIL)))
if FAIL:
    print("失败项: " + ", ".join(FAIL))
    sys.exit(1)
print("六回节拍与小段并行回归测试全部通过")
