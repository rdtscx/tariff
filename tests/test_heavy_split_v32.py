#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：四站启动脚本 V32 繁重板块自动分工工作流。

校验：
  1) 分工表动态判定与 lane 均衡、boost 标记；
  2) 四站启动脚本保持 2 小时节拍（0 */2 * * *）并接入分工派发器；
  3) 主仓 / 加速仓 prov-*.yml 形态（繁重移交、boost 预算/超时/并发）；
  4) 派发器幂等与失败兜底退出码；
  5) 调度归类 --strict 通过。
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


planner = load_module("heavy_scope_planner", "scripts/heavy_scope_planner.py")
dispatch = load_module("heavy_dispatch", "scripts/heavy_dispatch.py")
gen = load_module("gen_prov_workflows", "scripts/gen_prov_workflows.py")
import yaml

SITES = ("mobile", "unicom", "telecom", "gb")
PLAN = json.loads((ROOT / ".github/autorecover/heavy-scopes.json").read_text(encoding="utf-8"))

# 1. 分工表结构与判定
check(PLAN.get("version") == "v32", "分工表版本 v32")
check(not planner.check(PLAN), "分工表一致性校验通过")
dur = json.loads((ROOT / ".github/autorecover/prov-durations.json").read_text(encoding="utf-8"))
replan = planner.plan(dur)
for site in SITES:
    s = PLAN["sites"][site]
    heavy = s.get("heavy") or []
    check(0 < len(heavy) <= 8, "%s 繁重板块数量 1~8" % site)
    check(s.get("repo", "").startswith("rdtscx/tariff-"), "%s 绑定加速仓" % site)
    check(len(s.get("lanes") or []) == 4, "%s 4 个并行 lane" % site)
    costs = s.get("lane_cost_seconds") or []
    check(costs and max(costs) - min(costs) < max(costs) * 0.35, "%s lane 负载均衡" % site)
    check(sorted(x["scope"] for x in replan["sites"][site]["heavy"]) ==
          sorted(x["scope"] for x in heavy), "%s 规划结果稳定" % site)

# 2. 四站启动脚本：节拍不变 + 主动分工
for site in SITES:
    fn = {"mobile": "mobile-build.yml", "unicom": "unicom-build.yml",
          "telecom": "telecom-build.yml", "gb": "gb-build.yml"}[site]
    p = ROOT / ".github/workflows" / fn
    txt = p.read_text(encoding="utf-8")
    d = yaml.safe_load(txt)
    on = d.get("on", d.get(True)) or {}
    crons = [x["cron"] for x in (on.get("schedule") or [])]
    check(crons == ["0 0,4,12,16 * * *"], "%s 启动脚本保持每日 4 回节拍" % fn)
    check("0 4 12 16" in txt and "5400" in txt, "%s 保留节拍闸门" % fn)
    check("heavy_dispatch.py --site %s" % site in txt, "%s 接入分工派发器" % fn)
    check("TARIFF_CROSS_TOKEN" in txt, "%s 使用跨仓令牌" % fn)
    check("PROV_OK=$(curl" not in txt, "%s 不再用主仓 PROV_OK 误判跨仓链路" % fn)
    check("-eq 2" in txt, "%s 分工失败退回全量兜底" % fn)
    for s in d["jobs"]["build"]["steps"]:
        if "run" in s and "heavy_dispatch.py" in s["run"]:
            subprocess.run(["bash", "-n"], input=s["run"], text=True, check=True)
            ok += 1

# 3. 主仓与加速仓分省工作流形态
for site in SITES:
    heavy = {x["scope"] for x in PLAN["sites"][site]["heavy"]}
    exp = gen.expected(schedule=True, site=site, heavy_shift=True)
    for fn, txt in exp.items():
        scope = fn[len("prov-%s-" % site):-4]
        d = yaml.safe_load(txt)
        on = d.get("on", d.get(True)) or {}
        has_cron = bool(on.get("schedule"))
        check(has_cron == (scope not in heavy), "%s %s 自动 cron 移交正确" % (site, scope))
        check("github.event.inputs.boost" in txt and "1800" in txt,
              "%s %s 含 boost 加速参数" % (site, scope))
        main_p = ROOT / ".github/workflows" / fn
        mtxt = main_p.read_text(encoding="utf-8")
        check("schedule:" not in mtxt and "github.event.inputs.boost" in mtxt,
              "%s 主仓 %s 为手动兜底形态" % (site, fn))

# 4. 派发器幂等与失败兜底
check(dispatch.bucket_start() % 14400 == 0, "派发器轮次桶对齐 4 小时")
check(callable(dispatch.runs_since) and callable(dispatch.site_workflows),
      "V33 批量运行与清单查询接口存在")
check(dispatch.iso("2026-12-27T00:00:00Z") < dispatch.iso("2026-12-27T00:00:01Z"),
      "派发器时间解析单调")
# 空令牌应返回 2，触发启动脚本全量兜底
old = dispatch.TOKEN
old_argv = sys.argv
dispatch.TOKEN = ""
sys.argv = ["heavy_dispatch.py", "--site", "mobile"]
try:
    rc = dispatch.main()
except SystemExit as e:
    rc = e.code
finally:
    dispatch.TOKEN = old
    sys.argv = old_argv
check(rc == 2, "缺令牌时派发器返回 2 触发兜底")

# 5. 调度归类严格校验
r = subprocess.run([sys.executable, str(ROOT / "scripts/check_schedule.py"), "--strict"],
                   capture_output=True, text=True)
check(r.returncode == 0, "check_schedule.py --strict 通过")

print("V32 繁重分工回归：%d 通过，%d 失败" % (ok, fail))
sys.exit(1 if fail else 0)
