# -*- coding: utf-8 -*-
"""回归：新上线可达（只补搜索索引，不改任何抓取/快照/计数口径）。

用户诉求：对标站今天收到很多「已上架」业务，用户站也要能搜到，
且必须保持用户站自己的优化方案（跨轮累积并集、下架围栏、小段并行、
12 回节拍、趋势图纯绿红双柱与「今天上架」口径）。
"""
import json
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAIL, TOTAL = [], 0


def check(name, cond, extra=""):
    global TOTAL
    TOTAL += 1
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if not cond else ""))
    if not cond:
        FAIL.append(name)


def rd(p):
    with open(os.path.join(ROOT, p), encoding="utf-8") as f:
        return f.read()


print("=== 1) 新上线台账与全国资费索引 ===")
led = json.loads(rd("data/new_online.json"))
q = json.loads(rd("data/qindex.json"))
rows = q.get("items") or []
codes = {str(r[1]).strip() for r in rows if len(r) > 1}
names = {str(r[0]).strip() for r in rows if r}
items = led.get("items") or []
check("台账含节拍每日 4 回", (led.get("cadence") or {}).get("cron") == "0 0,4,12,16 * * *")
check("台账北京小时集合", list((led.get("cadence") or {}).get("beijing_hours") or []) == [0, 8, 12, 20])
check("台账有条目", len(items) > 0, len(items))
check("索引 u/n 一致", q.get("n") == len(rows), (q.get("n"), len(rows)))
check("索引行数不小于台账条数", len(rows) >= len(items))
for e in items:
    f = e.get("fields") or {}
    code = str(f.get("方案编号") or "").strip()
    ok = (code and code in codes) or e.get("name") in names
    check("索引收录 " + str(e.get("name"))[:28], bool(ok))
    off = str(f.get("下线日期") or "")
    m = re.search(r"(\d{4})\D{0,3}(\d{1,2})\D{0,3}(\d{1,2})", off)
    if m:
        d = "%04d-%02d-%02d" % tuple(int(x) for x in m.groups())
        check("台账不含已过期下线业务 " + str(e.get("name"))[:20], d > "2026-12-21")
check("策略声明保持用户优化方案", "跨轮累积并集" in (led.get("policy") or {}).get("keep_user_optimization", ""))
check("策略声明不虚假标注", "不冒充" in (led.get("policy") or {}).get("no_fake_added", "")
      or "不改变化历史" in (led.get("policy") or {}).get("no_fake_added", ""))

print("\n=== 2) 目标新上线（对标站同运营商同省份）可搜 ===")
TARGETS = ["AI智慧盒标准版", "AI智慧盒优惠版", "AI智慧盒三年包",
           "2026年四季度电视优惠36个月礼包-1元档", "电视3年2档",
           "（石）校园客户维系-30元低消", "移动爱家99套餐（2026版）",
           "29.9元50GB全国通用流量月包12个月"]
for n in TARGETS:
    check("可搜 " + n[:26], n in names)

print("\n=== 3) 每轮构建保持可搜（build_site 读台账） ===")
bs = rd("scripts/build_site.py")
check("build_site 读入 new_online 台账", 'new_online.json' in bs)
check("build_site 并入 gq_extra", 'gq_extra.extend(no_items)' in bs)
check("同步脚本存在", os.path.exists(os.path.join(ROOT, "scripts/sync_new_online.py")))
check("同步脚本自检入口", "--check" in rd("scripts/sync_new_online.py"))

print("\n=== 4) 12 回节拍与归类 ===")
wf = rd(".github/workflows/new-online-sync.yml")
check("新上线工作流每两小时", 'cron: "0 */2 * * *"' in wf)
check("工作流与抓取同节拍组排队", "group: tariff-build" in wf)
check("归类脚本补新工作流", '"new-online-sync.yml"' in rd("scripts/check_schedule.py"))
for p in ["index.html", "lt/index.html", "dx/index.html", "gd/index.html"]:
    s = rd(p)
    check(p + " 趋势图实际高度线性刻度与未来蓝柱在", "function trendActualScale(v)" in s and "var BIG = 1000" in s)
    check(p + " 无旧三色图例蓝柱", 'class="tb-pre"' not in s and 'class="trend-lg"' not in s)

print("\n总计 %d 项，失败 %d 项" % (TOTAL, len(FAIL)))
if FAIL:
    print("失败项:", FAIL)
    raise SystemExit(1)
print("新上线可达回归全部通过（口径不变）")
