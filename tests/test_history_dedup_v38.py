# -*- coding: utf-8 -*-
"""__V38_HIST_DEDUP 回归：全历史去重三条规则（四站、全部业务与套餐类型）。

  1. 非同一天：仅允许字段修改(modified)重合；
  2. 同一天：任何内容相同的事件绝不发两遍或多遍（四标签全部适用）；
  3. 所有业务和套餐类型（含全国/各省、新增/下架/恢复/修改/预计上架）全部去重；
     跨天非修改类按事件内容签名去重，真实再次变化（日期/详情不同）保留。
"""
import glob
import gzip
import json
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
from business_event_dedup import (TYPES, dedup_history_events_v38,
                                  event_signature)  # noqa: E402

PAGES = ["index.html", "lt/index.html", "dx/index.html", "gd/index.html"]
SITES = {"mobile": "", "unicom": "lt/", "telecom": "dx/", "gb": "gd/"}
FAIL, TOTAL = [], 0


def check(name, cond, extra=""):
    global TOTAL
    TOTAL += 1
    print(("PASS " if cond else "FAIL ") + name
          + ((" :: " + str(extra)[:300]) if not cond else ""))
    if not cond:
        FAIL.append(name)


def ev_set(hist):
    out = set()
    for r in hist:
        for sec, blk in r.items():
            if sec in ("ts", "recovered") or not isinstance(blk, dict):
                continue
            for t in TYPES:
                for n in (blk.get(t + "_names") or []):
                    out.add((sec, t, n))
    return out


def dup_violations(hist):
    """按 V38 规则扫描：同日重复 + 跨天非修改同内容重复。"""
    seen_day, seen_content, bad = set(), {}, []
    for r in sorted(hist, key=lambda x: str(x.get("ts") or "")):
        day = str(r.get("ts") or "")[:10]
        for sec, blk in r.items():
            if sec in ("ts", "recovered") or not isinstance(blk, dict):
                continue
            for t in TYPES:
                for n in (blk.get(t + "_names") or []):
                    dk = (sec, t, n, day)
                    if dk in seen_day:
                        bad.append(("same_day", r.get("ts"), sec, t, n))
                        continue
                    seen_day.add(dk)
                    sig = event_signature(blk, t, n)
                    ck = (sec, t, n)
                    if t != "modified" and sig in seen_content.get(ck, ()):
                        bad.append(("cross_same_content", r.get("ts"), sec, t, n))
                    else:
                        seen_content.setdefault(ck, set()).add(sig)
    return bad


print("=== ① 三条规则纯函数 ===")
# 规则 2：同一天 00:30 与 20:00 同内容重复（四类标签全部）
same_day = [
    {"ts": "2026-12-27 00:30:00", "hebei": {
        "added": 1, "added_names": ["套餐A"],
        "added_details": {"套餐A": {"fee": "59"}}, "added_dates": {"套餐A": "2026-12-27"},
        "removed": 1, "removed_names": ["套餐B"],
        "removed_details": {"套餐B": {"fee": "39"}}, "removed_dates": {"套餐B": "2026-12-26"},
        "restored": 1, "restored_names": ["套餐C"],
        "restored_details": {"套餐C": {"fee": "19"}}, "restored_dates": {"套餐C": "2026-01-01"},
        "modified": 1, "modified_names": ["套餐D"],
        "modified_after": {"套餐D": {"fee": "99"}}}},
    {"ts": "2026-12-27 20:00:00", "hebei": {
        "added": 1, "added_names": ["套餐A"],
        "added_details": {"套餐A": {"fee": "59"}}, "added_dates": {"套餐A": "2026-12-27"},
        "removed": 1, "removed_names": ["套餐B"],
        "removed_details": {"套餐B": {"fee": "39"}}, "removed_dates": {"套餐B": "2026-12-26"},
        "restored": 1, "restored_names": ["套餐C"],
        "restored_details": {"套餐C": {"fee": "19"}}, "restored_dates": {"套餐C": "2026-01-01"},
        "modified": 1, "modified_names": ["套餐D"],
        "modified_after": {"套餐D": {"fee": "99"}}}},
]
o, s = dedup_history_events_v38(same_day)
check("规则2 同日同内容四类标签全去重", s["removed_events"] == 4
      and len(o) == 1 and not dup_violations(o), (s, o))
check("规则2 计数与载荷同步", o[0]["hebei"]["added"] == 1
      and o[0]["hebei"]["modified_after"] == {"套餐D": {"fee": "99"}})

# 规则 1 + 规则 3：跨天仅 modified 允许重合，其余同内容去重；不同内容保留
cross = [
    {"ts": "2026-12-27 04:28:50", "quanguo": {
        "removed": 1, "removed_names": ["全国业务X"],
        "removed_details": {"全国业务X": {"下线日期": "2026-12-20"}},
        "removed_dates": {"全国业务X": "2026-12-20"},
        "modified": 1, "modified_names": ["全国业务Y"],
        "modified_after": {"全国业务Y": {"资费标准": "10元/月"}}}},
    {"ts": "2026-12-28 06:40:00", "quanguo": {
        "removed": 1, "removed_names": ["全国业务X"],
        "removed_details": {"全国业务X": {"下线日期": "2026-12-20"}},
        "removed_dates": {"全国业务X": "2026-12-20"},
        "modified": 1, "modified_names": ["全国业务Y"],
        "modified_after": {"全国业务Y": {"资费标准": "10元/月"}}}},
    {"ts": "2026-12-28 12:00:00", "quanguo": {
        "removed": 1, "removed_names": ["全国业务X"],
        "removed_details": {"全国业务X": {"下线日期": "2026-12-28"}},
        "removed_dates": {"全国业务X": "2026-12-28"},
        "added": 1, "added_names": ["全国业务Z"],
        "added_details": {"全国业务Z": {"资费标准": "29元/月"}},
        "added_dates": {"全国业务Z": "2026-12-28"}}},
]
o2, s2 = dedup_history_events_v38(cross)
check("规则1 跨天字段修改允许重合", len([r for r in o2 for b in r.values()
      if isinstance(b, dict) and "全国业务Y" in (b.get("modified_names") or [])]) == 2)
check("跨天同内容下架去重", len([r for r in o2 for b in r.values()
      if isinstance(b, dict) and "全国业务X" in (b.get("removed_names") or [])]) == 2)
check("跨天内容不同（新下线日期）保留", any(
      (b.get("removed_dates") or {}).get("全国业务X") == "2026-12-28"
      for r in o2 for b in r.values() if isinstance(b, dict)))
check("不同标签生命周期互不干扰",
      ("quanguo", "added", "全国业务Z") in ev_set(o2)
      and ("quanguo", "removed", "全国业务X") in ev_set(o2))
check("V38 幂等", dedup_history_events_v38(o2)[1]["removed_events"] == 0)
check("V38 无规则违例", not dup_violations(o2), dup_violations(o2)[:3])

print("\n=== ② 四站真实产物全量校验 ===")
for site, sub in SITES.items():
    hist = json.load(open(os.path.join(ROOT, sub, "data/history.json"), encoding="utf-8"))
    bad = dup_violations(hist)
    check(site + " history.json 无同日重复/跨天同内容重复", not bad, bad[:3])
    o3, s3 = dedup_history_events_v38(hist)
    check(site + " 再次去重幂等", s3["removed_events"] == 0
          and json.dumps(o3, ensure_ascii=False, sort_keys=True)
          == json.dumps(hist, ensure_ascii=False, sort_keys=True), s3)
    ents = []
    for f in glob.glob(os.path.join(ROOT, sub, "data/hpacks/day-*.json.gz")):
        d = json.loads(gzip.open(f, "rt", encoding="utf-8").read())
        ents.extend(d.get("entries") or [])
    check(site + " 日包全量无 V38 违例", not dup_violations(ents), dup_violations(ents)[:3])
    check(site + " 日包与 history.json 一致",
          {str(r.get("ts")) for r in ents} == {str(r.get("ts")) for r in hist}
          and len(ents) == len(hist))

print("\n=== ③ 前端 V38 口径 ===")
for p in PAGES:
    s = open(os.path.join(ROOT, p), encoding="utf-8").read()
    check(p + " 含 V38 标记", "__V38_HIST_DEDUP" in s)
    check(p + " 含内容签名函数", "function sigOf(c, t, n){" in s
          and "seenContent[key][sig]" in s)
    check(p + " 仅 modified 跨日豁免", 't !== "modified"' in s)

RUNNER = r'''
const fs = require('fs'), vm = require('vm');
const [page, fxPath] = process.argv.slice(2);
const s = fs.readFileSync(page, 'utf8');
const i = s.indexOf('function histDedupEvents(list){');
const j = s.indexOf('function __normHist(raw){', i);
const ctx = { console, String, Object, Array, Math, JSON, Date };
vm.createContext(ctx);
vm.runInContext(s.slice(i, j), ctx);
const fx = JSON.parse(fs.readFileSync(fxPath, 'utf8'));
process.stdout.write(JSON.stringify(ctx.histDedupEvents(fx.input)));
'''
with tempfile.TemporaryDirectory() as td:
    runner = os.path.join(td, "r.js")
    open(runner, "w", encoding="utf-8").write(RUNNER)
    fp = os.path.join(td, "fx.json")
    fx_in = []
    for r in cross[:2]:
        blocks = [dict(b, prov="quanguo", name="全国")
                  for b in r.values() if isinstance(b, dict)]
        fx_in.append({"ts": r["ts"], "changes": blocks})
    open(fp, "w", encoding="utf-8").write(
        json.dumps({"input": fx_in}, ensure_ascii=False))
    r = subprocess.run(["node", runner, os.path.join(ROOT, "index.html"), fp],
                       capture_output=True, text=True)
    check("Node 执行前端 V38 去重", r.returncode == 0, r.stderr[:300])
    if r.returncode == 0:
        js_out = json.loads(r.stdout)
        js_mod = sum(len(c.get("modified_names") or []) for rec in js_out for c in rec["changes"])
        js_rm = sum(len(c.get("removed_names") or []) for rec in js_out for c in rec["changes"])
        check("前端跨天修改保留 2 条、同内容下架仅 1 条", js_mod == 2 and js_rm == 1,
              (js_mod, js_rm))

print("\n=== ④ 生成/自愈/调度接入 ===")
check("后端生成端接入 V38", "dedup_history_events_v38" in open(
      os.path.join(ROOT, "scripts/build_site.py"), encoding="utf-8").read()
      and "dedup_history_events_v38" in open(
      os.path.join(ROOT, "pipelines/pipeline_common.py"), encoding="utf-8").read())
check("自愈脚本接入 V38", "dedup_history_events_v38" in open(
      os.path.join(ROOT, "scripts/dedup_history_business.py"), encoding="utf-8").read())
r4 = subprocess.run([sys.executable, os.path.join(ROOT, "scripts/dedup_history_business.py"), "--check"],
                    capture_output=True, text=True)
check("自愈 --check 通过", r4.returncode == 0, (r4.stdout + r4.stderr)[-300:])

print("\n总计 %d 项，失败 %d 项" % (TOTAL, len(FAIL)))
if FAIL:
    print("失败项：" + "; ".join(FAIL[:20]))
    raise SystemExit(1)
