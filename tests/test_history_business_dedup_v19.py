# -*- coding: utf-8 -*-
"""__V19_HIST_DEDUP 回归：变化历史各标签业务跨记录全量去重。

覆盖：
  1. 纯函数口径：首次保留、载荷/计数同步、不同标签互不干扰、
     同记录内重复、空记录删除、note/recovered 保留、幂等；
  2. 真实产物：四站 history.json / history_recent.json / 日包 / 详情分片
     全量去重且口径一致；
  3. 前端 __normHist 兜底：四站静态断言 + Node 执行页面函数比对真实数据；
  4. 生成端与自愈链路：build_site、pipeline_common、workflow 接入；
  5. 既有能力与缓存版本未破坏。
"""
import glob
import gzip
import json
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
from business_event_dedup import (TYPES, dedup_history_events,
                                  dedup_history_events_v38, event_ledger,
                                  strip_events_from_shard)  # noqa: E402

PAGES = ["index.html", "gd/index.html", "dx/index.html", "lt/index.html"]
SITES = {"mobile": "", "unicom": "lt/", "telecom": "dx/", "gb": "gd/"}
FAIL, TOTAL = [], 0


def check(name, cond, extra=""):
    global TOTAL
    TOTAL += 1
    print(("PASS " if cond else "FAIL ") + name
          + ((" :: " + str(extra)[:300]) if not cond else ""))
    if not cond:
        FAIL.append(name)


def rd(p):
    return open(os.path.join(ROOT, p), encoding="utf-8").read()


def jd(p):
    return json.load(open(os.path.join(ROOT, p), encoding="utf-8"))


def events(hist):
    """(板块, 标签, 业务名) -> 出现次数（历史累计）。"""
    c = {}
    for r in hist:
        for sec, blk in r.items():
            if sec in ("ts", "recovered") or not isinstance(blk, dict):
                continue
            for t in TYPES:
                for n in (blk.get(t + "_names") or []):
                    k = (sec, t, n)
                    c[k] = c.get(k, 0) + 1
    return c


def events_24h_dup(hist):
    """按 V38 口径检查真实重复事件（同日严格 + 跨天仅非修改类按签名）。

    V19 原 24 小时滚动窗口对所有四类标签一律去重，与 V38「非同一天允许
    字段修改重合」冲突，会把跨天真实调价误报成重复。这里统一到 V38 口径。
    """
    from business_event_dedup import event_signature
    seen_day, seen_content, dup = set(), {}, []
    for r in sorted(hist, key=lambda x: str(x.get("ts") or "")):
        day = str(r.get("ts") or "")[:10]
        for sec, blk in r.items():
            if sec in ("ts", "recovered") or not isinstance(blk, dict):
                continue
            for tp in TYPES:
                for n in (blk.get(tp + "_names") or []):
                    k = (sec, tp, n)
                    dk = (sec, tp, n, day)
                    sig = event_signature(blk, tp, n)
                    if dk in seen_day or (tp != "modified" and
                                          sig in seen_content.get(k, ())):
                        dup.append((k, r.get("ts")))
                        continue
                    seen_day.add(dk)
                    seen_content.setdefault(k, set()).add(sig)
    return dup


print("=== ① 纯函数口径 ===")
h = [
    {"ts": "2026-12-01 01:00:00", "beijing": {
        "removed": 2, "removed_names": ["A", "B"],
        "removed_details": {"A": {"x": 1}, "B": {"x": 2}},
        "removed_dates": {"A": "2026-12-01", "B": "2026-12-02"},
        "removed_provs": {"A": ["hebei"], "B": ["hainan"]}}},
    {"ts": "2026-12-02 01:00:00", "beijing": {
        "removed": 2, "removed_names": ["A", "C", "C"],
        "removed_details": {"A": {"x": 1}, "C": {"x": 3}},
        "removed_dates": {"A": "2026-12-01", "C": "2026-12-03"},
        "removed_provs": {"A": ["hebei"], "C": ["hainan"]}}},
    {"ts": "2026-12-03 01:00:00", "beijing": {
        "added": 1, "added_names": ["A"], "added_details": {"A": {"x": 1}}}},
    {"ts": "2026-12-04 01:00:00", "beijing": {
        "removed": 2, "removed_names": ["A", "D"],
        "removed_details": {"A": {"x": 1}, "D": {"x": 4}}}},
]
out, st = dedup_history_events(h, window_seconds=None)
check("统计：去重事件数", st["removed_events"] == 3, st)
check("统计：删空记录", st["dropped_records"] == 0, st)
check("输出记录数", len(out) == 4, len(out))
b2 = out[1]["beijing"]
check("首次保留、后续同名删除", b2["removed_names"] == ["C"], b2)
check("计数随业务名修正", b2["removed"] == 1, b2)
check("details 同步清理", b2["removed_details"] == {"C": {"x": 3}}, b2)
check("dates 同步清理", b2["removed_dates"] == {"C": "2026-12-03"}, b2)
check("provs 同步清理", b2["removed_provs"] == {"C": ["hainan"]}, b2)
check("不同标签互不干扰（下架→上架保留）",
      out[2]["beijing"]["added_names"] == ["A"], out[2])
check("同记录内重复列名只留一个", b2["removed_names"].count("C") == 1)
out2, st2 = dedup_history_events(out, window_seconds=None)
check("幂等：二次运行无事件被删", st2["removed_events"] == 0, st2)
check("幂等：输出一致", json.dumps(out2, ensure_ascii=False, sort_keys=True) ==
      json.dumps(out, ensure_ascii=False, sort_keys=True))
check("台账键完整", event_ledger(out) ==
      {("beijing", "removed", "A"), ("beijing", "removed", "B"),
       ("beijing", "removed", "C"), ("beijing", "removed", "D"),
       ("beijing", "added", "A")})
note = [{"ts": "2026-12-01 01:00:00", "beijing": {"note": "baseline"}},
        {"ts": "2026-12-02 01:00:00", "recovered": True, "beijing": {"added": 0, "added_names": []}}]
o, s = dedup_history_events(note)
check("note / recovered 记录保留", len(o) == 2 and s["dropped_records"] == 0, (o, s))
# 默认 24 小时滚动窗口：24h 内重复剔除，超过 24h 再次出现视为新一轮真实变化
w = [
    {"ts": "2026-12-01 01:00:00", "beijing": {"removed": 1, "removed_names": ["A"]}},
    {"ts": "2026-12-01 20:00:00", "beijing": {"removed": 1, "removed_names": ["A", "B"]}},
    {"ts": "2026-12-03 02:00:00", "beijing": {"removed": 1, "removed_names": ["A"]}},
]
wo, ws = dedup_history_events(w)
check("24h 窗口内重复剔除且新事件保留",
      len(wo) == 3 and wo[0]["beijing"]["removed_names"] == ["A"]
      and wo[1]["beijing"]["removed_names"] == ["B"], (wo, ws))
check("超 24h 再次出现视为新一轮真实变化",
      len(wo) == 3 and wo[2]["ts"] == "2026-12-03 02:00:00"
      and wo[2]["beijing"]["removed_names"] == ["A"], (wo, ws))
wo2, ws2 = dedup_history_events(wo)
check("24h 窗口口径幂等", ws2["removed_events"] == 0 and wo2 == wo, ws2)
shard = {"beijing": {"removed_details": {"A": {}, "C": {}},
                     "removed_dates": {"A": "x", "C": "y"},
                     "removed_list": ["A", {"name": "C"}]}}
sh2, n = strip_events_from_shard(shard, {("beijing", "removed", "A")})
check("分片载荷清理", n == 3 and sh2["beijing"]["removed_details"] == {"C": {}}
      and sh2["beijing"]["removed_list"] == [{"name": "C"}], (n, sh2))

print("\n=== ② 真实产物全量去重 ===")
for site, sub in SITES.items():
    p = sub + "data/history.json"
    hist = jd(p)
    dup = events_24h_dup(hist)
    check(site + " history.json 无 24h 窗口内重复业务事件", not dup, dup[:3])
    o, s = dedup_history_events_v38(hist)
    check(site + " 自愈幂等（无需再改）",
          s["removed_events"] == 0 and s["dropped_records"] == 0
          and json.dumps(o, ensure_ascii=False, sort_keys=True) ==
          json.dumps(hist, ensure_ascii=False, sort_keys=True), s)
    # 摘要计数与业务名条数一致
    bad = []
    for r in hist:
        for sec, blk in r.items():
            if sec in ("ts", "recovered") or not isinstance(blk, dict):
                continue
            for t in TYPES:
                if t in blk and t + "_names" in blk and blk[t] != len(blk[t + "_names"]):
                    bad.append((r["ts"], sec, t, blk[t], len(blk[t + "_names"])))
    check(site + " 计数与业务名条数一致", not bad, bad[:3])
    # 最近 7 天摘要是全量子集
    rp = sub + "data/history_recent.json"
    if os.path.isfile(os.path.join(ROOT, rp)):
        recent = jd(rp)
        full = {json.dumps(r, ensure_ascii=False, sort_keys=True) for r in hist}
        check(site + " history_recent 与全量一致",
              all(json.dumps(r, ensure_ascii=False, sort_keys=True) in full for r in recent))
        check(site + " history_recent 无 24h 窗口内重复事件",
              not events_24h_dup(recent), events_24h_dup(recent)[:3])
    # 日包 entries 与 history.json 一致且无重复
    ents = []
    for f in glob.glob(os.path.join(ROOT, sub + "data/hpacks/day-*.json.gz")):
        d = json.loads(gzip.open(f, "rt", encoding="utf-8").read())
        ents.extend(d.get("entries") or [])
    dup2 = events_24h_dup(ents)
    check(site + " 日包无 24h 窗口内重复业务事件",
          not dup2, dup2[:3])
    check(site + " 日包条目与 history.json 一致",
          {str(r.get("ts")) for r in ents} == {str(r.get("ts")) for r in hist}
          and len(ents) == len(hist), (len(ents), len(hist)))

print("\n=== ③ 前端兜底（静态 + Node 真实数据） ===")
for p in PAGES:
    s = rd(p)
    check(p + " V19 标记", "__V19_HIST_DEDUP" in s)
    check(p + " histDedupEvents 定义", "function histDedupEvents(list){" in s)
    check(p + " __normHist 接出去重", "return histDedupEvents(out);" in s)
    check(p + " 四类标签口径", 'var TYPES = ["added","removed","modified","restored"];' in s)
    check(p + " 24 小时滚动窗口口径", "var WIN = 86400;" in s and "tsec - first <= WIN" in s)
    check(p + " 台账键含板块/标签/业务名", 'var key = c.prov + "|" + t + "|" + n;' in s)
    check(p + " 载荷与计数同步", "if(v[n] !== undefined){ delete v[n]; }" in s
          and "if(typeof c[t] === \"number\"){ c[t] = keep.length; }" in s)
    check(p + " recovered/note 保留", "if(alive || kept || r.recovered){ out.push(r); }" in s
          and "recovered:!!h.recovered" in s)
    check(p + " V11–V18 能力保留", all(t in s for t in
          ["__TREND_V11", "__TREND_V12_FULL", "__TREND_V13_RANGE",
           "__TREND_V15_SMOOTH", "__TREND_V16_LOG",
           "__TREND_V16_NATIONAL", "__TREND_V17_NAT_OVERVIEW", "涉及省份"]))

RUNNER = r'''
const fs = require('fs'), vm = require('vm');
const [page, fxPath] = process.argv.slice(2);
const s = fs.readFileSync(page, 'utf8');
const i = s.indexOf('function histDedupEvents(list){');
const j = s.indexOf('function __normHist(raw){', i);
const code = s.slice(i, j);
const fx = JSON.parse(fs.readFileSync(fxPath, 'utf8'));
const ctx = { console, String, Object, Array, Math, JSON, Date };
vm.createContext(ctx);
vm.runInContext(code, ctx);
const out = ctx.histDedupEvents(fx.input);
process.stdout.write(JSON.stringify(out));
'''
with tempfile.TemporaryDirectory() as td:
    runner = os.path.join(td, "r.js")
    open(runner, "w", encoding="utf-8").write(RUNNER)
    fp = os.path.join(td, "fx.json")
    # 构造与 __normHist 等价的输入（含重复事件），验证前端与 Python 口径一致
    src = [
        {"ts": "2026-12-01 01:00:00", "changes": [
            {"prov": "beijing", "name": "北京", "removed": 2,
             "removed_names": ["A", "B"], "removed_provs": {"A": ["hebei"]}}]},
        {"ts": "2026-12-01 10:00:00", "changes": [
            {"prov": "beijing", "name": "北京", "removed": 2,
             "removed_names": ["A", "C"], "removed_provs": {"A": ["hebei"], "C": ["hainan"]}}]},
        {"ts": "2026-12-03 01:00:00", "changes": [
            {"prov": "beijing", "name": "北京", "added": 1, "added_names": ["A"]}]},
    ]
    py_hist = []
    for r in src:
        rec = {"ts": r["ts"]}
        for c in r["changes"]:
            blk = {k: v for k, v in c.items() if k not in ("prov", "name")}
            rec[c["prov"]] = blk
        py_hist.append(rec)
    py_out, py_st = dedup_history_events(py_hist)
    open(fp, "w", encoding="utf-8").write(json.dumps({"input": src}, ensure_ascii=False))
    r = subprocess.run(["node", runner, os.path.join(ROOT, "index.html"), fp],
                       capture_output=True, text=True)
    check("Node 执行前端去重函数", r.returncode == 0, r.stderr[:300])
    if r.returncode == 0:
        js_out = json.loads(r.stdout)
        check("前端与 Python 口径一致（记录数）", len(js_out) == len(py_out),
              (len(js_out), len(py_out)))
        js_ev = []
        for rec in js_out:
            for c in rec["changes"]:
                for t in TYPES:
                    for n in (c.get(t + "_names") or []):
                        js_ev.append((c["prov"], t, n))
        check("前端输出无重复事件", len(js_ev) == len(set(js_ev)), js_ev)
        check("前端保留不同标签生命周期",
              ("beijing", "removed", "A") in js_ev and ("beijing", "added", "A") in js_ev)
        rm = next(c for r in js_out for c in r["changes"] if c.get("removed_names"))
        check("前端计数与载荷同步",
              rm["removed"] == 1 and rm["removed_names"] == ["C"]
              and rm["removed_provs"] == {"C": ["hainan"]}, rm)

print("\n=== ④ 生成端 / 自愈 / 工作流 ===")
bs = rd("scripts/build_site.py")
check("主站生成端写出前去重", "from business_event_dedup import dedup_history_events_v38" in bs
      and "history, _dst = dedup_history_events_v38(history)" in bs
      and bs.index("history, _dst = dedup_history_events_v38(history)") > bs.index("def _write_history_split(")
      and bs.index("history, _dst = dedup_history_events_v38(history)") < bs.rindex("hist_dir = os.path.join(data_dir, \"hist\")"))
pc = rd("pipelines/pipeline_common.py")
check("子站共用写出口去重", "history, _dst = dedup_history_events_v38(history)" in pc
      and "os.replace(hp + \".tmp\", hp)" in pc)
check("三子站均调用 split_history", all(
    "split_history(out_dir)" in rd("pipelines/%s_pipeline.py" % x)
    for x in ("unicom", "telecom", "gb")))
wf = rd(".github/workflows/history-pack-sync.yml")
check("工作流自愈步骤", "python3 scripts/dedup_history_business.py --apply" in wf
      and wf.index("python3 scripts/dedup_history_business.py --apply") < wf.index("python3 scripts/build_history_packs.py"))
check("自愈脚本存在", os.path.isfile(os.path.join(ROOT, "scripts/dedup_history_business.py")))
mrc = rd("scripts/merge_round_commit.py")
check("轮次合并入库即去重，防前后端口径分裂",
      "from dedup_history_business import process_site as dedup_site" in mrc
      and "dedup_site(site, apply=True)" in mrc
      and mrc.index("dedup_site(site, apply=True)") > mrc.index("merge_histories("))
r = subprocess.run([sys.executable, os.path.join(ROOT, "scripts/dedup_history_business.py"), "--check"],
                   capture_output=True, text=True)
check("自愈 --check 幂等通过", r.returncode == 0, (r.stdout + r.stderr)[-300:])
r2 = subprocess.run([sys.executable, os.path.join(ROOT, "scripts/build_history_packs.py"), "--check"],
                    capture_output=True, text=True)
check("日包 --check 通过", r2.returncode == 0, (r2.stdout + r2.stderr)[-300:])

print("\n=== ⑤ 缓存版本与既有测试能力 ===")
for p in ["sw.js", "gd/sw.js", "dx/sw.js", "lt/sw.js"]:
    m = re.search(r"var VERSION = 'v(\d+)';", rd(p))
    check(p + " 缓存版本不低于 v31", bool(m) and int(m.group(1)) >= 31,
          m.group(0) if m else "")

print("\n总计 %d 项，失败 %d 项" % (TOTAL, len(FAIL)))
if FAIL:
    print("失败项：" + "; ".join(FAIL[:20]))
    raise SystemExit(1)
