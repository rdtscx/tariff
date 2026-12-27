#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V37「当前字段」全链路自动修正器（主站 + 三个子站）。

防止「变化历史里显示旧字段」同类缺陷复发。此类缺陷有两个来源，缺一不可：

  1. 后端包 <site>/data/hist_full.json 的 cur（当前完整字段）：
     · V36 之前 modified_before 变动前旧值混进 cur 并覆盖在架字段；
     · 联通/电信/广电子站在架条目为 {title, detail}，旧版 collect_cur 只认
       主站 {name, fields}，导致三子站 cur 100% 回落历史快照（下线日期、
       资费标准等可能过期，长文本还被历史快照 600 字截断）。
  2. 前端 index.html 的当前字段优先级：
     · histCurrentFull 把 af / c.modified_after（该轮历史快照）排在
       HIST_CUR 与在架 D.items 之前，即使后端包已修正，弹窗仍显示旧值；
     · 主站抓取状态二级页 / 自定义页直接展示「完整内容（修改后）」af，
       完全绕开当前全量字段；
     · 主站全国索引详情弹窗用 HIST_CUR 覆盖索引自带的在架字段。

本脚本纯本地、幂等、不依赖网络或令牌：
    python3 scripts/fix_current_fields.py --check   # 只读审计，有缺陷返回 1
    python3 scripts/fix_current_fields.py --apply   # 自动修正后端包 + 前端页面 + 台账
    python3 scripts/fix_current_fields.py --apply --json /tmp/fix.json
"""
import argparse
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_history_full as bhf          # noqa: E402
import sync_history_full as sync          # noqa: E402

V = 37
STATUS_V = sync.STATUS_V

HIST_CURRENT_OLD = """/* 当前完整信息：修改后快照 → 全量 cur → 在架 D.items → 空（不编造） */
function histCurrentFull(name, c, af){
  var f = null;
  if(af && Object.keys(af).length){ f = af; }
  if(!f && c){
    var m = (c.modified_after || {})[name];
    if(m && Object.keys(m).length){ f = m; }
  }
  if(!f && HIST_CUR && HIST_CUR[name] && Object.keys(HIST_CUR[name]).length){ f = HIST_CUR[name]; }
  if(!f && D && D.items){
    for(var i = 0; i < D.items.length; i++){
      if(D.items[i] && D.items[i].name === name && D.items[i].fields){
        f = D.items[i].fields; break;
      }
    }
  }
  return f || {};
}"""

HIST_CURRENT_NEW = """/* __V37_CURRENT_FIRST：当前完整信息：在架 D.items → 全量 HIST_CUR → 修改后快照 → 空（不编造）
   历史快照（af / modified_after）只代表该轮变动当时的值，绝不能覆盖在架最新字段。 */
function histCurrentFull(name, c, af){
  var f = null;
  if(D && D.items){
    for(var i = 0; i < D.items.length; i++){
      if(D.items[i] && D.items[i].name === name && D.items[i].fields){
        f = D.items[i].fields; break;
      }
    }
  }
  if(!f && HIST_CUR && HIST_CUR[name] && Object.keys(HIST_CUR[name]).length){ f = HIST_CUR[name]; }
  if(!f && af && Object.keys(af).length){ f = af; }
  if(!f && c){
    var m = (c.modified_after || {})[name];
    if(m && Object.keys(m).length){ f = m; }
  }
  return f || {};
}"""

CROSS_FULL_OLD = """var CU_FULL = {}, CU_FULL_P = null;
function loadCrossFull(){
  if(CU_FULL_P){ return CU_FULL_P; }
  CU_FULL_P = Promise.all(CU_OPS.map(function(o){
    if(o.key === "mobile"){
      return loadHistFull().then(function(){ CU_FULL.mobile = HIST_FULL || {}; });
    }
    return __j(o.base + "hist_full.json").then(function(j){
      CU_FULL[o.key] = (j && j.det) || {};
    }).catch(function(){ CU_FULL[o.key] = {}; });
  }));
  return CU_FULL_P;
}"""

CROSS_FULL_NEW = """var CU_FULL = {}, CU_CUR = {}, CU_FULL_P = null;
function loadCrossFull(){
  if(CU_FULL_P){ return CU_FULL_P; }
  CU_FULL_P = Promise.all(CU_OPS.map(function(o){
    if(o.key === "mobile"){
      return loadHistFull().then(function(){ CU_FULL.mobile = HIST_FULL || {}; CU_CUR.mobile = HIST_CUR || {}; });
    }
    return __j(o.base + "hist_full.json").then(function(j){
      CU_FULL[o.key] = (j && j.det) || {};
      CU_CUR[o.key] = (j && j.cur) || {};
    }).catch(function(){ CU_FULL[o.key] = {}; CU_CUR[o.key] = {}; });
  }));
  return CU_FULL_P;
}
/* __V37_CURRENT_FIRST：跨站弹窗取「该运营商当前全量字段」，历史快照只作兜底 */
function cuCurrentFull(op, name, c, af){
  var map = CU_CUR[op] || (op === "mobile" ? HIST_CUR : null);
  if(map && map[name] && Object.keys(map[name]).length){ return map[name]; }
  if(op === "mobile"){ return histCurrentFull(name, c, af); }
  return (af && Object.keys(af).length) ? af : {};
}"""

# (文件路径相对 ROOT, 补丁名, 旧片段, 新片段)
FRONTEND_PATCHES = [
    (p, "histCurrentFull@" + (p or "main"), HIST_CURRENT_OLD, HIST_CURRENT_NEW)
    for p in ("index.html", "lt/index.html", "dx/index.html", "gd/index.html")
] + [
    ("index.html", "qindex-detail-merge",
     "  var merged = Object.assign({}, it.fields || {}, curF || {});",
     "  var merged = Object.assign({}, curF || {}, it.fields || {}); /* __V37_CURRENT_FIRST：在架索引字段优先 */"),
    ("index.html", "cross-full-cur",
     CROSS_FULL_OLD, CROSS_FULL_NEW),
    ("index.html", "stdOpen-mod-full",
     """      box.innerHTML = '<div class="dfnote">' + esc(HIST_NOTE.mod) + '</div>' + histDiffRows(rows, bf, af) +
        '<div class="dfsub">完整内容（修改后）</div>' + histSnapRows(af || {});""",
     """      box.innerHTML = '<div class="dfnote">' + esc(HIST_NOTE.mod) + '</div>' + histDiffRows(rows, bf, af) +
        '<div class="dfsub">完整内容（当前全量）</div>' + histSnapRows(cuCurrentFull(STD.key, name, c, af));"""),
    ("index.html", "stdOpen-paint-wait",
     """  if(!c.modified_details && !c.added_details && !c.removed_details && !c.restored_details){
    cuDetBlock(STD.key, stdWhen(r.ts, tz), c.prov, function(blk){
      if(blk){ Object.keys(blk).forEach(function(k){ c[k] = blk[k]; }); }
    });
  }
  paint();""",
     """  if(!c.modified_details && !c.added_details && !c.removed_details && !c.restored_details){
    cuDetBlock(STD.key, stdWhen(r.ts, tz), c.prov, function(blk){
      if(blk){ Object.keys(blk).forEach(function(k){ c[k] = blk[k]; }); }
    });
  }
  if(!CU_CUR[STD.key] && CU_FULL_P){ CU_FULL_P.then(paint).catch(paint); } else { paint(); }"""),
    ("index.html", "cuOpenChip-mod-full",
     """      box.innerHTML = '<div class="dfnote">' + esc(note) + '</div>' + histDiffRows(rows, bf, af) +
        '<div class="dfsub">完整内容（修改后）</div>' + histSnapRows(af || {});""",
     """      box.innerHTML = '<div class="dfnote">' + esc(note) + '</div>' + histDiffRows(rows, bf, af) +
        '<div class="dfsub">完整内容（当前全量）</div>' + histSnapRows(cuCurrentFull(op, name, c, af));"""),
    ("index.html", "cuOpenChip-paint-wait",
     """  var fullBlk = (HIST_FULL && HIST_FULL[h.ts] && HIST_FULL[h.ts][c.prov]) || null;
  if(fullBlk && !hasDet){ Object.keys(fullBlk).forEach(function(k){ c[k] = fullBlk[k]; }); }
  paint();""",
     """  var fullBlk = (HIST_FULL && HIST_FULL[h.ts] && HIST_FULL[h.ts][c.prov]) || null;
  if(fullBlk && !hasDet){ Object.keys(fullBlk).forEach(function(k){ c[k] = fullBlk[k]; }); }
  if(!CU_CUR[op] && CU_FULL_P){ CU_FULL_P.then(paint).catch(paint); } else { paint(); }"""),
]


def read_text(path):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except Exception:
        return None


def expected_site(d, site, tz):
    """重算该站应有包文本，并审计「在架字段零冲突」「不含截断快照」。"""
    data_dir = os.path.join(ROOT, d, "data")
    hist = bhf.read_json(os.path.join(data_dir, "history.json"))
    if not isinstance(hist, list) or not hist:
        return None
    names = bhf.hist_names(hist)
    det = bhf.collect_det(data_dir, hist, tz)
    live = bhf.live_current(data_dir, names)
    text, stat = bhf.expected_payload(d, site, tz)
    cur = (json.loads(text).get("cur") or {}) if text else {}
    conflict = sum(1 for n, f in live.items() if cur.get(n) != f)
    truncated = sum(1 for f in cur.values()
                    if any(isinstance(v, str) and v.endswith("…")
                           and len(v) in (101, 601) for v in f.values()))
    return {
        "text": text, "stat": stat, "live": len(live), "cur": len(cur),
        "conflict": conflict, "truncated": truncated,
        "path": os.path.join(data_dir, "hist_full.json"),
    }


def audit_backend():
    """返回 (issues, sites)。issues 每项 {kind, target, detail, local}。"""
    issues, sites = [], {}
    dir_by_site = {v[0]: d for d, v in bhf.SITES.items()}
    for d, (site, tz) in bhf.SITES.items():
        exp = expected_site(d, site, tz)
        if not exp:
            issues.append({"kind": "source", "target": site,
                           "detail": "history.json 不可读", "local": True})
            continue
        ok = (read_text(exp["path"]) == exp["text"])
        sites[site] = {"site": site, "ok": ok, "live": exp["live"], "cur": exp["cur"],
                       "conflict": exp["conflict"], "truncated": exp["truncated"],
                       "bytes": len(exp["text"].encode("utf-8"))}
        if not ok:
            issues.append({"kind": "stale_pack", "target": site,
                           "detail": "全量包与当前在架/历史产物不一致", "local": True})
        if exp["conflict"]:
            issues.append({"kind": "live_conflict", "target": site,
                           "detail": "%d 个在架业务 cur 与最新字段不符" % exp["conflict"],
                           "local": True})
    led = bhf.read_json(sync.STATUS_PATH)
    if not isinstance(led, dict) or led.get("v") != STATUS_V:
        issues.append({"kind": "ledger", "target": "-",
                       "detail": "灯塔台账缺失或版本异常", "local": True})
    else:
        for site in sites:
            p = os.path.join(ROOT, dir_by_site[site], "data", "hist_full.json")
            h = sync.sha256_file(p) if os.path.isfile(p) else ""
            if ((led.get("sites") or {}).get(site) or {}).get("sha256") != h:
                issues.append({"kind": "ledger_sha", "target": site,
                               "detail": "灯塔台账 sha256 与落盘包不一致", "local": True})
    return issues, sites


def audit_frontend():
    """返回 (issues, patches)。每项补丁状态：ok / broken / unknown。"""
    issues, rows, cache = [], [], {}
    for path, name, old, new in FRONTEND_PATCHES:
        if path not in cache:
            cache[path] = read_text(os.path.join(ROOT, path))
        txt = cache[path]
        if txt is None:
            st = "unknown"
        elif new in txt:
            st = "ok"
        elif old in txt:
            st = "broken"
        else:
            st = "unknown"
        rows.append({"file": path, "name": name, "state": st})
        if st == "broken":
            issues.append({"kind": "frontend", "target": path + ":" + name,
                           "detail": "历史旧快照优先于当前在架字段", "local": True})
        elif st == "unknown":
            issues.append({"kind": "frontend_unknown", "target": path + ":" + name,
                           "detail": "页面结构已变更，自动修正器无法识别", "local": False})
    return issues, rows


def apply_backend():
    changed = []
    for d, (site, tz) in bhf.SITES.items():
        exp = expected_site(d, site, tz)
        if not exp:
            continue
        if bhf.atomic_write(exp["path"], exp["text"]):
            changed.append(site)
    status_changed = sync.write_status(sync.snapshots())
    pp = os.path.join(ROOT, "scripts", "build_parallel_sources.py")
    parallel_ok = os.path.isfile(pp)
    if parallel_ok:
        r = subprocess.run([sys.executable, pp], capture_output=True, text=True, cwd=ROOT)
        parallel_ok = (r.returncode == 0)
        if not parallel_ok:
            print("[fix-current-fields] parallel-sources 更新失败:",
                  r.stderr[-300:], file=sys.stderr)
    return changed, status_changed, parallel_ok


def apply_frontend():
    changed, cache = [], {}
    for path, name, old, new in FRONTEND_PATCHES:
        full = os.path.join(ROOT, path)
        if path not in cache:
            cache[path] = read_text(full)
        txt = cache[path]
        if txt is None or new in txt or old not in txt:
            continue
        txt = txt.replace(old, new, 1)
        cache[path] = txt
        if bhf.atomic_write(full, txt):
            changed.append(path + ":" + name)
    return changed


def refresh_framework(frontend_changed):
    """前端页面被修正后，同步重算框架哈希 / 版本台账 / 站点包（两轮收敛）。"""
    if not frontend_changed:
        return False
    cmds = ["scripts/build_site_bundle.py", "scripts/gen_framework_hash.py",
            "scripts/gen_version_days.py"] * 2
    for rel in cmds:
        r = subprocess.run([sys.executable, os.path.join(ROOT, rel)],
                           capture_output=True, text=True, cwd=ROOT)
        if r.returncode != 0:
            print("[fix-current-fields] 框架哈希刷新失败 %s: %s" %
                  (rel, r.stderr[-300:]), file=sys.stderr)
            return False
    # 框架哈希变更会影响并联清单，最后追平一次
    r = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "build_parallel_sources.py")],
                       capture_output=True, text=True, cwd=ROOT)
    if r.returncode != 0:
        print("[fix-current-fields] 并联清单追平失败:", r.stderr[-300:], file=sys.stderr)
        return False
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--json", default="")
    a = ap.parse_args()
    be_issues, sites = audit_backend()
    fe_issues, patches = audit_frontend()
    actions = {"backend": [], "status": False, "parallel": False,
               "frontend": [], "framework": False}
    if a.apply:
        actions["backend"], actions["status"], actions["parallel"] = apply_backend()
        actions["frontend"] = apply_frontend()
        actions["framework"] = refresh_framework(bool(actions["frontend"]))
        be_issues, sites = audit_backend()
        fe_issues, patches = audit_frontend()
    issues = be_issues + fe_issues
    blocking = [x for x in issues if x.get("local", True)]
    out = {
        "v": V, "apply": a.apply, "ok": not blocking,
        "issues": issues, "sites": sites, "actions": actions,
        "patches": patches,
    }
    for site, row in sites.items():
        print("[fix-current-fields]", site, "in_live", row["live"],
              "cur", row["cur"], "conflict", row["conflict"],
              "truncated", row["truncated"], "pack_ok", row["ok"])
    print("[fix-current-fields] 前端补丁 %d 项，%s；问题 %d 项（阻断 %d 项）" %
          (len(patches), "已全部就位" if all(p["state"] == "ok" for p in patches) else "存在待修正",
           len(issues), len(blocking)))
    if a.apply:
        print("[fix-current-fields] 自愈动作：后端重建 %s，台账 %s，并联清单 %s，前端 %d 项，框架哈希 %s" %
              (actions["backend"] or "无变化", "刷新" if actions["status"] else "一致",
               "刷新" if actions["parallel"] else "一致", len(actions["frontend"]),
               "刷新" if actions["framework"] else "无需"))
    else:
        for x in issues:
            print("  - [%s] %s: %s" % (x["kind"], x["target"], x["detail"]))
    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2)
    return 0 if not blocking else 1


if __name__ == "__main__":
    sys.exit(main())
