#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：V37 主站与三子站「历史旧快照覆盖在架当前字段」同类缺陷防复发。

V36 只修了主站 cur 的来源，仍残留两类同类缺陷：
  A. 后端：三子站在架条目为 {title, detail}，旧版 collect_cur 只认主站
     {name, fields}，导致三子站 cur 100% 回落历史快照（下线日期、资费
     标准等过期，长文本还被 600 字截断）；
  B. 前端：histCurrentFull 把 af / modified_after 排在 HIST_CUR 与在架
     D.items 之前；主站抓取状态二级页与自定义页直接展示「完整内容（修改后）」
     的 af，绕开当前全量字段；全国索引详情弹窗用 HIST_CUR 覆盖在架索引字段。

校验：
  1) 主站 name/fields 与三子站 title/detail 在架字段提取一致；
  2) 在架数据永远优先于任何历史快照；
  3) 四站落盘 hist_full.json 的 cur 与在架字段零冲突；
  4) 四站页面当前字段优先级与跨站弹窗补丁就位；
  5) 自动修正脚本 --check 与 --apply 幂等通过，且能把旧页面修回新版。
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, str(ROOT / "scripts"))
import build_history_full as bhf  # noqa: E402
import fix_current_fields as fcf  # noqa: E402

ok = fail = 0


def check(cond, label):
    global ok, fail
    if cond:
        ok += 1
    else:
        fail += 1
        print("FAIL:", label)


# 1) 两种在架条目结构都能提取当前完整字段
live = bhf.live_fields_from_items([
    {"name": "移动业务", "fields": {"下线日期": "2027年1月31日", "资费标准": "10元/月"}},
    {"title": "联通业务", "fee": "59", "firstLevel": "套餐",
     "detail": {"name": "联通业务", "offDate": "2027-12-31", "feesStandard": "59"}},
])
check(live.get("移动业务", {}).get("下线日期") == "2027年1月31日",
      "主站 name/fields 在架字段提取")
check(live.get("联通业务", {}).get("offDate") == "2027-12-31",
      "子站 title/detail 在架字段提取")
check(live.get("联通业务", {}).get("fee") == "59",
      "子站顶层业务字段保留")

# 2) 在架优先于历史快照（含 modified_before / modified_after）
tmp = tempfile.mkdtemp(prefix="v37_cur_")
try:
    os.makedirs(os.path.join(tmp, "data"))
    prov = {"items": [
        {"title": "子站业务", "detail": {"name": "子站业务", "offDate": "2027-01-31"}},
        {"name": "移动业务", "fields": {"下线日期": "2027年1月31日"}},
    ]}
    with open(os.path.join(tmp, "data", "beijing.json"), "w", encoding="utf-8") as f:
        json.dump(prov, f, ensure_ascii=False)
    det = {"2026-12-25 00:00:00": {"beijing": {
        "modified_before": {"子站业务": {"offDate": "2026-12-31"},
                            "移动业务": {"fields": {"下线日期": "2026年12月31日"}}},
        "modified_after": {"子站业务": {"offDate": "2026-12-31"},
                           "移动业务": {"fields": {"下线日期": "2026年12月31日"}}},
        "removed_details": {"已下架业务": {"offDate": "2025-01-01"}},
    }}}
    names = {"子站业务", "移动业务", "已下架业务"}
    cur = bhf.collect_cur(os.path.join(tmp, "data"), names, det)
    check(cur["子站业务"]["offDate"] == "2027-01-31",
          "子站在架最新下线日期不被历史快照覆盖")
    check(cur["移动业务"]["下线日期"] == "2027年1月31日",
          "主站在架最新下线日期不被旧值覆盖")
    check(cur["已下架业务"]["offDate"] == "2025-01-01",
          "已不在架业务仍回落最近真实快照")
finally:
    shutil.rmtree(tmp)

# 3) 四站落盘包与在架字段零冲突
for d, (site, tz) in bhf.SITES.items():
    exp = fcf.expected_site(d, site, tz)
    check(exp is not None and exp["conflict"] == 0,
          "%s 在架业务 cur 与当前字段零冲突" % site)
    disk = bhf.read_json(os.path.join(ROOT, d, "data", "hist_full.json"))
    check(disk == json.loads(exp["text"]), "%s 落盘 hist_full.json 与重算一致" % site)

# 4) 四站前端当前字段优先级
for page in ("index.html", "lt/index.html", "dx/index.html", "gd/index.html"):
    txt = (ROOT / page).read_text(encoding="utf-8")
    fn = txt.split("function histCurrentFull(", 1)[-1].split("\n}", 1)[0]
    check("__V37_CURRENT_FIRST" in txt, "%s 含 V37 当前字段优先标记" % page)
    check(fn.find("HIST_CUR") < fn.find("if(!f && af"),
          "%s HIST_CUR 优先于历史快照 af" % page)
    check(fn.find("D.items") < fn.find("HIST_CUR"),
          "%s 在架 D.items 优先于 HIST_CUR" % page)
main_html = (ROOT / "index.html").read_text(encoding="utf-8")
check("function cuCurrentFull(" in main_html and "CU_CUR" in main_html,
      "主站跨站页有 cuCurrentFull 当前全量来源")
check("histSnapRows(cuCurrentFull(STD.key, name, c, af))" in main_html
      and "histSnapRows(cuCurrentFull(op, name, c, af))" in main_html,
      "抓取状态二级页与自定义页不再直接展示历史快照")
check("完整内容（修改后）" not in main_html,
      "主站无「完整内容（修改后）」旧快照展示")
check("Object.assign({}, curF || {}, it.fields || {})" in main_html,
      "全国索引详情弹窗在架字段优先")

# 5) 自动修正脚本审计 + 幂等自愈（临时目录验证旧页面可被修回）
issues, patches = fcf.audit_frontend()
check(all(p["state"] == "ok" for p in patches), "前端 10 项补丁全部就位")
check(not [x for x in issues if x.get("local", True)], "无阻断性前端缺陷")

tmp = tempfile.mkdtemp(prefix="v37_patch_")
try:
    old_page = os.path.join(tmp, "index.html")
    Path(old_page).write_text(fcf.HIST_CURRENT_OLD, encoding="utf-8")
    old_root, old_patches = fcf.ROOT, fcf.FRONTEND_PATCHES
    try:
        fcf.ROOT = tmp
        fcf.FRONTEND_PATCHES = [("index.html", "histCurrentFull@main",
                                 fcf.HIST_CURRENT_OLD, fcf.HIST_CURRENT_NEW)]
        changed = fcf.apply_frontend()
        check(len(changed) == 1, "自动修正器识别并修复旧版页面")
        check(Path(old_page).read_text(encoding="utf-8") == fcf.HIST_CURRENT_NEW,
              "修正后页面与 V37 标准片段一致")
        check(fcf.apply_frontend() == [], "重复运行无写入（幂等）")
    finally:
        fcf.ROOT, fcf.FRONTEND_PATCHES = old_root, old_patches
finally:
    shutil.rmtree(tmp)

r = subprocess.run([sys.executable, str(ROOT / "scripts" / "fix_current_fields.py"), "--check"],
                   capture_output=True, text=True)
check(r.returncode == 0, "fix_current_fields.py --check 通过")

print("V37 主站与三子站当前字段防复发回归：%d 通过，%d 失败" % (ok, fail))
sys.exit(1 if fail else 0)
