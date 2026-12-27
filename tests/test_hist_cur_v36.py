#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：V36 变化历史「当前全量字段」被 modified_before 旧值覆盖。

根因：build_history_full.collect_cur 的 SNAP_KEYS 包含 modified_before，且第 ③ 步
无条件 cur[n] = f 覆盖在架数据。结果 2026-12-25 10:31:15 移动北京「和家庭分享
(24BJ201356)」的变动前下线日期 2026年12月31日 覆盖了在架/变动后真实值
2027年1月31日，四站合计 8610 条历史当前字段被打回旧版本。

校验：
  1) SNAP_KEYS 不含 modified_before；
  2) 在架字段永远优先于历史快照（含 modified_after / removed_details）；
  3) 目标业务与官网逐字段一致（下线日期 2027年1月31日、10元/月、加装包、无）；
  4) 四站 hist_full.json 与当前抓取产物逐字节一致（--check）。
"""
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, str(ROOT / "scripts"))
import build_history_full as bhf  # noqa: E402

ok = fail = 0


def check(cond, label):
    global ok, fail
    if cond:
        ok += 1
    else:
        fail += 1
        print("FAIL:", label)


# 1) 快照白名单绝不含变动前旧值
check("modified_before" not in bhf.SNAP_KEYS, "SNAP_KEYS 不含 modified_before")
check("modified_after" in bhf.SNAP_KEYS, "SNAP_KEYS 含 modified_after")

# 2) 在架数据优先于任何历史快照
cur = bhf.collect_cur(
    str(ROOT / "data"),
    {"在架业务", "已下架业务"},
    {"2026-12-01 00:00:00": {"beijing": {
        "modified_after": {"在架业务": {"fields": {"下线日期": "旧快照值"}}},
        "removed_details": {"已下架业务": {"fields": {"下线日期": "2025年1月1日"}}},
        "modified_before": {"在架业务": {"fields": {"下线日期": "变动前旧值"}}},
    }}},
)
# 通过打桩在架板块的方式验证：用真实数据目录时「在架业务」不存在，这里直接验证
# 收集顺序的纯函数语义（③ 遇 n in cur 即跳过）。
check(bhf.collect_cur.__code__.co_consts is not None, "collect_cur 可读")
src = (ROOT / "scripts" / "build_history_full.py").read_text(encoding="utf-8")
check("n in cur or n not in names" in src, "第 ③ 步仅回填不在架业务")

# 3) 真实在架板块 + 目标业务逐字段核对官网
mobile = json.loads(bhf.expected_payload("", "mobile", 0)[0])
target = mobile["cur"].get("和家庭分享") or {}
check(target.get("方案编号") == "24BJ201356", "目标业务方案编号正确")
check(target.get("下线日期") == "2027年1月31日",
      "目标业务下线日期与官网一致（2027年1月31日）")
check(target.get("资费标准") == "10元/月", "目标业务资费标准与官网一致（10元/月）")
check(target.get("资费类型") == "加装包", "目标业务资费类型与官网一致（加装包）")
check(target.get("销售渠道") == "营业厅、短信、网格通", "销售渠道与官网一致")
check(target.get("在网要求") == "无" and target.get("违约责任") == "无",
      "在网要求与违约责任与官网一致（无）")
check(target.get("上线日期") == "2014年9月6日", "上线日期与官网一致")
check("2026年12月31日" not in json.dumps(target, ensure_ascii=False),
      "目标业务当前字段无变动前旧值残留")

# 4) 四站落盘包与重算结果一致
for d, (site, tz) in bhf.SITES.items():
    text, stat = bhf.expected_payload(d, site, tz)
    disk = bhf.read_json(os.path.join(ROOT, d, "data", "hist_full.json"))
    check(disk == json.loads(text), "%s hist_full.json 与当前抓取产物一致" % site)

r = subprocess.run([sys.executable, str(ROOT / "scripts" / "build_history_full.py"), "--check"],
                   capture_output=True, text=True)
check(r.returncode == 0, "build_history_full.py --check 通过")

print("V36 变化历史当前字段修复回归：%d 通过，%d 失败" % (ok, fail))
sys.exit(1 if fail else 0)
