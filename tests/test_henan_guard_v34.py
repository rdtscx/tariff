#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：V34 河南大量上下线界限 + 定向二次抓取验证。

  1) 绝对 + 比例双界限，正常波动不误触、异常尖峰必触发；
  2) 触发时冻结河南板块/历史，写 pending 与可疑名单；
  3) 独立二次抓取按完整度与名单吻合率裁决 rejected / confirmed / inconclusive；
  4) 仅河南生效；V35 已恢复全局五项标签核验，两套机制并存且互斥写回。
"""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, str(ROOT / "scripts"))
import henan_guard as hg  # noqa: E402
import merge_round_commit as mrc  # noqa: E402

ok = fail = 0


def check(cond, label):
    global ok, fail
    if cond:
        ok += 1
    else:
        fail += 1
        print("FAIL:", label)


def rd(p):
    return json.loads(open(p, encoding="utf-8").read())


def wr(p, obj):
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


cfg = hg.load_config()
th = cfg["thresholds"]
check(th["off_min"] == 100 and th["on_min"] == 100, "绝对界限 100 条")
check(th["total_min"] == 150 and th["ratio_min"] == 0.06, "比例界限 150 条且 6%")
check(th["ratio_base_min"] == 50, "小基数不按比例误触")

# 历史真实分布：正常最大 74、异常 1564/1639/1585
for off, on, base, want in [(0, 0, 6983, False), (33, 3, 6983, False),
                            (74, 0, 6983, False), (39, 0, 6983, False),
                            (100, 0, 6983, True), (0, 100, 6983, True),
                            (0, 1585, 6983, True), (1564, 0, 6983, True),
                            (1639, 0, 6983, True), (80, 70, 6983, False),
                            (80, 350, 6983, True),
                            (100, 0, 20, True), (80, 70, 20, False)]:
    e = hg.evaluate({"removed": off, "added": on, "restored": 0,
                     "modified": 0}, base, cfg)
    check(e["triggered"] == want,
          "界限 off=%s on=%s base=%s -> %s (reasons=%s)" % (off, on, base, want, e["reasons"]))

all_names = ["业务%03d" % i for i in range(200)]
suspect = hg.suspect_names({"removed_names": all_names[44:],
                            "added_names": [], "restored_names": []})
check(len(suspect["removed"]) == 156, "可疑下架名单完整提取")

# 完整度不足：哪怕名单全部仍在，也不得裁决
d = hg.verify_decision(suspect, all_names[:150], 200, 150, cfg)
check(d["status"] == "inconclusive", "完整度 75% < 85% 时维持冻结")
# 伪下架：二次抓取中 156 条全部仍在 -> 驳回
d = hg.verify_decision(suspect, all_names, 200, 200, cfg)
check(d["status"] == "rejected" and d["off_match"] == 1.0, "伪下架驳回")
# 真下架：二次抓取确实少了这批且完整度达标 -> 确认
d = hg.verify_decision(suspect, all_names[:44], 200, 44, cfg)
check(d["status"] == "inconclusive" and d["completeness"] < 0.85,
      "只剩 22% 的二次抓取仍判未定论（防继续误删）")
# 用更大基线模拟：2000 条中真实下架 100 条，完整度 95% -> 确认
big = ["业务%04d" % i for i in range(2000)]
suspect_big = hg.suspect_names({"removed_names": big[:100],
                                "added_names": [], "restored_names": []})
d = hg.verify_decision(suspect_big, big[100:], 2000, 1900, cfg)
check(d["status"] == "confirmed" and d["completeness"] == 0.95,
      "完整度达标且名单全消失时确认为真实下架")

# 伪上架 / 真实上架
suspect_on = hg.suspect_names({"removed_names": [], "added_names": big[:120],
                               "restored_names": []})
d = hg.verify_decision(suspect_on, big[120:], 2000, 1880, cfg)
check(d["status"] == "rejected", "伪上架（二次抓取中不存在）驳回")
d = hg.verify_decision(suspect_on, big, 2000, 2000, cfg)
check(d["status"] == "confirmed", "真实上架确认")
# 部分吻合 -> 未定论
d = hg.verify_decision(suspect_on, big[60:], 2000, 1940, cfg)
check(d["status"] == "inconclusive", "部分吻合维持冻结")

# 历史记录剔除河南块但保留其他省份
recs = mrc._strip_henan_records([{"ts": "2026-12-27 10:52:10",
                                  "henan": {"removed": 1564},
                                  "hebei": {"modified": 9}}])
check(len(recs) == 1 and "henan" not in recs[0] and recs[0]["hebei"]["modified"] == 9,
      "冻结时只剔除河南历史块，保留其他省份")
check(not mrc._strip_henan_records([{"ts": "t", "henan": {"removed": 1}}]),
      "纯河南记录整条不入库")

# 端到端状态机：触发冻结 -> 独立二次抓取 -> 驳回并清除 pending
with tempfile.TemporaryDirectory() as td:
    data_dir = os.path.join(td, "data")
    online_hist = [{"ts": "2026-12-27 07:27:05", "hebei": {"modified": 1}}]
    wr(os.path.join(data_dir, "henan.json"),
       {"items": [[n, 0, ""] for n in all_names]})
    wr(os.path.join(data_dir, "history.json"), online_hist)

    part_dir = os.path.join(td, "art_bad")
    bad_names = all_names[:44]
    wr(os.path.join(part_dir, "henan.json"),
       {"items": [[n, 0, ""] for n in bad_names]})
    wr(os.path.join(part_dir, "history.json"),
       online_hist + [{"ts": "2026-12-27 10:52:10",
                       "henan": {"removed": 156, "removed_names": all_names[44:],
                                 "added": 0, "restored": 0, "modified": 0},
                       "hebei": {"modified": 2}}])
    parts = [{"site": "mobile", "scope": "henan", "dir": part_dir, "id": 1}]

    freeze, info, paths = mrc.henan_gate("mobile", parts, data_dir, online_hist, root=td)
    check(freeze is True and info.get("triggered"), "超界限时冻结河南入库")
    st = hg.load_state(td)
    check("mobile" in st["pending"], "pending 状态写入")
    pend = hg.load_pending("mobile", td)
    check(len(pend["suspect"]["removed"]) == 156, "可疑下架名单持久化")
    check(len(paths) == 2, "状态与名单纳入提交路径")

    # 独立二次抓取（force+boost）产物与基线一致 -> 驳回伪下架
    verify_dir = os.path.join(td, "art_verify")
    wr(os.path.join(verify_dir, "henan.json"),
       {"items": [[n, 0, ""] for n in all_names]})
    parts2 = [{"site": "mobile", "scope": "henan", "dir": verify_dir, "id": 2}]
    freeze2, info2, _ = mrc.henan_gate("mobile", parts2, data_dir, online_hist, root=td)
    check(freeze2 is False and info2.get("verdict") == "rejected",
          "独立二次抓取驳回伪下架并解冻")
    check("mobile" not in hg.load_state(td)["pending"], "裁决后 pending 清空")
    check(hg.load_pending("mobile", td) is None, "可疑名单文件清理")

    # 二次抓取仍不完整 -> 维持冻结（verifying）
    freeze4, info4, _ = mrc.henan_gate("mobile", parts, data_dir, online_hist, root=td)
    check(freeze4 is True and info4.get("triggered"), "再次超界限再次冻结")
    small_dir = os.path.join(td, "art_again")
    wr(os.path.join(small_dir, "henan.json"),
       {"items": [[n, 0, ""] for n in all_names[:44]]})
    freeze5, info5, _ = mrc.henan_gate(
        "mobile", [{"site": "mobile", "scope": "henan", "dir": small_dir, "id": 3}],
        data_dir, online_hist, root=td)
    check(freeze5 is True and info5.get("verdict") == "inconclusive",
          "二次抓取仍残缺时维持冻结")
    check(hg.load_state(td)["pending"].get("mobile") == "verifying",
          "状态切为 verifying")

# 静态门禁：河南专用验证链路与全局二次核验零残留
worker = (ROOT / ".github/workflows/prov-commit-worker.yml").read_text(encoding="utf-8")
henan_wf = (ROOT / ".github/workflows/henan-change-verify.yml").read_text(encoding="utf-8")
status_wf = (ROOT / ".github/workflows/fetch-status.yml").read_text(encoding="utf-8")
index = (ROOT / "index.html").read_text(encoding="utf-8")
merge_src = (ROOT / "scripts/merge_round_commit.py").read_text(encoding="utf-8")
check("henan_verify == '1'" in worker and "henan-change-verify.yml" in worker,
      "汇聚器超界限派发河南专用验证")
check("schedule:" not in henan_wf and "workflow_dispatch:" in henan_wf,
      "河南验证工作流仅事件触发，不产生抓取节拍")
check('"force": "true"' in henan_wf and '"boost": "true"' in henan_wf,
      "独立二次抓取使用 force+boost")
check("henan_guard.json" in henan_wf, "验证工作流读取河南守护状态")
check("henan_verify" in status_wf and "__V34_HENAN_GUARD" in index,
      "前端提示河南验证状态")
check("henan_gate(" in merge_src and "henan_freeze" in merge_src,
      "合并入库口接入河南冻结与裁决")
for p in (".github/workflows/refetch-verify.yml", "scripts/verify_change_refetch.py"):
    check((ROOT / p).exists(), "V35 全局二次核验已恢复：%s" % p)
r = subprocess.run([sys.executable, str(ROOT / "scripts/check_schedule.py"), "--strict"],
                   cwd=str(ROOT), capture_output=True, text=True)
check(r.returncode == 0, "调度严格检查通过")

print("河南界限 V34 回归：通过 %d，失败 %d" % (ok, fail))
raise SystemExit(1 if fail else 0)
