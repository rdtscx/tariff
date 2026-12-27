#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""河南大量上下线界限与定向二次验证状态机（V34）。

背景：河南管线偶发大面积伪下架/伪上架（实测 1564 / 1639 条下架、1585 条
恢复），单次抓取不完整却被当成真实业务变动写入变化历史与流式包，下一轮
又整批恢复，造成用户端反复刷屏。

本模块只作用于 henan 板块，与全局五项标签二次抓取核验（refetch-verify）并存：
  1) evaluate()：按绝对 + 比例双界限判定单轮河南是否达到「大量上下线」；
  2) verify_decision()：把独立二次真实抓取的结果与可疑名单比对，给出
     confirmed（确认为真实变动）/ rejected（伪变动，撤销）/ inconclusive
     （二次抓取仍不完整，继续冻结等待下一轮）；
  3) pending/state 读写：状态与可疑名单持久化到 data/henan_guard*.json，
     供汇聚器、专用验证工作流与前端状态提示共用。

界限来源：.github/autorecover/henan-guard.json，可按实测继续调整。
"""
import argparse
import datetime
import hashlib
import json
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG = os.path.join(ROOT, ".github", "autorecover", "henan-guard.json")
STATE_FILE = os.path.join(ROOT, "data", "henan_guard.json")
DETAIL_DIR = os.path.join(ROOT, "data", "henan_guard")
SITES = ("mobile", "unicom", "telecom", "gb")
SCOPE = "henan"
STATE_ACTIVE = ("pending", "verifying")

DEFAULT_CONFIG = {
    "version": 1,
    "scope": SCOPE,
    "thresholds": {"off_min": 100, "on_min": 100, "total_min": 150,
                   "ratio_min": 0.06, "ratio_base_min": 50},
    "verify": {"min_completeness": 0.85, "match_confirm": 0.8,
               "match_reject": 0.2, "max_inconclusive_rounds": 3,
               "boost": True, "force": True},
}


def load_config(path=CONFIG):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            cfg = dict(DEFAULT_CONFIG)
            cfg["thresholds"] = {**DEFAULT_CONFIG["thresholds"],
                                 **(d.get("thresholds") or {})}
            cfg["verify"] = {**DEFAULT_CONFIG["verify"], **(d.get("verify") or {})}
            return cfg
    except Exception:
        pass
    return dict(DEFAULT_CONFIG)


def block_of(rec, scope=SCOPE):
    if isinstance(rec, dict) and isinstance(rec.get(scope), dict):
        return rec[scope]
    return {}


def counts(block):
    """返回 (added, removed, restored, modified)；兼容字符串数字。"""
    out = []
    for k in ("added", "removed", "restored", "modified"):
        try:
            out.append(int(block.get(k) or 0))
        except (TypeError, ValueError):
            out.append(0)
    return tuple(out)


def names_in(block, key):
    vals = block.get(key + "_names") or []
    if not isinstance(vals, list):
        return []
    return [str(x) for x in vals if x is not None and str(x).strip()]


def suspect_names(block):
    """提取可疑变动名单：声称下架的 removed、声称上架/恢复的 added+restored。"""
    return {
        "removed": sorted(set(names_in(block, "removed"))),
        "added": sorted(set(names_in(block, "added") + names_in(block, "restored"))),
    }


def evaluate(block, baseline_count, cfg=None):
    """按界限判定单轮河南是否触发定向二次验证。

    baseline_count：冻结前线上该站河南板块在架条数；<=0 时只按绝对界限判定。
    """
    cfg = cfg or load_config()
    th = cfg["thresholds"]
    added, removed, restored, modified = counts(block)
    off, on = removed, added + restored
    total = off + on
    base = max(0, int(baseline_count or 0))
    ratio = round(total / base, 4) if base else 0.0
    reasons = []
    if off >= th["off_min"]:
        reasons.append("off>=%d" % th["off_min"])
    if on >= th["on_min"]:
        reasons.append("on>=%d" % th["on_min"])
    if (total >= th["total_min"] and base >= th["ratio_base_min"]
            and ratio >= th["ratio_min"]):
        reasons.append("total>=%d&ratio>=%.0f%%"
                       % (th["total_min"], th["ratio_min"] * 100))
    return {
        "scope": SCOPE,
        "triggered": bool(reasons),
        "reasons": reasons,
        "added": added, "removed": removed, "restored": restored,
        "modified": modified, "off": off, "on": on, "total": total,
        "baseline_count": base, "ratio": ratio,
    }


def _match_ratio(names, present):
    if not names:
        return None
    return round(len([n for n in names if n in present]) / len(set(names)), 4)


def verify_decision(suspect, new_names, baseline_count, new_count, cfg=None):
    """用独立二次抓取结果裁决上一轮被冻结的河南变动。

    suspect: {"removed": [...], "added": [...]}（上轮声称下架/上架的名单）
    new_names: 二次抓取得到的在架业务名集合（list/set）
    """
    cfg = cfg or load_config()
    v = cfg["verify"]
    present = set(str(x) for x in (new_names or []) if x is not None)
    base = max(0, int(baseline_count or 0))
    cnt = max(0, int(new_count or 0))
    completeness = round(cnt / base, 4) if base else 1.0
    off_names = suspect.get("removed") or []
    on_names = suspect.get("added") or []
    off_match = _match_ratio(off_names, present)
    on_match = _match_ratio(on_names, present)

    # 二次抓取本身仍残缺时不能裁决，继续冻结等待下一轮
    if base and completeness < v["min_completeness"]:
        return {"status": "inconclusive", "completeness": completeness,
                "off_match": off_match, "on_match": on_match,
                "reason": "二次抓取完整度 %.1f%% < %.0f%%"
                          % (completeness * 100, v["min_completeness"] * 100)}

    verdicts = []
    if off_match is not None:
        if off_match >= v["match_confirm"]:
            verdicts.append("rejected")
        elif off_match <= v["match_reject"]:
            verdicts.append("confirmed")
        else:
            verdicts.append("inconclusive")
    if on_match is not None:
        if on_match <= v["match_reject"]:
            verdicts.append("rejected")
        elif on_match >= v["match_confirm"]:
            verdicts.append("confirmed")
        else:
            verdicts.append("inconclusive")
    if not verdicts:
        status, reason = "rejected", "无有效可疑名单，沿用二次抓取基线"
    elif all(x == "rejected" for x in verdicts):
        status, reason = "rejected", "二次抓取证实为伪下架/伪上架，撤销本轮变动"
    elif all(x == "confirmed" for x in verdicts):
        status, reason = "confirmed", "二次抓取确认为真实上下线，允许应用"
    else:
        status, reason = "inconclusive", "上下线判定冲突或部分吻合，继续冻结等下一轮"
    return {"status": status, "completeness": completeness,
            "off_match": off_match, "on_match": on_match, "reason": reason}


def load_state(root=ROOT):
    try:
        with open(os.path.join(root, "data", "henan_guard.json"), encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            d.setdefault("pending", {})
            d.setdefault("events", [])
            return d
    except Exception:
        pass
    return {"version": 1, "scope": SCOPE, "pending": {}, "events": []}


def save_state(state, root=ROOT):
    p = os.path.join(root, "data", "henan_guard.json")
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)
    return os.path.relpath(p, root)


def record_event(state, event):
    evs = state.setdefault("events", [])
    evs.append(event)
    state["events"] = evs[-12:]
    return state


def now_str():
    return datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))) \
        .strftime("%Y-%m-%d %H:%M:%S")


def detail_path(site, root=ROOT):
    assert site in SITES, site
    return os.path.join(root, "data", "henan_guard", "pending-%s.json" % site)


def load_pending(site, root=ROOT):
    try:
        with open(detail_path(site, root), encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def save_pending(site, payload, root=ROOT):
    p = detail_path(site, root)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)
    return os.path.relpath(p, root)


def clear_pending(site, root=ROOT):
    try:
        os.remove(detail_path(site, root))
    except FileNotFoundError:
        pass


def item_names(items):
    """从板块 items（数组首元素为业务名）提取在架业务名集合。"""
    out = set()
    for it in items or []:
        if isinstance(it, (list, tuple)) and it:
            out.add(str(it[0]))
        elif isinstance(it, dict) and it.get("name"):
            out.add(str(it["name"]))
    return out


def digest(names):
    return hashlib.sha256(("\n".join(sorted(set(names)))).encode("utf-8")).hexdigest()[:16]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="输出当前界限配置与守护状态")
    ap.add_argument("--evaluate", nargs=2, metavar=("OFF", "ON"),
                    help="按给定下架/上架数量试算是否触发（baseline 由 --baseline 指定）")
    ap.add_argument("--baseline", type=int, default=1600)
    args = ap.parse_args()
    cfg = load_config()
    if args.evaluate:
        off, on = int(args.evaluate[0]), int(args.evaluate[1])
        blk = {"removed": off, "added": on, "restored": 0, "modified": 0}
        print(json.dumps(evaluate(blk, args.baseline, cfg), ensure_ascii=False, indent=1))
        return 0
    state = load_state()
    print(json.dumps({"config": cfg, "state": state}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
