#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""历史记录回洗：剔除「当前仍在售却被误报下架」的伪下架条目。

判定口径（对齐经验规则，以上游当前是否返回为准，不按下线日期猜）：
  - 当前本地基线在架（data/<sec>.json items）或联网复核在架（--recheck 传入）→
    判定为在售，历史 removed 记录属于子集漏采造成的假下架，剔除；
  - 当前基线不在架：无论下线日期是未来还是已到期，一律保守保留，不删真下架。

同步范围（主站移动）：
  - data/history.json 摘要：removed_names / removed_dates / removed_provs /
    removed_details / removed_list，重算 removed 计数，清空空板块与空 entry；
  - data/hist/<ts>.json 分片：maps.<sec>.removed_details.rows 按保留名过滤。

用法：
  python3 scripts/cleanup_history_present.py --dry-run
  python3 scripts/cleanup_history_present.py --apply
  python3 scripts/cleanup_history_present.py --apply --recheck recheck_present.json
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HIST = os.path.join(ROOT, "data", "history.json")
HIST_DIR = os.path.join(ROOT, "data", "hist")

# 不参与在架名提取的元数据/状态文件
META_FILES = {
    "qindex", "latest", "history", "hist_full", "history_recent", "fetch_status",
    "fetch_eta", "fetch_progress", "change_verify", "announce", "history_version",
    "hist_full_status", "henan_guard", "henan_guard",
}


def _name_of(item):
    if isinstance(item, list) and item and isinstance(item[0], str):
        return item[0]
    if isinstance(item, dict):
        return item.get("name") or item.get("title") or ""
    return ""


def load_baseline():
    """加载本地基线在架名：全局集合 + 板块集合。"""
    on_global, on_sec = set(), {}
    data_dir = os.path.join(ROOT, "data")
    for fn in os.listdir(data_dir):
        if not fn.endswith(".json"):
            continue
        sec = fn[:-5]
        if sec in META_FILES:
            continue
        fp = os.path.join(data_dir, fn)
        try:
            d = json.load(open(fp, encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(d, dict) or not isinstance(d.get("items"), list):
            continue
        names = {_name_of(it) for it in d["items"]}
        names.discard("")
        on_sec[sec] = names
        on_global |= names
    return on_global, on_sec


def load_recheck(path):
    """联网复核在架结果：{sec: [names]}，另汇总全局集合。"""
    if not path or not os.path.exists(path):
        return set(), {}
    d = json.load(open(path, encoding="utf-8"))
    on_sec, on_global = {}, set()
    for sec, names in d.items():
        s = set(names)
        on_sec[sec] = s
        on_global |= s
    return on_global, on_sec


def clean_block(blk, sec, on_global, on_sec, rc_global, rc_sec):
    """清洗单个板块块，返回 (剔除数, 保留名集合)。"""
    if not isinstance(blk, dict):
        return 0, set()

    removed_names = blk.get("removed_names") or []
    details = blk.get("removed_details") or {}
    list_names = []
    for x in blk.get("removed_list") or []:
        if isinstance(x, dict):
            list_names.append(x.get("name") or x.get("title") or "")
    ordered = []
    for n in removed_names + [n for n in list_names if n not in removed_names]:
        if n and n not in ordered:
            ordered.append(n)
    extra = [n for n in details.keys() if n not in ordered]

    keep, dropped = [], 0
    for n in ordered + extra:
        present = (n in on_global or n in on_sec.get(sec, set())
                    or n in rc_global or n in rc_sec.get(sec, set()))
        if present:
            dropped += 1
        else:
            keep.append(n)
    keep_set = set(keep)

    blk["removed"] = len(keep)
    blk["removed_names"] = keep
    if isinstance(details, dict):
        blk["removed_details"] = {k: v for k, v in details.items() if k in keep_set}
    for fld in ("removed_dates", "removed_provs"):
        v = blk.get(fld)
        if isinstance(v, dict):
            blk[fld] = {k: val for k, val in v.items() if k in keep_set}
    if "removed_list" in blk:
        blk["removed_list"] = [
            x for x in blk.get("removed_list", [])
            if (x.get("name") or x.get("title") or "") in keep_set
        ]
    return dropped, keep_set


def block_empty(blk):
    if not isinstance(blk, dict):
        return True
    for kind in ("added", "removed", "modified", "restored"):
        if blk.get(kind, 0):
            return False
    if blk.get("cleared") or blk.get("note"):
        return False
    return True


def clean_shards(on_global, on_sec, rc_global, rc_sec, apply):
    """同步清洗分片 maps.<sec>.removed_details.rows：当前在架才删，否则保留。"""
    cleaned = 0
    if not os.path.isdir(HIST_DIR):
        return 0
    for fn in os.listdir(HIST_DIR):
        if not fn.endswith(".json"):
            continue
        fp = os.path.join(HIST_DIR, fn)
        try:
            det = json.load(open(fp, encoding="utf-8"))
        except Exception:
            continue
        maps = det.get("maps")
        if not isinstance(maps, dict):
            continue
        changed = False
        for sec, blk in maps.items():
            if not isinstance(blk, dict):
                continue
            rd = blk.get("removed_details")
            if not isinstance(rd, dict):
                continue
            rows = rd.get("rows")
            if not isinstance(rows, dict):
                continue
            new_rows = {}
            for k, v in rows.items():
                present = (k in on_global or k in on_sec.get(sec, set())
                           or k in rc_global or k in rc_sec.get(sec, set()))
                if present:
                    cleaned += 1
                else:
                    new_rows[k] = v
            if len(new_rows) != len(rows):
                rd["rows"] = new_rows
                changed = True
        if changed and apply:
            tmp = fp + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(det, f, ensure_ascii=False, separators=(",", ":"))
            os.replace(tmp, fp)
    return cleaned


def main():
    apply = "--apply" in sys.argv
    recheck_path = None
    if "--recheck" in sys.argv:
        recheck_path = sys.argv[sys.argv.index("--recheck") + 1]

    on_global, on_sec = load_baseline()
    rc_global, rc_sec = load_recheck(recheck_path)
    print("基线在架：%d 名 / %d 板块；复核在架：%d 名" %
          (len(on_global), len(on_sec), len(rc_global)))

    history = json.load(open(HIST, encoding="utf-8"))
    total_dropped = 0

    for rec in history:
        ts = str(rec.get("ts", ""))
        for sec in list(rec.keys()):
            if sec == "ts" or not isinstance(rec[sec], dict):
                continue
            dropped, keep = clean_block(rec[sec], sec, on_global, on_sec,
                                        rc_global, rc_sec)
            total_dropped += dropped

    for rec in history:
        for sec in list(rec.keys()):
            if sec == "ts" or not isinstance(rec[sec], dict):
                continue
            if block_empty(rec[sec]):
                del rec[sec]
    history = [r for r in history if any(k != "ts" for k in r)]

    shard_dropped = clean_shards(on_global, on_sec, rc_global, rc_sec, apply)

    if apply:
        tmp = HIST + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(history, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, HIST)

    print("主站 history：剔除伪下架 %d 条，剩余 entry %d；分片剔除 rows %d 条"
          % (total_dropped, len(history), shard_dropped))


if __name__ == "__main__":
    main()
