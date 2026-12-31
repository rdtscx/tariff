#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""「抓取轮次」汇总核心：同一轮并行抓取只映射一条变化历史。

背景：四站共 129 个分省定时任务，UTC 槽 0/4/12/16（北京 0/8/12/20，4 小时桶），
0~32 分钟错峰启动。旧链路里每个省各自构建一次站点、各写一条 history 记录，
汇聚器又逐产物提交，于是同一轮出现「全国一条 + 各省各一条」十几乃至几十条
变化历史。用户要求：等本轮全部并行抓取完成后总结一次，每轮只映射一条总数据。

本模块提供与仓库文件无关的纯函数（供汇总提交、历史回改、自愈与测试复用）：
  - round_key(ts)          把历史 ts 归到 UTC 2 小时轮次桶（四站口径一致）
  - merge_block()          两个板块块的计数 / 名称 / 详情 / 涉及省份合并
  - merge_records()        同一轮多条记录合并成一条
  - merge_shards()         多个历史详情分片合并成一个
  - collapse_history()     整份 history.json 按轮次收敛
  - shard_name(ts, shift)  与站点历史分片命名口径一致

时区口径说明：主站 ts 是北京时间、三子站 ts 是 UTC，北京时间偏移 8 小时恰为
2 小时轮次跨度的整数倍，因此直接把 ts 当朴素 UTC 解析后取 2 小时桶，四站的
分组边界与真实节拍完全一致，无需按站点做时区换算。
"""
import datetime
import json
import os
import re

ROUND_SECONDS = 14400  # 4 小时幂等桶（新节拍 UTC 0/4/12/16）
TYPES = ("added", "removed", "modified", "restored")

# 站点 -> (仓库内数据目录, 历史分片文件名相对 ts 的偏移小时)
SITES = {
    "mobile": ("data", 0),
    "unicom": ("lt/data", 8),
    "telecom": ("dx/data", 8),
    "gb": ("gd/data", 8),
}

# 摘要里的详情键：这些键在 history.json 里被拆到 <data>/hist/<ts>.json
DETAIL_KEYS = (
    "added_details", "removed_details", "restored_details",
    "modified_details", "added_dates", "removed_dates", "restored_dates",
    "modified_before", "modified_after",
)
LIST_KEYS = ("added_names", "removed_names", "modified_names", "restored_names",
             "added_list", "removed_list", "modified_list", "restored_list")
MAP_KEYS = ("added_details", "removed_details", "restored_details",
            "modified_details", "added_dates", "removed_dates", "restored_dates",
            "modified_before", "modified_after")
PROVS_KEYS = tuple(t + "_provs" for t in TYPES)
SHARD_MAP_KEYS = ("added_details", "removed_details", "restored_details",
                  "modified_before", "modified_after")


def parse_ts(ts):
    try:
        return datetime.datetime.strptime(str(ts or "")[:19], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def round_key(ts):
    """历史 ts -> UTC 2 小时轮次桶编号；无法解析返回 None。"""
    dt = parse_ts(ts)
    if dt is None:
        return None
    return int(dt.replace(tzinfo=datetime.timezone.utc).timestamp() // ROUND_SECONDS)


def round_label(key):
    if key is None:
        return "?"
    return datetime.datetime.fromtimestamp(key * ROUND_SECONDS,
                                           datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def restorable_ts(existing_ts, candidate_ts):
    """按 2 小时轮次过滤「可从详情分片恢复」的 ts，保证每轮最多一条。

    existing_ts: history.json 已有的记录 ts 集合
    candidate_ts: hist/ 目录里存在分片、但摘要已缺失的 ts 可迭代对象

    只恢复「整轮都缺失」的轮次（摘要被误删时仍可补救）；同一轮只要已有
    任何记录，该轮其余分片就是收敛后的残留，一律不复活。同一轮存在多个
    候选时只保留时间最早的一个，避免恢复动作本身制造多记录轮次。
    """
    have_rounds = {k for k in (round_key(t) for t in existing_ts) if k is not None}
    out, seen = [], set()
    for ts in sorted(candidate_ts):
        k = round_key(ts)
        if k is None or k in have_rounds or k in seen:
            continue
        seen.add(k)
        out.append(ts)
    return out


def shard_name(ts, shift=0):
    """与 build_site._hist_ts_file / pipeline_common._hist_ts_file 一致。"""
    dt = parse_ts(ts)
    s = str(ts or "")[:19]
    if dt and shift:
        s = (dt + datetime.timedelta(hours=shift)).strftime("%Y-%m-%d %H:%M:%S")
    return re.sub(r"[^0-9A-Za-z]", "-", s) + ".json"


def _merged_list(a, b):
    out = []
    for x in (list(a or []), list(b or [])):
        for v in x:
            if v not in out:
                out.append(v)
    return out


def _merged_map(a, b):
    out = dict(a or {})
    for k, v in (b or {}).items():
        if k not in out:
            out[k] = v
    return out


def _merged_provs(a, b):
    out = {}
    for m in (a or {}, b or {}):
        if not isinstance(m, dict):
            continue
        for name, provs in m.items():
            if not isinstance(provs, list):
                continue
            cur = out.setdefault(name, [])
            for p in provs:
                if p not in cur:
                    cur.append(p)
    return out


def merge_block(dst, src):
    """把 src 板块块并入 dst（原地修改 dst 并返回）。"""
    if not isinstance(dst, dict):
        dst = {}
    if not isinstance(src, dict):
        return dst
    for k, v in src.items():
        if k in TYPES:
            continue                      # 计数最后按合并后的名称重算
        if k in LIST_KEYS:
            if v or k not in dst:
                dst[k] = _merged_list(dst.get(k), v)
        elif k in MAP_KEYS:
            if isinstance(v, dict):
                dst[k] = _merged_map(dst.get(k), v)
            elif k not in dst:
                dst[k] = v
        elif k in PROVS_KEYS:
            if isinstance(v, dict):
                m = _merged_provs(dst.get(k), v)
                if m:
                    dst[k] = m
        elif k == "note":
            # baseline 只是「无基线」占位；合并后真有变化就让它消失
            if v and v != "baseline":
                dst[k] = v
            elif k not in dst:
                dst[k] = v
        elif k not in dst or (not dst.get(k) and v):
            dst[k] = v
    # 名称列表去重后重算计数：同一业务在一轮内被多个产物重复上报只算一次
    for t in TYPES:
        names = dst.get(t + "_names")
        if isinstance(names, list):
            dst[t] = len(names)
        else:
            dst[t] = int(dst.get(t) or 0) + int(src.get(t) or 0)
    if any(int(dst.get(t) or 0) for t in TYPES) and dst.get("note") == "baseline":
        dst.pop("note", None)
    return dst


def clean_record(rec):
    """清掉合并后产生的空壳板块（无任何计数/备注/省份登记/详情）。"""
    for k in list(rec):
        if k in ("ts", "recovered", "note"):
            continue
        b = rec[k]
        if not isinstance(b, dict):
            continue
        if any(int(b.get(t) or 0) for t in TYPES) or b.get("shifted"):
            continue
        if any(isinstance(b.get(p), dict) and b[p] for p in PROVS_KEYS):
            continue
        # *_dates 只是名称列表的日期映射，块本身无变化时留着也没意义；
        # 真正的字段明细（*_details / before / after）才值得保留。
        if any(isinstance(b.get(dk), dict) and b[dk] for dk in (
                "added_details", "removed_details", "restored_details",
                "modified_details", "modified_before", "modified_after")):
            continue
        if b.get("note") and b.get("note") != "baseline":
            continue
        rec.pop(k, None)
    return rec


def merge_records(recs, keep_ts=None):
    """同一轮的多条历史记录合并成一条。

    keep_ts 缺省取该轮最晚 ts（本轮数据的最新时间点），保证 history_version
    与前端按 ts 拉取详情的口径不变。
    """
    recs = [r for r in (recs or []) if isinstance(r, dict)]
    if not recs:
        return {}
    recs.sort(key=lambda r: str(r.get("ts") or ""))
    ts = keep_ts or str(recs[-1].get("ts") or "")
    out = {"ts": ts}
    for r in recs:
        for k, v in r.items():
            if k in ("ts", "recovered", "note"):
                if v and (k not in out or k == "recovered"):
                    out[k] = v
                continue
            if isinstance(v, dict):
                merge_block(out.setdefault(k, {}), v)
            elif k not in out:
                out[k] = v
    return clean_record(out)


def merge_shards(shards):
    """多个已解包的历史详情分片 {sec: {detail_key: {...}}} 合并成一个。"""
    out = {}
    for sh in (shards or []):
        if not isinstance(sh, dict):
            continue
        if sh.get("v") == 4:      # 允许直接传入紧凑编码分片
            try:
                from site_compact import unpack_shard
                sh = unpack_shard(sh)
            except Exception:
                continue
        for sec, blk in sh.items():
            if not isinstance(blk, dict):
                continue
            d = out.setdefault(sec, {})
            for k, v in blk.items():
                if k in SHARD_MAP_KEYS and isinstance(v, dict):
                    d[k] = _merged_map(d.get(k), v)
                elif isinstance(v, dict):
                    d[k] = _merged_map(d.get(k), v)
                elif isinstance(v, list):
                    d[k] = _merged_list(d.get(k), v)
                elif k not in d:
                    d[k] = v
    return out


def collapse_history(history):
    """按轮次把 history.json 收敛成「每轮最多一条」。

    返回 (新 history, ts_map)；ts_map 为 {被合并掉的 ts: 保留的 ts}，
    供调用方迁移对应的详情分片。无法解析 ts 的记录原样保留、不参与合并。
    """
    history = [r for r in (history or []) if isinstance(r, dict)]
    groups = {}
    order = []
    for idx, r in enumerate(history):
        k = round_key(r.get("ts"))
        key = k if k is not None else "x%d" % idx
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(r)
    out, ts_map = [], {}
    for key in order:
        recs = groups[key]
        if len(recs) == 1:
            out.append(recs[0])
            continue
        merged = merge_records(recs)
        keep_ts = str(merged.get("ts") or "")
        for r in recs:
            ts = str(r.get("ts") or "")
            if ts and ts != keep_ts:
                ts_map[ts] = keep_ts
        out.append(merged)
    out.sort(key=lambda r: str(r.get("ts") or ""))
    return out, ts_map


def history_version(history):
    last_ts = ""
    for r in (history or []):
        ts = str(r.get("ts") or "")
        if ts > last_ts:
            last_ts = ts
    return {"count": len(history or []), "last_ts": last_ts}


def history_recent(history, days=7, minimum=30):
    """与 build_site._write_history_recent 相同口径重建近 N 天摘要。"""
    slim = [r for r in (history or []) if isinstance(r, dict)]
    if not slim:
        return []
    newest = str(slim[-1].get("ts") or "")
    dt = parse_ts(newest)
    cutoff = ""
    if dt:
        cutoff = (dt - datetime.timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    recent = [r for r in slim if cutoff and str(r.get("ts") or "") >= cutoff]
    if len(recent) < minimum:
        recent = slim[-minimum:]
    return recent


def load_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def dump_json(path, obj):
    tmp = path + ".tmp"
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)
