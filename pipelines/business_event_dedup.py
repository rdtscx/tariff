#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""变化历史「业务事件」去重：同一业务在同一类标签里 24 小时内只记一次。

问题：已下线业务在后续抓取轮次里又被判一次下架，于是变化历史里
两条（甚至多条）记录都挂着同一个业务的「下架」标签；新增 / 修改 /
恢复标签也有同样的重复，用户翻历史时看到同一业务反复刷屏。

但「一生只记一次」会把隔天真实发生的再次变化（如反复调整字段、下架后
重新上架再下架）全部抹掉：一旦最新一轮的事件都曾在更早历史出现过，
整条最新记录会被清空，导致「抓取状态三级页已有更新、变化历史却停在
上一轮」的分裂。因此改为 24 小时滚动窗口去重：

口径（与前端 __normHist 的 histDedupEvents 完全一致）：
  - 台账键 = (板块 key, 标签类型, 业务名)，标签类型 ∈ added/removed/modified/restored；
  - 按时间升序遍历全部历史，只剔除该键首次出现后 24 小时内的重复事件；
    超过 24 小时再次出现视为新一轮真实变化，重新记账并保留；
  - 不同标签之间互不干扰：added → removed 是真实生命周期，两条都保留；
  - 删除某个业务事件时，同步清理该标签下的 details / dates / provs / list /
    before / after 等载荷，并把该标签计数改成剩余业务名条数；
  - 清理后整条记录没有任何变化则丢弃（与 clean_all_zero_records 口径一致），
    带 note（baseline / structure_upgraded）或 recovered 的记录保留。

纯函数、不读写文件，供生成端（build_site / pipeline_common）、
轮次合并入库（merge_round_commit）、幂等自愈脚本（dedup_history_business.py）
与回归测试复用。
"""
import datetime
import json

TYPES = ("added", "removed", "modified", "restored")
SKIP_SECTIONS = ("ts", "recovered")
DEDUP_WINDOW = 86400   # 24 小时滚动窗口（秒），与前端 histDedupEvents 一致


def _strip_payload(blk, t, name):
    """删掉某标签下以业务名为键/元素的载荷，不动 <t>_names 与计数 <t>。"""
    pref = t + "_"
    for k in list(blk.keys()):
        if not k.startswith(pref):
            continue
        v = blk[k]
        if isinstance(v, dict):
            if name in v:
                del v[name]
        elif isinstance(v, list):
            blk[k] = [x for x in v if not (
                (isinstance(x, str) and x == name)
                or (isinstance(x, dict) and (x.get("name") or x.get("title")) == name)
            )]


def _block_has_change(blk):
    if not isinstance(blk, dict):
        return False
    for t in TYPES:
        names = blk.get(t + "_names")
        if isinstance(names, list) and names:
            return True
    return False


def _ts_epoch(ts):
    """把历史 ts 解析成相对秒数（同站点内口径一致，差值不受时区影响）。"""
    s = str(ts or "")[:19]
    try:
        return datetime.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").timestamp()
    except ValueError:
        return 0.0


def dedup_history_events(history, drop_empty=True, window_seconds=DEDUP_WINDOW):
    """按 (板块, 标签, 业务名) 在 24 小时滚动窗口内去重，返回 (新历史, 统计)。

    history: list[dict]，按 ts 升序（内部仍显式排序，保证「首次」口径稳定）。
    window_seconds: None 表示「一生只记一次」；默认 86400（24 小时）。
    """
    recs = [r for r in (history or []) if isinstance(r, dict)]
    recs.sort(key=lambda r: str(r.get("ts") or ""))
    seen = {}   # key -> 首次出现 epoch
    out = []
    stats = {"records": len(recs), "changed_records": 0,
             "removed_events": 0, "dropped_records": 0}
    for rec in recs:
        changed = False
        t_epoch = _ts_epoch(rec.get("ts"))
        # 浅拷贝外层，深拷贝板块，避免污染调用方持有的原始对象
        rec2 = dict(rec)
        for sec, blk in list(rec.items()):
            if sec in SKIP_SECTIONS or not isinstance(blk, dict):
                continue
            blk2 = json.loads(json.dumps(blk, ensure_ascii=False))
            rec2[sec] = blk2
            for t in TYPES:
                names = blk2.get(t + "_names")
                # 计数一律对齐业务名条数（含历史里「有计数无名称」的噪声遗留），
                # 这样去重后摘要、分片与前端 pills 口径完全一致。
                if t in blk2 and isinstance(blk2[t], (int, float)):
                    want = len(names) if isinstance(names, list) else 0
                    if blk2[t] != want:
                        blk2[t] = want
                        changed = True
                if not isinstance(names, list) or not names:
                    continue
                keep, local, drop_payload = [], set(), set()
                for n in names:
                    # 先判本记录内重复：只在列表里跳过，绝不能加进 drop_payload，
                    # 否则会把刚保留的业务名对应的详情/日期/省份载荷一起删掉。
                    if n in local:
                        stats["removed_events"] += 1
                        continue
                    key = (sec, t, n)
                    first = seen.get(key)
                    if first is not None and (window_seconds is None or
                                              t_epoch - first <= window_seconds):
                        drop_payload.add(n)
                        stats["removed_events"] += 1
                    else:
                        local.add(n)
                        seen[key] = t_epoch
                        keep.append(n)
                if len(keep) != len(names):
                    blk2[t + "_names"] = keep
                    changed = True
                for n in drop_payload:
                    _strip_payload(blk2, t, n)
                if t in blk2 and isinstance(blk2[t], (int, float)) and blk2[t] != len(keep):
                    blk2[t] = len(keep)
                    changed = True
        if changed:
            stats["changed_records"] += 1
        alive = any(_block_has_change(v) for k, v in rec2.items()
                    if k not in SKIP_SECTIONS)
        keep_note = any(isinstance(v, dict) and v.get("note")
                        for k, v in rec2.items() if k not in SKIP_SECTIONS)
        if drop_empty and not alive and not keep_note and not rec2.get("recovered"):
            stats["dropped_records"] += 1
            continue
        out.append(rec2)
    return out, stats


def event_signature(blk, t, name):
    """V38 事件内容签名：该业务在指定标签下的全部关联载荷（不含业务名列表）。

    用于判定「跨天内容是否完全相同」：日期、详情快照、涉及省份等任一不同都会
    产生不同签名，视为新一轮真实变化；完全一致则判为重放重复。
    """
    parts = []
    pref = t + "_"
    for k in sorted(blk):
        if not k.startswith(pref) or k == t + "_names":
            continue
        v = blk[k]
        if isinstance(v, dict):
            if name in v:
                parts.append([k, v[name]])
        elif isinstance(v, list):
            hits = [x for x in v if (isinstance(x, str) and x == name)
                    or (isinstance(x, dict) and (x.get("name") or x.get("title")) == name)]
            if hits:
                parts.append([k, hits])
    return json.dumps(parts, ensure_ascii=False, sort_keys=True, default=str)


def dedup_history_events_v38(history, drop_empty=True):
    """V38 全历史去重，三条规则（四站、全部业务与套餐类型适用）：

      1. 非同一天：仅允许「字段修改」(modified) 重合，跨天允许反复调整字段；
      2. 同一天：任何标签下内容/名称相同的事件绝不发两遍或多遍；
      3. 跨天非修改类（added / removed / restored）：按事件内容签名去重，
         只有内容完全相同才判重复重放；真实再次上架/下架（日期或详情不同）保留。

    与前端 histDedupEvents 完全同口径，按 ts 升序遍历保证「首次保留」。
    """
    recs = [r for r in (history or []) if isinstance(r, dict)]
    recs.sort(key=lambda r: str(r.get("ts") or ""))
    seen_day = set()          # (sec, t, name, day) 同日严格去重
    seen_content = {}         # (sec, t, name) -> {签名}，跨天非修改类按内容去重
    out = []
    stats = {"records": len(recs), "changed_records": 0,
             "removed_events": 0, "dropped_records": 0,
             "same_day_duplicates": 0, "cross_day_duplicates": 0}
    for rec in recs:
        ts = str(rec.get("ts") or "")
        day = ts[:10]
        rec2 = dict(rec)
        changed = False
        for sec, blk in list(rec.items()):
            if sec in SKIP_SECTIONS or not isinstance(blk, dict):
                continue
            blk2 = json.loads(json.dumps(blk, ensure_ascii=False))
            rec2[sec] = blk2
            for t in TYPES:
                names = blk2.get(t + "_names")
                if t in blk2 and isinstance(blk2[t], (int, float)):
                    want = len(names) if isinstance(names, list) else 0
                    if blk2[t] != want:
                        blk2[t] = want
                        changed = True
                if not isinstance(names, list) or not names:
                    continue
                keep, local, drop_payload = [], set(), set()
                for n in names:
                    if n in local:
                        stats["removed_events"] += 1
                        stats["same_day_duplicates"] += 1
                        continue
                    dk = (sec, t, n, day)
                    if dk in seen_day:
                        drop_payload.add(n)
                        stats["removed_events"] += 1
                        stats["same_day_duplicates"] += 1
                        continue
                    ck = (sec, t, n)
                    sig = event_signature(blk2, t, n)
                    if t != "modified" and sig in seen_content.get(ck, ()):
                        drop_payload.add(n)
                        stats["removed_events"] += 1
                        stats["cross_day_duplicates"] += 1
                        continue
                    local.add(n)
                    seen_day.add(dk)
                    seen_content.setdefault(ck, set()).add(sig)
                    keep.append(n)
                if len(keep) != len(names):
                    blk2[t + "_names"] = keep
                    changed = True
                for n in drop_payload:
                    _strip_payload(blk2, t, n)
                if t in blk2 and isinstance(blk2[t], (int, float)) and blk2[t] != len(keep):
                    blk2[t] = len(keep)
                    changed = True
        if changed:
            stats["changed_records"] += 1
        alive = any(_block_has_change(v) for k, v in rec2.items()
                    if k not in SKIP_SECTIONS)
        keep_note = any(isinstance(v, dict) and v.get("note")
                        for k, v in rec2.items() if k not in SKIP_SECTIONS)
        if drop_empty and not alive and not keep_note and not rec2.get("recovered"):
            stats["dropped_records"] += 1
            continue
        out.append(rec2)
    return out, stats


def event_ledger(history):
    """已有历史里的全部业务事件台账（生成端可用于前置过滤）。"""
    led = set()
    for rec in history or []:
        if not isinstance(rec, dict):
            continue
        for sec, blk in rec.items():
            if sec in SKIP_SECTIONS or not isinstance(blk, dict):
                continue
            for t in TYPES:
                for n in (blk.get(t + "_names") or []):
                    led.add((sec, t, n))
    return led


def strip_events_from_shard(shard, events):
    """从历史详情分片里删掉 events={(sec, type, name)} 对应的载荷。

    分片结构：{sec: {"<type>_details": {biz: snap}, ...}}；
    dates / provs / list 等若在分片里也一并处理（按前缀匹配）。
    """
    if not isinstance(shard, dict) or not events:
        return shard, 0
    by_sec = {}
    for sec, t, name in events:
        by_sec.setdefault(sec, set()).add((t, name))
    removed = 0
    for sec, pairs in by_sec.items():
        blk = shard.get(sec)
        if not isinstance(blk, dict):
            continue
        for t, name in pairs:
            pref = t + "_"
            for k in list(blk.keys()):
                if not k.startswith(pref):
                    continue
                v = blk[k]
                if isinstance(v, dict) and name in v:
                    del v[name]
                    removed += 1
                elif isinstance(v, list):
                    nv = [x for x in v if not (
                        (isinstance(x, str) and x == name)
                        or (isinstance(x, dict) and (x.get("name") or x.get("title")) == name)
                    )]
                    if len(nv) != len(v):
                        blk[k] = nv
                        removed += 1
    return shard, removed
