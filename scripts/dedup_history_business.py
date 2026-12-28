#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""变化历史业务事件去重自愈（四站全量、幂等）。

把 business_event_dedup.dedup_history_events 的口径应用到仓库真实产物：
  - <site>/data/history.json        摘要（计数 + 业务名 + provs）
  - <site>/data/hist/<ts>.json      详情分片（同步删被去重业务的字段快照/日期/省份）
  - <site>/data/history_recent.json 最近 7 天摘要（主站当日变动弹框用）
  - <site>/data/history_version.json 版本指纹（count 变化时让已打开页面刷新）

日包 hpacks 由 build_history_packs.py 在之后重打，保证前端小包口径同步。
用法：
    python3 scripts/dedup_history_business.py --dry-run [--site mobile]
    python3 scripts/dedup_history_business.py --apply [--site mobile]
    python3 scripts/dedup_history_business.py --check   # 应无任何重复，否则退出码 1
"""
import argparse
import datetime
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from business_event_dedup import (TYPES, dedup_history_events_v38,
                                  strip_events_from_shard)  # noqa: E402
from site_compact import unpack_shard, pack_shard  # noqa: E402

SITES = {"mobile": ("", 0), "unicom": ("lt", 8), "telecom": ("dx", 8), "gb": ("gd", 8)}
RECENT_DAYS = 7
RECENT_MIN = 30


def _load(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _dump(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def _hist_file(ts, shift=0):
    s = str(ts or "")[:19]
    try:
        dt = datetime.datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
        if shift:
            s = (dt + datetime.timedelta(hours=shift)).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        pass
    import re
    return re.sub(r"[^0-9A-Za-z]", "-", s) + ".json"


def _events_of(rec):
    return {(sec, t, n)
            for sec, blk in rec.items()
            if sec not in ("ts", "recovered") and isinstance(blk, dict)
            for t in TYPES for n in (blk.get(t + "_names") or [])}


def _recent(out):
    newest = str(out[-1].get("ts") or "") if out else ""
    cutoff = ""
    try:
        dt = datetime.datetime.strptime(newest[:19], "%Y-%m-%d %H:%M:%S")
        cutoff = (dt - datetime.timedelta(days=RECENT_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        pass
    recent = [r for r in out if cutoff and str(r.get("ts") or "") >= cutoff]
    if len(recent) < RECENT_MIN:
        recent = out[-RECENT_MIN:]
    return recent


def process_site(site, apply=False, verbose=False):
    sub, shift = SITES[site]
    data_dir = os.path.join(ROOT, sub, "data") if sub else os.path.join(ROOT, "data")
    hp = os.path.join(data_dir, "history.json")
    hist = _load(hp)
    if not isinstance(hist, list):
        print("[%s] history.json 不可读，跳过" % site)
        return {"removed_events": 0, "changed_records": 0, "dropped_records": 0,
                "shard_removed": 0}
    out, st = dedup_history_events_v38(hist)
    # 二次收敛：历史里还有「计数与业务名条数不符」的遗留记录，第一轮只改
    # 计数时也可能刚被清理，这里再过一遍保证一次调用后完全幂等。
    out2, st2 = dedup_history_events_v38(out)
    for k in ("changed_records", "removed_events", "dropped_records"):
        st[k] += st2[k]
    out = out2
    st["shard_removed"] = 0
    # 按 ts 对齐出「被删事件」，同步清理详情分片
    old_by_ts = {}
    for r in hist:
        if isinstance(r, dict) and r.get("ts"):
            old_by_ts.setdefault(str(r["ts"]), []).append(r)
    new_by_ts = {str(r.get("ts") or ""): r for r in out}
    hist_dir = os.path.join(data_dir, "hist")
    for ts, recs in old_by_ts.items():
        for rec in recs:
            ev = _events_of(rec)
            nr = new_by_ts.get(ts)
            if nr is not None:
                ev -= _events_of(nr)
            if not ev:
                continue
            sp = os.path.join(hist_dir, _hist_file(ts, shift))
            raw = _load(sp) if os.path.isfile(sp) else None
            if raw is None:
                continue
            shard = unpack_shard(raw)
            orig = json.dumps(shard, ensure_ascii=False, sort_keys=True)
            shard2, n = strip_events_from_shard(shard, ev)
            st["shard_removed"] += n
            if verbose and n:
                print("  [%s] %s 分片清理 %d 项" % (site, ts, n))
            if apply and n and json.dumps(shard2, ensure_ascii=False, sort_keys=True) != orig:
                _dump(sp, pack_shard(shard2) if shard2 else {})
    # 被丢弃记录的分片一并删除，避免前端按 ts 请求到孤儿分片
    if apply:
        for ts in set(old_by_ts) - set(new_by_ts):
            sp = os.path.join(hist_dir, _hist_file(ts, shift))
            if os.path.isfile(sp):
                try:
                    os.remove(sp)
                except OSError:
                    pass
    if apply and (st["changed_records"] or st["dropped_records"]):
        _dump(hp, out)
        vp = os.path.join(data_dir, "history_version.json")
        if os.path.isfile(vp):
            last_ts = max((str((r or {}).get("ts") or "") for r in out), default="")
            _dump(vp, {"count": len(out), "last_ts": last_ts})
        rp = os.path.join(data_dir, "history_recent.json")
        if os.path.isfile(rp):
            _dump(rp, _recent(out))
    print("[%s] 历史 %d→%d 条，去重业务事件 %d（受影响记录 %d，删空记录 %d，分片载荷 %d）"
          % (site, st["records"], len(out), st["removed_events"],
             st["changed_records"], st["dropped_records"], st["shard_removed"]))
    return st


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--site", default="", help="只处理指定站点（mobile/unicom/telecom/gb）")
    ap.add_argument("--apply", action="store_true", help="写回文件；缺省只报告")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--check", action="store_true", help="自检：仍存在重复则退出码 1")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    apply = bool(args.apply) and not args.dry_run and not args.check
    sites = [args.site] if args.site else list(SITES)
    total = 0
    for s in sites:
        if s not in SITES:
            print("未知站点: %s" % s)
            return 2
        total += process_site(s, apply=apply, verbose=args.verbose)["removed_events"]
    if not apply:
        print("（dry-run：未写入任何文件，加 --apply 执行）")
    if args.check and total:
        print("自检失败：仍有 %d 个重复业务事件" % total)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
