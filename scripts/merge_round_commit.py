#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""「一轮抓取」汇总提交：等齐本轮全部并行任务的产物后，只映射一次总数据。

与旧的逐产物提交链路（merge_prov_commit.py）不同，本脚本一次读取本轮所有
分省产物（每个子目录是一个 artifact 解包内容），把四站的板块数据、latest、
_miss、快照、增量包一次性合并，并把本轮各省产生的多条变化历史合并成
**一条**记录，详情分片合并到该记录 ts 上，最后只做一次 commit + push。

用法（由 prov_commit_worker.py 调用）:
  python3 scripts/merge_round_commit.py --arts /tmp/prov_round_<key> --round <key>
"""
import argparse
import os
import random
import re
import shutil
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from pipeline_common import (_hist_fill_dates, classify_restored_block,  # noqa: E402
                             migrate_restored_shard)
from site_compact import pack_shard, unpack_shard  # noqa: E402
from round_history import (SITES, merge_records, merge_shards,  # noqa: E402
                           collapse_history, history_recent, history_version,
                           clean_record, dump_json, shard_name, round_key)
from merge_prov_commit import (  # noqa: E402
    _national_baseline, _route_fresh, hist_sig, now_str, read_json, write_json,
    run, git_show, build_update_pack,
)
import henan_guard  # noqa: E402

NAME_RE = re.compile(r"^prov-(mobile|unicom|telecom|gb)-([a-z]+)$")
HISTORY_LIMIT = 240
# latest.json 的 updated/timestamp 口径：主站北京时间，子站 UTC
OFFSET = {"mobile": 8, "unicom": 0, "telecom": 0, "gb": 0}


def collect(arts):
    out = []
    for name in sorted(os.listdir(arts)):
        d = os.path.join(arts, name)
        m = NAME_RE.match(name.split("__")[0])
        if not m or not os.path.isdir(d):
            continue
        site, scope = m.group(1), m.group(2)
        p = os.path.join(d, scope + ".json")
        if not os.path.isfile(p):
            print("[warn] 产物缺板块文件，跳过该省份：%s" % name)
            continue
        try:
            j = read_json(p)
            if not isinstance(j, dict) or not (j.get("items") or []):
                raise ValueError("空数据")
        except Exception:
            print("[warn] 产物板块数据异常，跳过该省份：%s" % name)
            continue
        try:
            aid = int(name.rsplit("__", 1)[-1]) if "__" in name else 0
        except ValueError:
            aid = 0
        out.append({"site": site, "scope": scope, "dir": d, "name": name, "id": aid})
    # 同板块若残留多个轮次内重试产物，数值 id 大的（更新的）最后写入
    out.sort(key=lambda p: (p["site"], p["scope"], p["id"]))
    return out


def merge_latest(data_dir, part, site):
    """字段级合并 latest.json：只更新本板块条目，其余省份原样保留。"""
    built = read_json(os.path.join(part["dir"], "latest.json")) or {}
    online = read_json(os.path.join(data_dir, "latest.json")) or {}
    if not online:
        online = dict(built)
    scope = part["scope"]
    b_sec = next((s for s in (built.get("sections") or [])
                  if isinstance(s, dict) and s.get("section") == scope), None)
    if b_sec:
        secs = [s for s in (online.get("sections") or []) if isinstance(s, dict)]
        secs = [s for s in secs if s.get("section") != scope]
        secs.append(b_sec)
        secs.sort(key=lambda s: (0, "") if s.get("section") == "quanguo" else
                  (1, "") if s.get("section") == "hunan" else (2, str(s.get("section") or "")))
        online["sections"] = secs
    b_stats = (built.get("prov_stats") or {}).get(scope)
    if b_stats is not None:
        ps = dict(online.get("prov_stats") or {})
        ps[scope] = b_stats
        online["prov_stats"] = ps
    if scope == "quanguo" and built.get("quanguo_total") is not None:
        online["quanguo_total"] = built["quanguo_total"]
    if built.get("prov_total") is not None and \
            len(built.get("sections") or []) >= len(online.get("sections") or []):
        online["prov_total"] = built["prov_total"]
    stamp = now_str(OFFSET[site])
    online["updated"] = stamp
    if "timestamp" in online:
        online["timestamp"] = stamp
    online.setdefault("default", built.get("default") or "beijing")
    write_json(os.path.join(data_dir, "latest.json"), online)


def merge_miss(data_dir, part):
    built = read_json(os.path.join(part["dir"], "_miss.json"))
    scope = part["scope"]
    if not isinstance(built, dict) or scope not in built:
        return False
    p = os.path.join(data_dir, "_miss.json")
    online = read_json(p) or {}
    if not isinstance(online, dict):
        online = {}
    online[scope] = built[scope]
    write_json(p, online)
    return True


def fresh_records(parts, base):
    """从各产物 history.json 里挑出「线上基线之后」的本轮新增记录。

    分省产物的 history.json 带的是本板块构建时的**整份历史**（_prev 基线 +
    本轮新记录），且 build_site.py 的 _restore_history_from_shards 还可能把
    已收敛掉的旧轮次记录从分片里补回来。这些旧记录的 ts 都小于线上最后一条，
    必须全部排除，否则会被当成新记录并 revived 已删除的历史。
    """
    base_ts = {str(r.get("ts") or "") for r in base if isinstance(r, dict)}
    max_base_ts = max(base_ts) if base_ts else ""
    last_sig = hist_sig(base[-1]) if base and isinstance(base[-1], dict) else None
    ts_only_roll = True
    out, seen = [], set()
    for part in parts:
        built = read_json(os.path.join(part["dir"], "history.json")) or []
        if not isinstance(built, list):
            continue
        if len(built) > len(base):
            ts_only_roll = False
        for r in built:
            if not isinstance(r, dict):
                continue
            ts = str(r.get("ts") or "")
            # 旧基线/被恢复的历史记录一律不参与本轮汇总
            if not ts or ts in base_ts or ts in seen or (max_base_ts and ts <= max_base_ts):
                continue
            if ts_only_roll and hist_sig(r) == last_sig:
                continue
            out.append(r)
            seen.add(ts)
            base_ts.add(ts)
    return out


def _strip_henan_records(recs):
    """冻结河南时从本轮历史记录中剔除 henan 块，避免伪上下线写进变化历史。"""
    out = []
    for rec in recs:
        if not isinstance(rec, dict):
            continue
        rec.pop("henan", None)
        # 只含 ts/recovered/note 的空记录不再入库
        if any(k not in ("ts", "recovered", "note") for k in rec):
            out.append(rec)
    return out


def merge_histories(site, data_dir, parts, base, online, nat_base, henan_freeze=False):
    """把本轮各省的多条历史记录收敛成一条并合并详情分片。

    返回 (新增记录数, 变更文件路径列表)。
    """
    rel_dir, shift = SITES[site]
    fresh = fresh_records(parts, base)
    if nat_base:
        routed = []
        for r in fresh:
            rr = _route_fresh(r, nat_base)
            if rr is not None:
                routed.append(rr)
        fresh = routed
    new_recs, _ = collapse_history(fresh)
    if henan_freeze:
        new_recs = _strip_henan_records(new_recs)
    # __V27_ROUND_RESTORED：汇总入库口兜底改判。分省产物可能因排队检出旧版
    # 管线而仍把历史补录写成 added；无论上游口径如何，最终落库前统一按上架
    # 日期把补录归入 restored，保证四站抓取状态永远不把补录显示成「新增」。
    for rec in new_recs:
        if not isinstance(rec, dict) or not rec.get("ts"):
            continue
        for sec, blk in rec.items():
            if sec in ("ts", "recovered", "note") or not isinstance(blk, dict):
                continue
            _hist_fill_dates(blk)
            classify_restored_block(blk, rec["ts"])
        clean_record(rec)
    rec_by_ts = {str(r.get("ts") or ""): r for r in new_recs if isinstance(r, dict)}
    paths = []
    online_ts = {str(r.get("ts") or "") for r in online if isinstance(r, dict)}
    online_rounds = {round_key(r.get("ts")) for r in online if isinstance(r, dict)}
    fresh_ts = {str(r.get("ts") or "") for r in fresh}
    added = 0
    for rec in new_recs:
        ts = str(rec.get("ts") or "")
        key = round_key(ts)
        # 幂等：该轮已汇总过（重跑 / artifact 删除失败）绝不追加第二条
        if ts in online_ts or key in online_rounds:
            continue
        online.append(rec)
        online_ts.add(ts)
        online_rounds.add(key)
        added += 1
    online.sort(key=lambda r: str(r.get("ts") or "") if isinstance(r, dict) else "")
    online = online[-HISTORY_LIMIT:]
    hp = os.path.join(data_dir, "history.json")
    write_json(hp, online)
    paths.append(os.path.relpath(hp, ROOT))
    vp = os.path.join(data_dir, "history_version.json")
    dump_json(vp, history_version(online))
    paths.append(os.path.relpath(vp, ROOT))
    rp = os.path.join(data_dir, "history_recent.json")
    if os.path.isfile(rp):
        dump_json(rp, history_recent(online))
        paths.append(os.path.relpath(rp, ROOT))

    # 详情分片：本轮各省产物里的分片按其 ts 归到保留记录（或线上已有记录）
    hist_dir = os.path.join(data_dir, "hist")
    os.makedirs(hist_dir, exist_ok=True)
    keep_by_ts = {}
    for rec in new_recs:
        keep = str(rec.get("ts") or "")
        for r in fresh:
            if round_key(r.get("ts")) == round_key(keep):
                keep_by_ts[str(r.get("ts") or "")] = keep
    targets = {}
    for part in parts:
        hd = os.path.join(part["dir"], "hist")
        if not os.path.isdir(hd):
            continue
        for fn in os.listdir(hd):
            if not fn.endswith(".json"):
                continue
            sh = unpack_shard(read_json(os.path.join(hd, fn)) or {}) or {}
            if not sh:
                continue
            # 分片文件名是 ts+shift；反推 ts 只用于匹配本轮新记录
            src_ts = ""
            for r in fresh:
                t = str(r.get("ts") or "")
                if shard_name(t, shift) == fn:
                    src_ts = t
                    break
            target_ts = keep_by_ts.get(src_ts) or (src_ts if src_ts else None)
            if target_ts is None:
                # 产物会带全量历史分片（compact_hist_dir 重写 mtime），其中
                # 包含本轮之前已收敛删除的旧轮次分片。一律忽略，绝不写回，
                # 否则旧记录会被 _restore_history_from_shards 复活、回改失效。
                continue
            tp = os.path.join(hist_dir, shard_name(target_ts, shift))
            targets.setdefault(tp, []).append(sh)
    fn_to_rec = {shard_name(ts, shift): rec for ts, rec in rec_by_ts.items()}
    for tp, shards in targets.items():
        cur = unpack_shard(read_json(tp, {}) or {}) or {}
        merged = merge_shards([cur] + shards)
        if henan_freeze:
            merged.pop("henan", None)
        if not merged:
            continue
        # 分片与已改判摘要保持同口径，避免旧产物把补录详情仍标成新增
        migrate_restored_shard(merged, fn_to_rec.get(os.path.basename(tp), {}))
        packed = pack_shard(merged)
        if read_json(tp, None) != packed:
            dump_json(tp, packed)
        paths.append(os.path.relpath(tp, ROOT))
    return added, paths, len(fresh), len(new_recs)


def henan_gate(site, parts, data_dir, online_hist, root=ROOT):
    """河南大量上下线界限 + 定向二次验证裁决。

    返回 (henan_freeze: bool, info: dict, paths: list[str])。
      - 无待验证且触及界限：冻结本轮河南入库，写 pending 状态与可疑名单，
        由 prov-commit-worker 派发 henan-change-verify.yml 触发独立二次抓取；
      - 有待验证且收到新的河南产物：按完整度与名单吻合率裁决
        confirmed / rejected / inconclusive；
      - 其余：正常入库。
    """
    cfg = henan_guard.load_config(
        os.path.join(root, ".github", "autorecover", "henan-guard.json"))
    state = henan_guard.load_state(root)
    hpart = next((p for p in parts if p["scope"] == "henan"), None)
    hp = os.path.join(data_dir, "henan.json")
    hdata = read_json(hp) or {}
    hitems = hdata.get("items") if isinstance(hdata, dict) else hdata
    baseline_count = len(hitems or [])
    paths = []

    pending = state.get("pending") or {}
    if pending.get(site) in henan_guard.STATE_ACTIVE:
        detail = henan_guard.load_pending(site, root)
        if hpart is None:
            return True, {"reason": "等待 %s 河南独立二次抓取产物" % site}, paths
        fresh = (read_json(os.path.join(hpart["dir"], "henan.json")) or {}).get("items") or []
        new_names = henan_guard.item_names(fresh)
        dec = henan_guard.verify_decision(
            detail.get("suspect") if isinstance(detail, dict) else {},
            new_names,
            (detail or {}).get("baseline_count", baseline_count),
            len(fresh), cfg)
        ev = dict(((detail or {}).get("event") or {}))
        ev.update({"status": dec["status"], "reason": dec["reason"],
                   "checked_at": henan_guard.now_str(), "verify_items": len(fresh),
                   "completeness": dec["completeness"], "off_match": dec["off_match"],
                   "on_match": dec["on_match"]})
        henan_guard.record_event(state, ev)
        if dec["status"] == "inconclusive":
            pending[site] = "verifying"
            henan_guard.save_state(state, root)
            print("[河南界限] %s 二次验证未定论：%s（继续冻结，等待下一轮）" % (site, dec["reason"]))
            return True, {"verdict": "inconclusive", "verify": dec, "event": ev}, paths
        state["pending"].pop(site, None)
        paths.append(henan_guard.save_state(state, root))
        henan_guard.clear_pending(site, root)
        print("[河南界限] %s 二次验证裁决 %s：%s" % (site, dec["status"], dec["reason"]))
        return False, {"verdict": dec["status"], "verify": dec, "event": ev}, paths

    # 无待验证：检查本轮河南产物声称的变动是否越过界限
    if hpart is None:
        return False, {}, paths
    fresh_recs = fresh_records([hpart], online_hist)
    hblk = {}
    rec = None
    for r in fresh_recs:
        b = henan_guard.block_of(r)
        if b:
            hblk, rec = b, r
    if not hblk:
        return False, {}, paths
    ev = henan_guard.evaluate(hblk, baseline_count, cfg)
    if not ev["triggered"]:
        return False, {"eval": ev}, paths

    suspect = henan_guard.suspect_names(hblk)
    state["pending"][site] = "pending"
    last = {"site": site, "status": "pending", "detected_at": henan_guard.now_str(),
            "ts": rec.get("ts") if isinstance(rec, dict) else "",
            "round": round_key(rec.get("ts")) if isinstance(rec, dict) else "",
            "eval": ev, "baseline_count": baseline_count,
            "suspect_counts": {"removed": len(suspect["removed"]),
                               "added": len(suspect["added"])},
            "suspect_digest": {"removed": henan_guard.digest(suspect["removed"]),
                               "added": henan_guard.digest(suspect["added"])}}
    henan_guard.record_event(state, last)
    paths.append(henan_guard.save_state(state, root))
    paths.append(henan_guard.save_pending(site, {
        "site": site, "ts": last["ts"], "round": last["round"],
        "baseline_count": baseline_count, "suspect": suspect, "event": last}, root))
    print("[河南界限] %s 触及界限 %s：off=%d on=%d baseline=%d；"
          "已冻结本轮河南入库，等待定向二次抓取验证"
          % (site, ev["reasons"], ev["off"], ev["on"], baseline_count))
    return True, {"triggered": True, "eval": ev, "event": last}, paths


def merge_site(site, parts):
    rel_dir, _shift = SITES[site]
    data_dir = os.path.join(ROOT, rel_dir)
    os.makedirs(data_dir, exist_ok=True)
    paths = []
    online_hist = read_json(os.path.join(data_dir, "history.json")) or []
    if not isinstance(online_hist, list):
        online_hist = []
    henan_freeze, henan_info, guard_paths = henan_gate(site, parts, data_dir, online_hist)
    paths += guard_paths
    for part in parts:
        if henan_freeze and part["scope"] == "henan":
            # 触及大量上下线界限或二次抓取未定论：保留线上河南基线，
            # 不覆盖板块数据 / latest / _miss / 移动快照，等待验证结论。
            continue
        scope = part["scope"]
        dst = os.path.join(data_dir, scope + ".json")
        shutil.copyfile(os.path.join(part["dir"], scope + ".json"), dst)
        paths.append(os.path.relpath(dst, ROOT))
        merge_latest(data_dir, part, site)
        if merge_miss(data_dir, part):
            paths.append(os.path.relpath(os.path.join(data_dir, "_miss.json"), ROOT))
        # 主站本轮快照必须入库，否则下轮时间倒退保护会一直保留旧数据
        sp = os.path.join(part["dir"], "_snapshot.json")
        if site == "mobile" and os.path.isfile(sp):
            snap = os.path.join(ROOT, "pipelines", "mobile", "snapshots", scope + ".json")
            os.makedirs(os.path.dirname(snap), exist_ok=True)
            shutil.copyfile(sp, snap)
            paths.append(os.path.relpath(snap, ROOT))
    lp = os.path.join(data_dir, "latest.json")
    paths.append(os.path.relpath(lp, ROOT))

    base = git_show(os.path.relpath(os.path.join(data_dir, "history.json"), ROOT)) or []
    online = read_json(os.path.join(data_dir, "history.json")) or []
    if not isinstance(base, list):
        base = []
    if not isinstance(online, list):
        online = []
    nat_base = _national_baseline(data_dir, online + base)
    added, hpaths, nfresh, nnew = merge_histories(
        site, data_dir, parts, base, online, nat_base, henan_freeze=henan_freeze)
    paths += hpaths

    # __V19_HIST_DEDUP_24H：合并入库后按 24 小时滚动窗口统一去重，并同步
    # 清理详情分片载荷。与前端 histDedupEvents 完全同口径，杜绝「后端把
    # 历史重复事件写进最新轮次、前端全量去重又把整条抹掉」的分裂 bug。
    from dedup_history_business import process_site as dedup_site
    dstat = dedup_site(site, apply=True)
    if dstat.get("changed_records") or dstat.get("dropped_records"):
        for rel in ("history.json", "history_version.json", "history_recent.json"):
            fp = os.path.join(data_dir, rel)
            if os.path.isfile(fp):
                paths.append(os.path.relpath(fp, ROOT))

    # 联通累积池由 Actions 缓存管理，绝不入库，也不能让增量包扫描到它
    pool = os.path.join(data_dir, "_pool.json")
    if os.path.isfile(pool):
        os.remove(pool)
    paths += build_update_pack(site, data_dir)
    print("  [%s] 产物 %d 个，本轮新增历史记录 %d 条 -> 合并 %d 条，入库 %d 条"
          % (site, len(parts), nfresh, nnew, added))
    return paths, added


def attempt(arts, round_id, retries=10):
    parts = collect(arts)
    if not parts:
        print("[warn] 本轮无有效产物，跳过提交")
        return True, 0
    run(["git", "fetch", "origin", "main"])
    run(["git", "reset", "--hard", "FETCH_HEAD"])
    paths, total_added = [], 0
    for site in SITES:
        sp = [p for p in parts if p["site"] == site]
        if not sp:
            continue
        p, added = merge_site(site, sp)
        paths += p
        total_added += added
    paths = sorted(set(x for x in paths if os.path.isfile(os.path.join(ROOT, x))))
    run(["git", "add", "-f", "--"] + paths)
    # 去重自愈可能清理了旧轮次详情分片的内容甚至删除孤儿分片，一并纳入提交
    run(["git", "add", "-u", "--", "data/hist", "lt/data/hist",
         "dx/data/hist", "gd/data/hist"])
    diff = run(["git", "diff", "--cached", "--name-only"]).stdout.split()
    if not diff:
        print("[本轮无变化] 产物与线上一致，无需提交")
        return True, 0
    bad = [p for p in diff if not re.match(r"^(data|lt/data|dx/data|gd/data)/", p)
           and not p.startswith("pipelines/mobile/snapshots/")]
    if bad:
        raise RuntimeError("检测到非数据文件被暂存，已中止：%s" % bad[:5])
    sites = sorted({p["site"] for p in parts})
    msg = "round fetch %s parts=%d sites=%s hist+%d" % (
        round_id, len(parts), ",".join(sites), total_added)
    run(["git", "commit", "-q", "-m", msg])
    r = run(["git", "push", "origin", "main"], check=False)
    if r.returncode:
        print("[warn] push 冲突，重新对齐后重试：%s" % (r.stderr or "")[-200:])
        return False, len(diff)
    print("[轮次汇总提交成功] %s 变更 %d 文件，历史新增 %d 条"
          % (msg, len(diff), total_added))
    return True, len(diff)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arts", required=True, help="本轮全部产物解包目录")
    ap.add_argument("--round", default="", help="轮次标识（仅用于日志/提交信息）")
    ap.add_argument("--retries", type=int, default=10)
    args = ap.parse_args()
    run(["git", "config", "user.name", "tariff-bot"])
    run(["git", "config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com"])
    for i in range(1, args.retries + 1):
        try:
            ok, n = attempt(args.arts, args.round)
            if ok:
                print("完成（第 %d 次尝试，变更 %d 文件）" % (i, n))
                return 0
        except Exception as e:
            print("[warn] 第 %d 次轮次汇总异常：%s" % (i, e))
        time.sleep(3 + min(i, 6) * 3 + random.uniform(0, 4))
    print("::error::连续 %d 次轮次汇总提交失败" % args.retries)
    return 1


if __name__ == "__main__":
    sys.exit(main())
