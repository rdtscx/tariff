#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""新上线可达同步：让默认「全国资费」搜索也能搜到各省新上架 / 补录业务。

诊断
  对标站（湖南站，同运营商同省份口径）今天收到大量「已上架」业务，用户站搜不到。
  实测：这些业务绝大多数**已经在用户站 data/<省>.json 里**（用户站全量 2935 条
  起、每省 4000+ 条，覆盖面优于对标站），但默认「全国资费」搜索走
  data/qindex.json，而该索引原本只收录「全网板块 + 各省政企资费」，
  各省的**个人资费**新上线业务不在其中 → 搜索框搜不到。

本方案严格保持用户站自己的优化方案，不做任何口径回退：
  - 快照仍是「跨轮累积并集 + 下架围栏 + 分类补齐 + 小段并行」；
  - 不采用对标站的「每轮覆盖快照」，因此不会数据震荡 / 假下架；
  - 变化历史 added/removed/modified 计数、趋势图「今天上架」口径一律不动，
    补录业务不冒充今日上架（不虚假标注）；
  - 每两小时 12 回节拍、主站 + 三个子站映射、纯绿红双柱全部不变；
  - 对标站两段参考线路只用于「同运营商同省份」的新上线清单对照，
    不接管用户站数据请求（不串数据）。

只做一件事：把近期「上架 / 补录」业务并入 data/qindex.json 全国资费索引
（只增不删），并落一份可核验台账 data/new_online.json。索引行格式与
scripts/build_site.py 的 _write_quanguo_index 完全一致，build_site 每轮
构建也会读取台账，保证 12 回节拍重建索引后不丢失可搜性。

用法:
  python3 scripts/sync_new_online.py                 # 抓清单 + 生成台账 + 增量索引
  python3 scripts/sync_new_online.py --check        # 只自检现有台账与索引
  python3 scripts/sync_new_online.py --days 3       # 近 N 天（默认 3）
"""
import argparse
import datetime
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(ROOT, "pipelines"))

# 复用用户站构建侧同一套字段规整 / 索引行规则，杜绝两处口径不一致
import build_site as bs  # noqa: E402

DATA = os.path.join(ROOT, "data")
LEDGER = os.path.join(DATA, "new_online.json")
QINDEX = os.path.join(DATA, "qindex.json")
QD = os.path.join(DATA, "qd")
USER_RAW = "https://raw.githubusercontent.com/rdtscx/tariff/main/"
PEER_BASES = [
    "https://woshiyigemanhuajia.github.io/hunan-tariff-site/",
    "https://hnvip.pages.dev/",
]
CADENCE = {"cron": "0 0,4,12,16 * * *", "beijing_hours": [0, 8, 12, 20],
           "slot_seconds": 14400, "window_seconds": 5400}
POLICY = {
    "keep_user_optimization": "快照仍为跨轮累积并集 + 下架围栏 + 分类补齐 + 小段并行，不改用对标站覆盖快照",
    "no_fake_added": "只补搜索可达性，不改变化历史 added/removed/modified 与趋势图「今天上架」口径",
    "off_date_filter": "对标站补录源里下线日期已到期的业务不纳入（沿用用户站按下线日期回收口径）",
    "index_only_add": "qindex 只增不删，不清理既有索引与详情分片",
    "same_operator_province": "对标站两段线路仅作同运营商同省份新上线清单对照，不接管用户站数据请求",
}
_UA = ("Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 "
       "Chrome/120.0 Mobile Safari/537.36")


def bj_now():
    return datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))


def fetch_json(url, timeout=25):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": _UA,
                                                  "Accept": "application/json,*/*"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", "replace"))
    except Exception as e:
        print("  [warn] 拉取失败 %s -> %s" % (url[:90], str(e)[:90]))
        return None


def load_local(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def recent_targets(history, days, source):
    """近 N 天变化历史里的「新上架 / 补录」名称 → 省份，保留最早出现轮次。"""
    cutoff = (bj_now() - datetime.timedelta(days=days)).strftime("%Y-%m-%d")
    out = {}
    for r in (history or []):
        if not isinstance(r, dict):
            continue
        ts = str(r.get("ts") or "")
        if ts[:10] < cutoff:
            continue
        for sec, v in r.items():
            if sec == "ts" or not isinstance(v, dict):
                continue
            for field, kind in (("added_names", "new"), ("restored_names", "backfill")):
                for n in (v.get(field) or []):
                    if not isinstance(n, str) or not n.strip():
                        continue
                    key = (sec, n.strip())
                    cur = out.get(key)
                    if cur is None or ts < cur["first_ts"]:
                        out[key] = {"section": sec, "name": n.strip(), "kind": kind,
                                    "first_ts": ts, "sources": [source]}
                    elif source not in cur["sources"]:
                        cur["sources"].append(source)
    return out


def sec_items(sec, source, offline=None):
    """省份全量条目：用户站用紧凑解码，对标站两段线路择优。返回 name -> item。"""
    cache = {}
    if source == "user":
        j = load_local(os.path.join(DATA, sec + ".json"))
        if j is None:
            j = fetch_json(USER_RAW + "data/" + sec + ".json", timeout=40)
        if not j:
            return cache
        try:
            j = bs.unpack_obj(j)
        except Exception:
            pass
        its = j.get("items") or []
    else:
        if offline:
            j = load_local(os.path.join(offline, sec + ".json"))
        else:
            j = None
            for base in PEER_BASES:
                j = fetch_json(base + "data/" + sec + ".json", timeout=30)
                if j:
                    break
        if not j:
            return cache
        its = j.get("items") or []
    for it in its:
        if isinstance(it, dict) and it.get("name"):
            cache[str(it["name"]).strip()] = it
    return cache


_DATE_RE = re.compile(r"(\d{4})\D{0,3}(\d{1,2})\D{0,3}(\d{1,2})")


def off_expired(fields):
    """下线日期已到期 → True。无日期 / 无法解析一律 False（保守，不误删）。"""
    raw = str((fields or {}).get("下线日期") or "")
    m = _DATE_RE.search(raw)
    if not m:
        return False
    try:
        d = "%04d-%02d-%02d" % (int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except (ValueError, TypeError):
        return False
    return d <= bj_now().strftime("%Y-%m-%d")


def resolve(targets, days, offline=None):
    """按用户站优先、对标站两段线路兜底解析完整字段。"""
    items, stats = [], {"targets": len(targets), "user": 0, "peer": 0,
                        "unresolved": 0, "expired": 0}
    ucache, pcache = {}, {}
    for (sec, name), meta in sorted(targets.items()):
        if sec not in ucache:
            ucache[sec] = sec_items(sec, "user", offline)
        it = ucache[sec].get(name)
        src = "user"
        if it is None:
            if sec not in pcache:
                pcache[sec] = sec_items(sec, "peer", offline)
            it = pcache[sec].get(name)
            src = "peer"
        if it is None:
            stats["unresolved"] += 1
            continue
        fields = bs.clean_fields(it.get("fields") or {})
        if not fields:
            stats["unresolved"] += 1
            continue
        # 保持用户站「按下线日期回收」的优化：对标站独有的已过期历史业务不纳入
        if src == "peer" and off_expired(fields):
            stats["expired"] += 1
            continue
        stats[src] += 1
        items.append({"name": name, "section": sec, "kind": meta["kind"],
                      "first_ts": meta["first_ts"], "source": src,
                      "sources": meta["sources"], "fields": fields})
    return items, stats


def sync_index(items):
    """把台账条目并入 qindex（只增不删），并写详情分片。"""
    q = load_local(QINDEX) or {"u": "", "n": 0, "items": []}
    rows = q.get("items") or []
    used = {str(r[6]) for r in rows if len(r) > 6 and r[6]}
    have_code = {str(r[1]).strip() for r in rows if len(r) > 1 and str(r[1]).strip()}
    have_name = {str(r[0]).strip() for r in rows if r}
    os.makedirs(QD, exist_ok=True)
    added = 0
    for e in items:
        f = e["fields"]
        name, code = e["name"], str(f.get("方案编号") or "").strip()
        if code and code in have_code:
            continue
        if (not code) and name in have_name:
            continue
        stem = bs._qid(code, name, used)
        used.add(stem)
        rows.append([name, code, f.get("归属") or "", f.get("资费类型") or "",
                     bs._q_price(f), bs._q_date(f), stem, f])
        with open(os.path.join(QD, stem + ".json.tmp"), "w", encoding="utf-8") as fh:
            json.dump({"name": name, "fields": f}, fh, ensure_ascii=False,
                      separators=(",", ":"))
        os.replace(os.path.join(QD, stem + ".json.tmp"),
                   os.path.join(QD, stem + ".json"))
        have_code.add(code)
        have_name.add(name)
        added += 1
    q["items"] = rows
    q["n"] = len(rows)
    if added:
        q["u"] = bj_now().strftime("%Y-%m-%d %H:%M:%S")
    tmp = QINDEX + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(q, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, QINDEX)
    return added, len(rows)


def check():
    errs = []
    d = load_local(LEDGER)
    if not isinstance(d, dict):
        return ["台账缺失或不是对象"]
    if (d.get("cadence") or {}).get("cron") != CADENCE["cron"]:
        errs.append("台账节拍非每日 4 回")
    if list((d.get("cadence") or {}).get("beijing_hours") or []) != CADENCE["beijing_hours"]:
        errs.append("北京小时集合非 0/8/12/20")
    items = d.get("items") or []
    if not items:
        errs.append("台账无新上线条目")
    q = load_local(QINDEX) or {}
    rows = q.get("items") or []
    codes = {str(r[1]).strip() for r in rows if len(r) > 1}
    names = {str(r[0]).strip() for r in rows if r}
    for e in items:
        if not (e.get("name") and e.get("section") and isinstance(e.get("fields"), dict)):
            errs.append("台账条目缺 name/section/fields: %s" % str(e)[:60])
            continue
        if off_expired(e.get("fields")):
            errs.append("台账含已过期下线日期业务: %s" % e.get("name"))
        f = e["fields"]
        code = str(f.get("方案编号") or "").strip()
        if not ((code and code in codes) or e["name"] in names):
            errs.append("qindex 未收录: %s" % e["name"])
    if q.get("n") != len(rows):
        errs.append("qindex.n 与行数不一致")
    return errs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="只自检台账与索引")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--offline", default="", help="本地对标站 data 目录（测试用）")
    ap.add_argument("--no-index", action="store_true", help="只生成台账")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()

    if a.check:
        errs = check()
        for e in errs:
            print("FAIL", e)
        print("新上线可达自检：失败 %d 项" % len(errs))
        return 1 if errs else 0

    # 1) 用户站自身变化历史（跨轮并集优化方案的产物，口径不变）
    uh = load_local(os.path.join(DATA, "history.json"))
    if uh is None and not a.offline:
        uh = fetch_json(USER_RAW + "data/history.json", timeout=60)
    targets = recent_targets(uh, a.days, "user_history")
    if not a.quiet:
        print("[新上线] 用户站近 %d 天上架/补录名称 %d 条" % (a.days, len(targets)))

    # 2) 对标站两段参考线路（同运营商同省份清单对照；失败分轨，不影响整轮）
    peer_sources = []
    for base in PEER_BASES:
        if a.offline:
            ph = load_local(os.path.join(a.offline, "history.json"))
        else:
            ph = fetch_json(base + "data/history.json", timeout=60)
        if ph:
            pt = recent_targets(ph, a.days, base)
            for k, v in pt.items():
                if k not in targets:
                    targets[k] = v
                elif base not in targets[k]["sources"]:
                    targets[k]["sources"].append(base)
            peer_sources.append(base)
            if not a.quiet:
                print("[新上线] 参考线路 %s 贡献清单 %d 条" % (base[:55], len(pt)))
            break
    if not peer_sources and not a.quiet:
        print("  [warn] 对标站两段线路均不可用，沿用用户站清单（失败分轨）")

    # 3) 解析完整字段：用户站优先，对标站兜底，下线日期已过期的不纳入
    items, stats = resolve(targets, a.days,
                           offline=(a.offline if a.offline else None))
    if not a.quiet:
        print("[新上线] 解析统计", stats)

    # 4) 增量索引（只增不删）
    added, total = (0, 0)
    if not a.no_index:
        added, total = sync_index(items)
    stats["index_added"] = added
    stats["index_total"] = total

    ledger = {
        "generated": bj_now().strftime("%Y-%m-%d %H:%M:%S UTC+8"),
        "cadence": CADENCE,
        "policy": POLICY,
        "sources": {"user_history": "data/history.json", "peer_lines": peer_sources,
                    "user_data": "data/<省>.json", "peer_data": "两段参考线路 data/<省>.json"},
        "stats": stats,
        "items": items,
    }
    tmp = LEDGER + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(ledger, f, ensure_ascii=False, indent=2)
    os.replace(tmp, LEDGER)
    errs = check()
    if not a.quiet:
        print("[新上线] 台账 %d 条，索引新增 %d 条 / 合计 %d 条" % (len(items), added, total))
        for e in items[:20]:
            print("  %-10s %-8s %-6s %s" % (e["section"], e["kind"], e["source"], e["name"][:52]))
        print("[新上线] 自检:", "通过" if not errs else errs)
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
