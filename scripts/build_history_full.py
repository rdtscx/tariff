#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成四站「变化历史全量详情包」 data/hist_full.json（V20 全量加载）。

背景：
  history.json 为摘要（计数 + 业务名），字段快照/修改前后明细拆在
  data/hist/<分片>.json 里，页面点开某条历史/某个业务时才按需 fetch。
  用户要求「所有业务不允许懒加载，必须全量加载；所有修改字段类型也必须
  全量加载，就算没有检测出修改了哪一部分，都必须全量加载当前完整信息」。

本脚本把分散的分片合并成一份可一次性加载的包，站点启动时并入内存：

  {
    "v": 20,
    "site": "mobile",
    "det": { "<history.json 的 ts>": { "<prov>": {...完整变化块...} } },
    "cur": { "<业务名>": {...当前完整 fields...} }
  }

  det：按 ts 索引的分片解包结果，覆盖 *_details / *_before / *_after /
       *_provs / *_dates 等全部载荷，前端合并进 D.history 后零按需请求。
  cur：该站历史出现过的每个业务名的「当前完整信息」。优先取当前在架数据
       （省份 v3 板块、qindex 全国索引）；已不在架的业务，回落到历史里
       最近一次实际抓取到的完整字段快照。全部来自真实抓取产物，不编造。

分片文件名口径与 scripts/build_history_packs.py::hist_file 完全一致
（主站 tz=0，三个子站 tz=+8）；另外兼容页面 histDetUrl 的 ts 直拼口径。

用法：
    python3 scripts/build_history_full.py           # 生成（内容不变不重写）
    python3 scripts/build_history_full.py --check  # 只校验，不写入
"""
import argparse
import datetime
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
from site_compact import unpack_obj, unpack_shard  # noqa: E402
from pipeline_common import item_fields  # noqa: E402

# 站点相对目录 -> (展示时区偏移小时, 站点标识)，与 build_history_packs.py 一致
SITES = {
    "": ("mobile", 0),
    "lt/": ("unicom", 8),
    "dx/": ("telecom", 8),
    "gd/": ("gb", 8),
}
TYPES = ("added", "removed", "modified", "restored")
# 只取「变动后 / 新增 / 补录 / 下架时」的真实字段快照，绝不包含 modified_before：
# modified_before 是「变动前的旧值」（例如 2026年12月31日下线日期），一旦进入
# cur 就会把在架最新值（2027年1月31日）覆盖成旧值，导致变化历史弹窗显示过期字段。
SNAP_KEYS = ("modified_after", "added_details", "restored_details",
             "removed_details")
SKIP_FILES = re.compile(r"^(history|history_recent|history_full|hist_full|latest|qindex|announce|fetch_status|history_version|manifest)\b")


def read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def parse_ts(ts):
    return datetime.datetime.strptime(str(ts)[:19], "%Y-%m-%d %H:%M:%S")


def shard_names(ts, tz):
    """该 ts 对应的所有可能分片文件名（含历史口径兼容）。"""
    out = []
    try:
        t = parse_ts(ts)
        out.append((t + datetime.timedelta(hours=tz)).strftime("%Y-%m-%d-%H-%M-%S") + ".json")
        if tz:
            out.append(t.strftime("%Y-%m-%d-%H-%M-%S") + ".json")
    except Exception:
        pass
    out.append(re.sub(r"[^0-9A-Za-z]", "-", str(ts)) + ".json")
    seen, res = set(), []
    for n in out:
        if n not in seen:
            seen.add(n)
            res.append(n)
    return res


def hist_names(hist):
    """本站历史里出现过的全部业务名（四类标签，去重）。"""
    names = set()
    for r in hist or []:
        if not isinstance(r, dict):
            continue
        for sec, blk in r.items():
            if sec in ("ts", "recovered") or not isinstance(blk, dict):
                continue
            for t in TYPES:
                for n in blk.get(t + "_names") or []:
                    if isinstance(n, str) and n:
                        names.add(n)
    return names


def collect_det(data_dir, hist, tz):
    """按 ts 收集分片解包结果。"""
    hist_dir = os.path.join(data_dir, "hist")
    det = {}
    for r in hist or []:
        if not isinstance(r, dict) or not r.get("ts"):
            continue
        ts = r["ts"]
        for fn in shard_names(ts, tz):
            p = os.path.join(hist_dir, fn)
            if not os.path.isfile(p):
                continue
            raw = read_json(p)
            if not isinstance(raw, dict) or not raw:
                continue
            blk = unpack_shard(raw)
            if isinstance(blk, dict) and blk:
                det[ts] = blk
            break
    return det


def live_fields_from_items(items):
    """从省份在架板块提取 {业务名: 当前完整 fields}。

    V37：主站条目为 {name, fields}；联通/电信/广电子站条目为
    {id, title, detail, ...}。此前只识别主站结构，导致三子站 cur 100%
    由历史快照回填，出现「下线日期/资费标准」等旧值覆盖在架最新字段
    （以及长文本被历史快照 600 字截断）的同类缺陷。统一用
    pipeline_common.item_fields 展平顶层 + detail，与历史快照字段口径一致。
    """
    out = {}
    for it in items or []:
        if not isinstance(it, dict):
            continue
        det = it.get("detail")
        if isinstance(det, dict) and det:
            n = det.get("name") or it.get("title") or ""
            f = item_fields(it)
        else:
            n = it.get("name")
            f = it.get("fields")
        if isinstance(n, str) and n and isinstance(f, dict) and f:
            out.setdefault(n, f)
    return out


def live_current(data_dir, names):
    """从省份在架板块（①②）提取当前在架完整字段，绝不掺入历史快照。"""
    live = {}

    # ① 省份在架板块（v3 紧凑，unpack_obj 还原；兼容主站 name/fields 与
    #    三子站 title/detail 两种结构）
    for fn in sorted(os.listdir(data_dir)):
        if not fn.endswith(".json") or SKIP_FILES.match(fn):
            continue
        p = os.path.join(data_dir, fn)
        if not os.path.isfile(p):
            continue
        d = read_json(p)
        if not isinstance(d, dict):
            continue
        j = unpack_obj(d)
        items = j.get("items") if isinstance(j, dict) else None
        if not isinstance(items, list):
            continue
        for n, f in live_fields_from_items(items).items():
            if n in names:
                live.setdefault(n, f)

    # ② 全国资费索引（行内第 7 列为完整字段快照）
    q = read_json(os.path.join(data_dir, "qindex.json"))
    if isinstance(q, dict) and isinstance(q.get("items"), list):
        for row in q["items"]:
            if not isinstance(row, list) or not row:
                continue
            n = row[0]
            deep = row[7] if len(row) > 7 and isinstance(row[7], dict) else {}
            f = dict(deep)
            for k, idx in (("方案编号", 1), ("归属", 2), ("资费类型", 3)):
                if idx < len(row) and row[idx] and not f.get(k):
                    f[k] = row[idx]
            if isinstance(n, str) and n in names and f:
                live.setdefault(n, f)
    return live


def collect_cur(data_dir, names, det):
    """当前完整信息：优先在架数据，回落最近一次真实快照。"""
    cur = live_current(data_dir, names)

    # ③ 仅回填已不在架的业务：按时间升序取历史里最后一次实际抓取到的完整快照。
    #    在架数据（①②）永远优先，绝不能被历史快照反向覆盖；否则一次旧轮次的
    #    removed_details / modified_after 会把最新在架字段打回旧版本。
    for ts in sorted(det):
        # prov 顺序固定，保证与写出后的 JSON（sort_keys）回读结果完全一致
        for prov, blk in sorted((det[ts] or {}).items()):
            if not isinstance(blk, dict):
                continue
            for key in SNAP_KEYS:
                m = blk.get(key)
                if not isinstance(m, dict):
                    continue
                for n, snap in m.items():
                    if not isinstance(n, str) or n in cur or n not in names:
                        continue
                    f = snap.get("fields") if isinstance(snap, dict) and "fields" in snap else snap
                    if isinstance(f, dict) and f:
                        cur[n] = f   # 时间升序覆盖，最终为最近一次真实快照
    return cur


def atomic_write(path, text):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            if f.read() == text:
                os.unlink(tmp)
                return False
    os.replace(tmp, path)
    return True


def expected_payload(d, site, tz):
    """重算该站「期望的全量包文本」与统计（纯函数，不写文件）。

    V21 同步器与看门狗共用：把「当前抓取产物压缩成的应有内容」和仓库里
    实际落盘的 hist_full.json 逐字节比对，即可判定抓取后有没有漏压进包。
    """
    data_dir = os.path.join(ROOT, d, "data")
    hist = read_json(os.path.join(data_dir, "history.json"))
    if not isinstance(hist, list) or not hist:
        return None, None
    names = hist_names(hist)
    det = collect_det(data_dir, hist, tz)
    cur = collect_cur(data_dir, names, det)
    payload = {"v": 20, "site": site, "det": det, "cur": cur}
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    stat = {
        "site": site, "records": len(hist), "names": len(names),
        "det": len(det), "cur": len(cur), "bytes": len(text.encode("utf-8")),
        "coverage": round(100.0 * len(cur) / max(1, len(names)), 2),
        "latest_ts": max((str(r.get("ts")) for r in hist
                          if isinstance(r, dict) and r.get("ts")), default=""),
    }
    return text, stat


def build_site(d, site, tz, check=False):
    text, stat = expected_payload(d, site, tz)
    if text is None:
        print("[hist-full]", site, "history.json 不可读，跳过")
        return None
    path = os.path.join(ROOT, d, "data", "hist_full.json")
    if not check:
        changed = atomic_write(path, text)
        stat["changed"] = changed
    else:
        cur_text = None
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                cur_text = f.read()
        stat["ok"] = (cur_text == text)
    return stat


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    bad = 0
    for d, (site, tz) in SITES.items():
        st = build_site(d, site, tz, a.check)
        if not st:
            bad += 1
            continue
        print("[hist-full]", site, st)
        if a.check and not st.get("ok"):
            bad += 1
    if bad:
        print("[hist-full] 校验失败站点数", bad)
        return 1
    print("[hist-full]", "校验通过" if a.check else "生成完成")
    return 0


if __name__ == "__main__":
    sys.exit(main())
