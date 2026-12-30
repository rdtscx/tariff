#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""构建站点数据：snapshots -> _site（供 GitHub Pages 展示）
由 build-site.yml 在云端 runner 上调用。
输入：
  snapshots/*.json（当前快照：quanguo + 任意省份，仓库 main 检出）
  _prev/*.json（上次快照副本，来自 gh-pages 分支 prev/ 目录，首次为空）
输出：
  _site/  静态站点内容（含 data/ 与 prev/）

板块由 snapshots/ 目录自动发现：quanguo 固定在前，其余省份按文件名排序；
省份显示名内置本文件，与抓取侧 province_table.section_name 保持一致。
"""
import collections
import datetime
import hashlib
import json
import os
import shutil
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAP = os.path.join(ROOT, "snapshots")
PREV = os.path.join(ROOT, "_prev")
SITE = os.path.join(ROOT, "_site")
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from round_history import restorable_ts  # noqa: E402
from site_compact import compact_dir, compact_hist_dir, unpack_shard, unpack_obj  # noqa: E402
from national_items import (is_national_item, national_names_from_items,
                            names_in_block_marked_national,
                            route_national_record)  # noqa: E402
# 注：原 SITE_SRC（site/ 目录）已移除。
# site/ 是历史遗留的静态页面副本，内容比仓库根目录的 index.html 旧
# （例：根目录已修「变化历史里无变化板块不占位」，site/ 仍是旧逻辑）。
# 而 build 流程会把 site/ -> _site/ -> 覆盖根目录，等于每次构建都把修复回滚。
# 根目录文件才是Pages 部署源（source: main /），故不再从 site/ 复制。
DATA = os.path.join(SITE, "data")
PREV_OUT = os.path.join(SITE, "prev")
os.makedirs(DATA, exist_ok=True)
os.makedirs(PREV_OUT, exist_ok=True)

# 板块 -> 显示名（31 省 + 全网，与官网 tariffZonePers.js 代码表一致）
SECTION_NAMES = {
    "quanguo": "全网(全国)",
    "beijing": "北京", "tianjin": "天津", "hebei": "河北", "shanxi": "山西",
    "neimenggu": "内蒙古", "liaoning": "辽宁", "jilin": "吉林",
    "heilongjiang": "黑龙江", "shanghai": "上海", "jiangsu": "江苏",
    "zhejiang": "浙江", "anhui": "安徽", "fujian": "福建", "jiangxi": "江西",
    "shandong": "山东", "henan": "河南", "hubei": "湖北", "hunan": "湖南",
    "guangdong": "广东", "guangxi": "广西", "hainan": "海南", "chongqing": "重庆",
    "sichuan": "四川", "guizhou": "贵州", "yunnan": "云南", "xizang": "西藏",
    "shaanxi": "陕西", "gansu": "甘肃", "qinghai": "青海", "ningxia": "宁夏",
    "xinjiang": "新疆",
}

# 展示站默认选中的省份（前端记忆用户选择，首次访问用此值）
DEFAULT_PROV = "beijing"


def sec_name(sec):
    return SECTION_NAMES.get(sec, sec)


def all_sections():
    """发现 snapshots/ 下所有板块（quanguo 排最前，其余按 SECTION_NAMES 声明排序）。"""
    secs = []
    if os.path.isdir(SNAP):
        for fn in sorted(os.listdir(SNAP)):
            if fn.endswith(".json") and os.path.isfile(os.path.join(SNAP, fn)):
                sec = fn[:-5]
                if sec in SECTION_NAMES:
                    secs.append(sec)
    if "quanguo" in secs:
        secs.remove("quanguo")
        secs = ["quanguo"] + secs
    return secs


def load(path):
    try:
        with open(path, encoding="utf-8") as f:
            return unpack_obj(json.load(f))
    except Exception:
        return None


def clean_html(v):
    """展示层归一化：剥离源站字段里混入的 HTML 标签与实体。

    源站约 2026-09-29 起把「其他服务内容」「其他说明」等字段改成了富文本
    （带 <p>…</p> 包裹）。标签本身不是业务变化，直接展示会让修改前后
    看起来满屏 <p>，且 <p>-</p> 与 - 会被误判成一处改动。
    """
    x = "" if v is None else str(v)
    x = re.sub(r"<br\s*/?>", " ", x, flags=re.I)
    x = re.sub(r"</?p[^>]*>", " ", x, flags=re.I)
    x = re.sub(r"<[^>]*>", "", x)
    x = re.sub(r"&(?:nbsp|amp|lt|gt|quot|#39);", " ", x, flags=re.I)
    return re.sub(r"\s+", " ", x).strip()


def clean_fields(fields):
    """对一整份字段快照做展示层清洗（值不变则原样返回）。"""
    if not isinstance(fields, dict):
        return fields
    return {k: clean_html(v) if isinstance(v, str) else v
            for k, v in fields.items()}


_HIST_DET_KEYS = ("added_details", "removed_details", "modified_details",
                  "modified_before", "modified_after", "restored_details")


def _hist_ts_file(ts):
    """时间戳 -> 安全文件名：2026-10-01 14:36:52 -> 2026-10-01-14-36-52.json"""
    return re.sub(r"[^0-9A-Za-z]", "-", str(ts)) + ".json"


def _restore_history_from_shards(history, data_dir):
    """把 data/hist 里仍存在、但 history.json 已缺失的真实记录补回来。

    历史的详情分片是“已发生变更”的证据；摘要记录即便被某次清理误删，
    分片还在就应恢复。空分片（无 added/removed/modified 明细）跳过，
    避免把无变化轮次重新变成噪声。

    轮次护栏：只恢复「整轮都缺失」的候选，且每轮最多恢复一条。
    collapse_round_history 收敛同轮多条摘要后，被合并记录的详情分片仍留在
    hist/ 里；若按目录全量补回，这些残留分片会把已收敛的轮次重新复活成
    多条刷屏记录，与「每轮次只出现一条变化历史」冲突。
    """
    hist_dir = os.path.join(data_dir, "hist")
    if not os.path.isdir(hist_dir):
        return history
    have = {str(r.get("ts")) for r in history if isinstance(r, dict)}
    candidates = {}
    for fn in sorted(os.listdir(hist_dir)):
        if not fn.endswith(".json"):
            continue
        m = re.match(r"(\d{4}-\d{2}-\d{2})-(\d{2})-(\d{2})-(\d{2})", fn)
        if not m:
            continue
        ts = "%s %s:%s:%s" % (m.group(1), m.group(2), m.group(3), m.group(4))
        if ts not in have:
            candidates[ts] = fn
    allowed = restorable_ts(have, candidates)
    added = []
    for ts in allowed:
        fn = candidates[ts]
        try:
            with open(os.path.join(hist_dir, fn), encoding="utf-8") as f:
                details = unpack_shard(json.load(f) or {})
        except Exception:
            continue
        rec = {"ts": ts, "recovered": True}
        total = 0
        for sec, blk in (details or {}).items():
            if not isinstance(blk, dict):
                continue
            add = blk.get("added_details") or {}
            rem = blk.get("removed_details") or {}
            mb = blk.get("modified_before") or {}
            ma = blk.get("modified_after") or {}
            n_add = len(add) if isinstance(add, dict) else 0
            n_rem = len(rem) if isinstance(rem, dict) else 0
            names = sorted(set((mb.keys() if isinstance(mb, dict) else [])) |
                           set((ma.keys() if isinstance(ma, dict) else [])))
            n_mod = len(names)
            if not (n_add or n_rem or n_mod):
                continue
            rec[sec] = {"added": n_add, "removed": n_rem, "modified": n_mod,
                        "added_names": list(add) if isinstance(add, dict) else [],
                        "removed_names": list(rem) if isinstance(rem, dict) else [],
                        "modified_names": names,
                        "note": "restored-from-shard"}
            total += n_add + n_rem + n_mod
        if total:
            added.append(rec)
            have.add(ts)
    if added:
        history.extend(added)
        history.sort(key=lambda r: str(r.get("ts") or ""))
        print("[历史修复] 从分片补回 %d 条缺失记录" % len(added))
    return history


def _write_history_split(data_dir, history):
    """写摘要 history.json + 每条记录一个详情分片 data/hist/<ts>.json。

    摘要只保留计数与业务名（前端列表渲染用），体积约为整份的 4%；
    详情（字段快照/差异明细）在用户点开某条记录时才按 ts 拉取。
    """
    # __V19_HIST_DEDUP：同一业务在同一标签下跨轮只记第一次，写出前统一去重，
    # 避免已下线业务在后续抓取里又被记一次「下架」；载荷随业务名一起清理，
    # 重新拆分时详情分片自然与摘要一致。
    from business_event_dedup import dedup_history_events_v38  # noqa: E402
    history, _dst = dedup_history_events_v38(history)
    if _dst["removed_events"]:
        print("  [业务事件去重] 抑制重复业务 %d 项（受影响记录 %d，删空记录 %d）"
              % (_dst["removed_events"], _dst["changed_records"], _dst["dropped_records"]))
    hist_dir = os.path.join(data_dir, "hist")
    os.makedirs(hist_dir, exist_ok=True)
    keep = set()
    slim_all = []
    for rec in (history or []):
        ts = rec.get("ts")
        if not ts:
            continue
        slim = {"ts": ts}
        if rec.get("recovered"):
            # 恢复自 hist 分片的历史记录：字段明细在分片里，靠该标记避开误报清理
            slim["recovered"] = True
        det = {}
        for sec, blk in rec.items():
            if sec == "ts" or not isinstance(blk, dict):
                continue
            s2, d2 = {}, {}
            for k, v in blk.items():
                if k in _HIST_DET_KEYS:
                    if v:
                        d2[k] = v
                else:
                    s2[k] = v
            slim[sec] = s2
            if d2:
                det[sec] = d2
        slim_all.append(slim)
        keep.add(_hist_ts_file(ts))
        p = os.path.join(hist_dir, _hist_ts_file(ts))
        if det:
            tmp = p + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(det, f, ensure_ascii=False, separators=(",", ":"))
            os.replace(tmp, p)
        elif not os.path.isfile(p):
            # 无字段明细的轮次也要留空分片，避免前端按 ts 请求时 404；
            # 只在文件不存在时补，不覆盖已有详情分片。
            with open(p + ".tmp", "w", encoding="utf-8") as f:
                json.dump({}, f)
            os.replace(p + ".tmp", p)
        # 摘要
    compact_hist_dir(hist_dir)
    tmp_h = os.path.join(data_dir, "history.json.tmp")
    with open(tmp_h, "w", encoding="utf-8") as f:
        json.dump(slim_all, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp_h, os.path.join(data_dir, "history.json"))
    # 清理已不在历史里的旧分片，避免仓库无限膨胀
    try:
        for fn in os.listdir(hist_dir):
            if fn not in keep:
                os.remove(os.path.join(hist_dir, fn))
    except Exception:
        pass
    sz = os.path.getsize(os.path.join(data_dir, "history.json"))
    print("  history 摘要 %.2f MB（详情分片按需加载）" % (sz / 1048576.0))
    _write_history_recent(data_dir, slim_all)
    _write_history_version(data_dir, slim_all)
    return sz


# 首屏只先出最近 2 天的记录：线上 history_recent.json 曾到 15MB（7 天 240 条），
# 与全量 history.json 几乎一样大，失去「轻量首屏」的意义。更早的天数由
# history-pack-client 按天倒序逐个落盘的压缩小包补齐，一条历史都不会少。
HIST_RECENT_DAYS = int(os.getenv("HIST_RECENT_DAYS") or 2)
HIST_RECENT_MIN = int(os.getenv("HIST_RECENT_MIN") or 30)


def _write_history_version(data_dir, slim_all):
    """写一个极小的历史版本指纹，供已打开页面低成本轮询。

    历史文件本身 13MB，不能每次轮询整份；页面只取这个 1KB 文件，
    last_ts 变化后才重新拉 history.json。避免用户长期停在旧快照上，
    看起来像“历史被删了一截”。
    """
    last_ts = ""
    for rec in (slim_all or []):
        ts = str(rec.get("ts") or "")
        if ts > last_ts:
            last_ts = ts
    ver = {"count": len(slim_all or []), "last_ts": last_ts}
    p = os.path.join(data_dir, "history_version.json")
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(ver, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, p)


def _write_history_recent(data_dir, slim_all):
    """写 history_recent.json：只含最近 7 天的变更记录（不足 30 条时取最近 30 条）。

    前端「变化历史」首屏只拉这份轻量文件，7 天以前的记录由用户点
    「加载更早记录」时再拉全量 history.json，避免手机端一次下 3MB+。
    """
    if not slim_all:
        return
    newest = str(slim_all[-1].get("ts") or "")
    cutoff = ""
    try:
        dt = datetime.datetime.strptime(newest[:19], "%Y-%m-%d %H:%M:%S")
        cutoff = (dt - datetime.timedelta(days=HIST_RECENT_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        cutoff = ""
    recent = [r for r in slim_all if cutoff and str(r.get("ts") or "") >= cutoff]
    if len(recent) < HIST_RECENT_MIN:
        recent = slim_all[-HIST_RECENT_MIN:]
    p = os.path.join(data_dir, "history_recent.json")
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(recent, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, p)
    print("  history_recent %d 条 / %.2f MB（默认只展示近 %d 天）"
          % (len(recent), os.path.getsize(p) / 1048576.0, HIST_RECENT_DAYS))


def _q_price(fields):
    m = re.search(r"(\d+(?:\.\d+)?)\s*元", str(fields.get("资费标准") or ""))
    return float(m.group(1)) if m else None


def _q_date(fields):
    s = str(fields.get("上线日期") or "")
    m = re.search(r"(\d{4})[年\-/](\d{1,2})[月\-/](\d{1,2})", s)
    if m:
        return "%s-%02d-%02d" % (m.group(1), int(m.group(2)), int(m.group(3)))
    return s[:10]


def _qid(code, name, used):
    """详情分片文件名：优先用方案编号，非法字符、重号时追加序号。"""
    base = re.sub(r"[^0-9A-Za-z_-]+", "-", str(code or "").strip()).strip("-")
    if not base:
        # 无编号时用名称哈希：名称可能全是中文，直接做文件名会变成空串，
        # 按顺序编号又会让改名/排序变化引起大量分片改名为新文件
        base = hashlib.md5(name.encode("utf-8")).hexdigest()[:12]
    stem, n = base, 2
    while stem in used:
        stem = "%s~%d" % (base, n)
        n += 1
    used.add(stem)
    return stem


def _write_quanguo_index(data_dir, quanguo_json, items, extra_items=None):
    """全国资费索引（全量字段）+ 每条业务一个详情分片兜底。

    列表 = 全网板块全部业务 + 各省政企资费。全网接口的政企只有个位数，政企业务
    实际上都在省板块里，而用户要求「全国资费」能查到全部政企，所以在索引层合并。
    索引行第 8 项携带完整字段快照，列表全量加载、全文检索可命中任意字段；
    data/qd/<方案编号>.json 仅作为旧索引缺字段时的按需兜底分片。
    """
    if not items:
        print("  [qindex] 本轮无全国数据，跳过索引生成")
        return
    merged, seen = [], set()
    for it in list(items) + list(extra_items or []):
        name = (it.get("name") or "").strip()
        if not name:
            continue
        fields = clean_fields(it.get("fields") or {})
        code = str(fields.get("方案编号") or "").strip()
        key = code or ("%s|%s" % (name, fields.get("适用地区") or ""))
        if key in seen:
            continue
        seen.add(key)
        merged.append((name, code, fields))
    qd_dir = os.path.join(data_dir, "qd")
    os.makedirs(qd_dir, exist_ok=True)
    used, keep, rows = set(), set(), []
    for name, code, fields in merged:
        stem = _qid(code, name, used)
        fn = stem + ".json"
        keep.add(fn)
        p = os.path.join(qd_dir, fn)
        with open(p + ".tmp", "w", encoding="utf-8") as f:
            json.dump({"name": name, "fields": fields}, f, ensure_ascii=False,
                      separators=(",", ":"))
        os.replace(p + ".tmp", p)
        # 索引行第 8 项携带完整字段快照：全国列表全量加载，搜索可命中任意
        # 字段（适用范围 / 地区 / 日期 / 其他服务内容等），详情不再按需分片拉取。
        rows.append([name, code, fields.get("归属") or "", fields.get("资费类型") or "",
                     _q_price(fields), _q_date(fields), stem, fields])
    idx = {"u": (quanguo_json or {}).get("timestamp") or "", "n": len(rows), "items": rows}
    tmp = os.path.join(data_dir, "qindex.json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(idx, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, os.path.join(data_dir, "qindex.json"))
    # 清理已下架/改号留下旧分片，避免仓库无限膨胀（与 hist 分片同一策略）
    for fn in os.listdir(qd_dir):
        if fn.endswith(".json") and fn not in keep:
            try:
                os.remove(os.path.join(qd_dir, fn))
            except OSError:
                pass
    print("  qindex %d 条 / %.0f KB，详情分片 %d 个" % (
        len(rows), os.path.getsize(os.path.join(data_dir, "qindex.json")) / 1024.0, len(keep)))


def name_of(item):
    return (item.get("name") or "").strip()


def _norm_val(v):
    """归一化字段值：剥离源站混入的 HTML 标签与多余空白。

    不处理的话，纯 <p></p> / 换行 之类的变化也会被记为「修改」，
    前端展示时修改前后看起来一模一样，用户无法判断到底改了什么。
    """
    import re as _re
    x = "" if v is None else str(v)
    x = _re.sub(r"<br\s*/?>", " ", x, flags=_re.I)
    x = _re.sub(r"</?p[^>]*>", " ", x, flags=_re.I)
    x = _re.sub(r"<[^>]*>", "", x)
    x = _re.sub(r"&(?:nbsp|amp|lt|gt|quot|#39);", " ", x, flags=_re.I)
    return _re.sub(r"\s+", " ", x).strip()


def field_diff(old, new):
    """字段级修改明细：对比两个业务条目的 fields 字典，返回 [{field, from, to}, ...]。"""
    def fields_of(item):
        f = item.get("fields") if isinstance(item, dict) else None
        return f if isinstance(f, dict) else {}
    of, nf = fields_of(old), fields_of(new)
    keys = list(of.keys())
    for k in nf:
        if k not in keys:
            keys.append(k)
    out = []
    for k in keys:
        ov, nv = of.get(k), nf.get(k)
        os_ = _norm_val(ov)
        ns_ = _norm_val(nv)
        if os_ != ns_:
            out.append({"field": k, "from": os_, "to": ns_})
    return out


def _clip_fields(fields, limit=300):
    """截断字段值中的超长文本，避免历史文件被个别长描述撑爆。"""
    out = {}
    for k, v in (fields or {}).items():
        if isinstance(v, str) and len(v) > limit:
            out[k] = v[:limit] + "…"
        else:
            out[k] = v
    return out



_PLAN_CODE_KEYS = ("方案编号", "productCode", "goodsCode", "businessCode", "业务编码", "编码")


def _item_plan_code(item):
    """取条目的方案编号（业务的稳定标识），用于改名后仍能配对。"""
    f = (item or {}).get("fields") or {}
    for k in _PLAN_CODE_KEYS:
        v = str(f.get(k) or "").strip()
        if v:
            return v
    return ""


def _norm_match_key(item):
    """配对用归一化名：剥离年份后缀与 A/B/C 版等版本号。

    源站会批量给存量业务改名（加「2026」「A版」），按原名求差会把同一业务
    拆成「删除+新增」两条假变化。归一化后能唯一匹配即视为同一业务。
    """
    n = str(name_of(item) or "")
    n = re.sub(r"\s+", "", n)
    n = re.sub(r"(?:20\d{2})(?:版|年)", "", n)
    n = re.sub(r"[（(]?[A-Za-z]{1,2}版[)）]?", "", n)
    n = re.sub(r"[（(]?[Vv]\d+[)）]?", "", n)
    return n


def _core_overlap(a, b):
    """去掉括号内容与数字后的字符重合度（Jaccard）。

    用于拦截「方案编号相同但确属不同业务」的误配，
    例如「咪咕悦看流量合约（24个月）」与「咪咕短剧加油包（24个月）」。
    """
    import re as _re
    def core(t):
        t = _re.sub(r"[\uff08\(][^\uff09\)]*[\uff09\)]", "", str(t or ""))
        t = _re.sub(r"[0-9A-Za-z]+", "", t)
        return set(t.replace(" ", ""))
    A, B = core(a), core(b)
    if not A or not B:
        return 0.0
    return len(A & B) / float(len(A | B))


def _pair_renamed(added, removed):
    """把「改名/改编号」造成的 删除+新增 配对起来。

    返回 (pairs, added_left, removed_left)；pairs 为 [(old_item, new_item), ...]。
    仅在归一化名/方案编号于两侧都唯一时才配对，避免张冠李戴。
    """
    def groups(items, keyfn):
        g = {}
        for i, it in enumerate(items):
            k = keyfn(it)
            if k:
                g.setdefault(k, []).append(i)
        return g

    ga_code, gr_code = groups(added, _item_plan_code), groups(removed, _item_plan_code)
    ga_name, gr_name = groups(added, _norm_match_key), groups(removed, _norm_match_key)
    used_a, used_r, pairs = set(), set(), []
    # 方案编号是业务的稳定标识，优先用它配对
    for chan, (ga, gr) in enumerate(((ga_code, gr_code), (ga_name, gr_name))):
        for k in set(ga) & set(gr):
            if len(ga[k]) != 1 or len(gr[k]) != 1:
                continue
            ai, ri = ga[k][0], gr[k][0]
            if ai in used_a or ri in used_r:
                continue
            # 方案编号通道：编号相同但名称核心词几乎不重合 → 判为不同业务，不配对
            if chan == 0 and _core_overlap(name_of(added[ai]), name_of(removed[ri])) < 0.5:
                continue
            pairs.append((removed[ri], added[ai]))
            used_a.add(ai)
            used_r.add(ri)
    return (pairs,
            [x for i, x in enumerate(added) if i not in used_a],
            [x for i, x in enumerate(removed) if i not in used_r])


def _field_noise(old_items, new_items):
    """原名相同但内容有差异的条目数（字段口径升级时的噪音 modified 量）。"""
    om = {name_of(i): i for i in (old_items or [])}
    nm = {name_of(i): i for i in (new_items or [])}
    return [k for k in om if k in nm and om[k] != nm[k]]


def pair_renamed_only(old_items, new_items):
    """只做改名/改编号配对，不做字段比对。用于字段结构升级场景——
    此时字段差异全是噪音，但改名是真实变化，必须保留。"""
    om = {name_of(i): i for i in (old_items or [])}
    nm = {name_of(i): i for i in (new_items or [])}
    _a = [nm[k] for k in nm if k not in om]
    _r = [om[k] for k in om if k not in nm]
    pairs, added, removed = _pair_renamed(_a, _r)
    modified, details, before, after = [], {}, {}, {}
    for oi, ni in pairs:
        on, nn = name_of(oi), name_of(ni)
        det = field_diff(oi, ni)
        if on != nn:
            det = [{"field": "业务名称", "from": on, "to": nn}] + det
        else:
            # 名称相同且归一化后无真实字段差异 → 仅序列化差异造成的假配对，跳过
            if not det:
                continue
        modified.append(ni)
        details[nn] = det
        before[nn] = _clip_fields(oi.get("fields") or {})
        after[nn] = _clip_fields(ni.get("fields") or {})
    return added, removed, modified, details, before, after


def _index_by_name(items):
    """板块条目按业务名分组，保留出现顺序与同名多版本。"""
    m = collections.OrderedDict()
    for it in items or []:
        m.setdefault(name_of(it), []).append(it)
    return m


def _pair_same_name(om, nm):
    """把同名条目一对一配对，返回 (pairs, 已配对的 old 索引, 已配对的 new 索引)。

    ★ 2026-12-20 修复「同一业务改动连着触发好几次字段修改」的判定根因：
      源站同一板块普遍存在**同名但方案编号不同**的多个版本（实测甘肃
      4375 条里有 74 个重名，如「IPTV移动高清影视包（融合版）」同时有
      26GS201104 与 26GS200701）。旧实现 `{name_of(i): i}` 让同名后者
      覆盖前者，于是每轮 diff 到底拿 A 版还是 B 版当基线全看源站返回顺序，
      上游根本没改字段也会每轮算出 A→B / B→A 的伪字段修改。

      改为：优先用方案编号（业务的稳定标识）一对一配对，剩余同名条目按
      出现顺序一对一配对；绝不把不同版本折叠成一条，也不张冠李戴。
    """
    pairs, used_o, used_n = [], set(), set()
    for name, ol in om.items():
        nl = nm.get(name) or []
        if not nl:
            continue
        if len(ol) == 1 and len(nl) == 1:
            pairs.append((ol[0], nl[0]))
            used_o.add((name, 0))
            used_n.add((name, 0))
            continue
        by_code = {}
        for j, it in enumerate(nl):
            c = _item_plan_code(it)
            if c and c not in by_code:
                by_code[c] = j
        for i, oit in enumerate(ol):
            c = _item_plan_code(oit)
            j = by_code.pop(c, None) if c else None
            if j is None or (name, j) in used_n:
                continue
            pairs.append((oit, nl[j]))
            used_o.add((name, i))
            used_n.add((name, j))
        rest_o = [i for i in range(len(ol)) if (name, i) not in used_o]
        rest_n = [j for j in range(len(nl)) if (name, j) not in used_n]
        for i, j in zip(rest_o, rest_n):
            pairs.append((ol[i], nl[j]))
            used_o.add((name, i))
            used_n.add((name, j))
    return pairs, used_o, used_n


def diff_items(old_items, new_items):
    """返回 (新增, 下架, 修改, 修改明细 name->[{field,from,to}],
             修改前快照 name->fields, 修改后快照 name->fields)。

    除了字段级差异明细，还保留修改前后的**完整字段快照**，供前端并排对比
    —— 只看差异片段无法判断改动落在哪个业务上下文里（用户明确要求）。
    """
    om, nm = _index_by_name(old_items), _index_by_name(new_items)
    pairs, used_o, used_n = _pair_same_name(om, nm)
    added = [it for name, lst in nm.items() for j, it in enumerate(lst)
             if (name, j) not in used_n]
    removed = [it for name, lst in om.items() for i, it in enumerate(lst)
               if (name, i) not in used_o]
    modified = []
    modified_details = {}
    mod_before, mod_after = {}, {}

    def _add_mod(k, det, before, after):
        """同名多个版本都有改动时把差异合并展示，不互相覆盖。"""
        if k in modified_details:
            seen = {(x.get("field"), x.get("from"), x.get("to"))
                    for x in modified_details[k]}
            for x in det:
                sig = (x.get("field"), x.get("from"), x.get("to"))
                if sig not in seen:
                    modified_details[k].append(x)
                    seen.add(sig)
        else:
            modified_details[k] = det
        mod_before.setdefault(k, _clip_fields(before.get("fields") or {}))
        mod_after.setdefault(k, _clip_fields(after.get("fields") or {}))

    for oi, ni in pairs:
        # 字段内容经 _norm_val 归一化后完全相同的条目，是「假修改」
        # （字段顺序 / HTML 标签 / 空白等序列化差异），不该计入 modified。
        # ★ 此前这里还有一条「方案编号不同即跳过」的抑制规则，会把
        #   「同名套餐内容调整 + 编号变更」一并吞掉：用户明确要求任何
        #   套餐/业务内容变动都要触发「字段修改」。方案编号本身就是
        #   业务字段，编号变化会作为一条 {field:"方案编号",from,to}
        #   明细如实展示，故不再跳过。重复震荡由 field_change_dedup 在
        #   记录层做「一次性触发」去重，不在判定层漏报。
        det = field_diff(oi, ni)
        if not det:
            continue
        modified.append(oi)
        _add_mod(name_of(ni) or name_of(oi), det, oi, ni)
    # 改名/改编号配对：源站会批量给存量业务加年份后缀或版本号
    # （「优享畅享59元折扣」→「优享畅享59元折扣2026」、
    #   「全家享99元（…）」→「全家享99元A版（…）」），按名求差会把同一业务
    # 拆成「删除+新增」两条假变化，归一化后唯一匹配即判为 modified。
    pairs, added, removed = _pair_renamed(added, removed)
    for oi, ni in pairs:
        on, nn = name_of(oi), name_of(ni)
        det = field_diff(oi, ni)
        if on != nn:
            det = [{"field": "业务名称", "from": on, "to": nn}] + det
        elif not det:
            # 名称相同且归一化后无真实字段差异 → 仅序列化差异造成的假配对
            continue
        modified.append(ni)
        _add_mod(nn, det, oi, ni)
    return added, removed, modified, modified_details, mod_before, mod_after


def _field_keys(items):
    """取快照里实际出现过「非空值」的字段键集合；无结构字段时返回 None。

    mobile-build.yml 直接把 compact 编码后的 data/*.json 拷进 _prev 当基线，
    unpack_obj 会丢弃空值字段；而本轮 snapshots/ 是原始抓取结果，条目里
    保留了大量空字符串字段。若按「第一条目的字段键」比较，键集恒为
    14 vs 23，_structure_upgraded 每轮恒 True —— 这正是 12-06 之后
    「变化历史里完全没有字段修改」的根因。故只统计非空字段键。
    """
    keys = set()
    for it in (items or []):
        f = it.get("fields") if isinstance(it, dict) else None
        if isinstance(f, dict):
            keys.update(k for k, v in f.items()
                        if v is not None and str(v).strip() != "")
    return tuple(sorted(keys)) if keys else None


def _structure_upgraded(old_items, new_items):
    """新旧快照字段结构是否不一致（如字段集新增/删减），是则视为格式升级。"""
    ok, nk = _field_keys(old_items), _field_keys(new_items)
    return ok is not None and nk is not None and ok != nk


def clean_upgrade_false_records(history, st):
    """剔除字段结构升级造成的全量误报记录：
    某条记录里某板块 modified 数量 >= 该板块业务总量的 90%，几乎不可能真实发生，
    判定为新增字段（如"其他说明"）升级时快照整体 diff 产生的假数据，予以清理。"""
    cleaned = []
    for rec0 in history:
        if not isinstance(rec0, dict) or rec0.get("recovered"):
            # recovered：从 data/hist 分片恢复的历史记录，字段明细在分片里而非摘要里
            cleaned.append(rec0)
            continue
        suspicious = False
        for sec, d in rec0.items():
            if sec == "ts" or not isinstance(d, dict) or d.get("note") == "baseline":
                continue
            mod = d.get("modified") or 0
            total = len(st[sec][1]) if sec in st else 0
            if total and mod >= total * 0.9:
                suspicious = True
                break
        # 不再删除整条历史记录：即使 modified 占比异常，也可能是一次真实的
        # 大批量调价。删除会让用户看到“历史变化少了一截”，且分片随后被清理，
        # 无法恢复。保留原记录，宁可多一条噪声，也不能丢历史。
        cleaned.append(rec0)
    return cleaned


def clean_shell_modified_records(history):
    """剔除「空壳 modified」误报：逐板块归零，不删除整条记录。

    某板块 modified>0 但没有任何字段级明细（modified_details /
    modified_before / modified_after 全空/缺失）时，说明它只是「原始
    dict 不等但归一化后内容相同」的序列化差异造成的假变化，并非真实
    资费修改。真实修改必然伴随字段级明细快照：modified_details 限量
    500 条、before/after 限量 60 条，被截断时也只是变短、不会为空，
    故「modified>0 但三者全空」可安全判定为空壳误报。

    典型：山西 6 条固定套餐（铂金会员流量版等）每轮被记 modified=6
    却无任何明细，推送里反复重复粘贴；西藏等省也偶发同类空壳。

    只对该板块归零 modified（含 modified_names），added/removed 属
    真实变化、独立保留；不删除整条记录，其它板块不受影响。
    """
    # 摘要里的 modified_details 已被拆到 data/hist/<ts>.json；只看摘要会把
    # 上一轮刚产生的真实修改全部当成空壳归零，所以还要查一次分片。
    _shard_cache = {}

    def _shard(ts):
        if ts in _shard_cache:
            return _shard_cache[ts]
        d = {}
        try:
            fp = os.path.join(ROOT, "data", "hist", _hist_ts_file(ts))
            if os.path.exists(fp):
                with open(fp, encoding="utf-8") as f:
                    d = unpack_shard(json.load(f) or {})
        except Exception:
            d = {}
        _shard_cache[ts] = d
        return d

    cleaned = []
    for rec0 in history:
        if not isinstance(rec0, dict) or rec0.get("recovered"):
            cleaned.append(rec0)
            continue
        rec = dict(rec0)          # 浅拷贝，避免污染上游 history
        shard = _shard(str(rec0.get("ts") or ""))
        for sec, d in rec0.items():
            if sec == "ts" or not isinstance(d, dict):
                continue
            mod = d.get("modified") or 0
            if mod <= 0:
                continue
            # ★ 只要 modified_names 有真实业务名，就说明这轮确实检出了字段改动，
            #   绝不因明细分片暂时缺失而把计数归零（用户要求任何内容改动都要
            #   触发「字段修改」并展示，宁可多展示也不能漏报）。
            if d.get("modified_names"):
                continue
            sd = shard.get(sec) if isinstance(shard.get(sec), dict) else {}
            has_detail = bool(d.get("modified_details")) or \
                         bool(d.get("modified_before")) or \
                         bool(d.get("modified_after")) or \
                         bool(sd.get("modified_details")) or \
                         bool(sd.get("modified_before")) or \
                         bool(sd.get("modified_after"))
            if not has_detail:
                # 空壳：仅序列化差异，无字段级明细 → 归零 modified
                rec[sec] = {**d, "modified": 0, "modified_names": []}
        cleaned.append(rec)
    return cleaned


def clean_all_zero_records(history):
    """剔除整条记录均无真实变化的全零记录。

    空壳 modified 归零后，若某条历史记录所有板块的
    added/removed/modified/restored 全为 0，说明该轮没有任何真实
    资费变化（仅是采集流程跑了一轮但数据未变），整条记录无任何信息量。
    保留它只会让前端「变化历史」多出一条「资费变更·无变化」的噪声条目。

    recovered 记录的明细在分片里而非摘要中，摘要字段可能全零但实际
    有变化，故不参与清理。
    """
    cleaned = []
    for rec0 in history:
        if not isinstance(rec0, dict) or rec0.get("recovered"):
            cleaned.append(rec0)
            continue
        has_change = False
        for sec, d in rec0.items():
            if sec == "ts" or not isinstance(d, dict) or d.get("note") == "baseline":
                continue
            if any(d.get(k) for k in ("added", "removed", "modified", "restored")):
                has_change = True
                break
        if has_change:
            cleaned.append(rec0)
    return cleaned


def same_change(a, b):
    """判断两条历史记录的业务变更是否等效（忽略 ts 与字段级明细），用于防止重复记录。"""
    if not isinstance(a, dict) or not isinstance(b, dict):
        return False
    keys = set(a) | set(b)
    for k in keys:
        if k == "ts":
            continue
        av, bv = a.get(k), b.get(k)
        if isinstance(av, dict) and isinstance(bv, dict):
            if av.get("note") or bv.get("note"):
                if av.get("note") != bv.get("note"):
                    return False
                continue
            for sk in ("added", "removed", "modified", "added_names", "removed_names", "modified_names"):
                if av.get(sk) != bv.get(sk):
                    return False
        elif av != bv:
            return False
    return True


# 板块条数骤降阈值已取消：抓取结果一律如实入库（有什么就是有什么）。


def is_reverse_change(a, b):
    """判断两条记录是否互为「反向抖动」。

    典型症状：上一轮记 add=14，本轮记 rm=14（同一批业务）；字段级修改的
    from/to 也整体互换。这不是真实业务变化，而是基线/源站在两个状态间回弹
    （prev 基线未落地、或源站返回了上一版数据）造成的假变化。
    逐板块判定：任一方向相反即视为抖动。
    """
    if not isinstance(a, dict) or not isinstance(b, dict):
        return False
    flipped = 0
    checked = 0
    for sec in set(a) | set(b):
        if sec == "ts":
            continue
        av, bv = a.get(sec), b.get(sec)
        if not isinstance(av, dict) or not isinstance(bv, dict):
            continue
        if av.get("note") or bv.get("note"):
            continue
        a_add, a_rm = av.get("added", 0), av.get("removed", 0)
        b_add, b_rm = bv.get("added", 0), bv.get("removed", 0)
        # ★ 本轮该板块若有「字段修改」，即使增删互换也不能判定为整体回弹：
        #   字段内容是真实业务改动，抖动抑制不得把它连带吞掉。
        if (av.get("modified", 0) or 0) > 0 or (bv.get("modified", 0) or 0) > 0:
            continue
        # 只有存在实际增删时才判定（纯 modified 不算反向增删）
        if a_add + a_rm > 0 or b_add + b_rm > 0:
            checked += 1
            if a_add == b_rm and a_rm == b_add and (a_add + a_rm) > 0:
                flipped += 1
    if not checked:
        return False
    # 过半板块出现「增删互换」→ 判定为整体回弹
    return flipped > 0 and flipped >= checked * 0.6


def stat_section(sec, base=None):
    j = load(os.path.join(base or SNAP, sec + ".json"))
    items = (j or {}).get("items") or []
    dist = collections.defaultdict(collections.Counter)
    for it in items:
        f = it.get("fields") or {}
        own = f.get("归属") or "未知"
        t = f.get("资费类型") or "未知"
        dist[own][t] += 1
    return j, items, dict(dist)


QW_ALL_FOR = set((os.getenv("QW_ALL_FOR") or "beijing").split(","))
QW_MERGE_SECTIONS = [s.strip() for s in
                       (os.getenv("QW_MERGE_SECTIONS") or "beijing").split(",") if s.strip()]
CLASSIFY_GRACE_DAYS = int(os.getenv("CLASSIFY_GRACE_DAYS") or 3)


def _item_pid(it):
    f = it.get("fields") or {}
    return str(f.get("方案编号") or it.get("name") or "").strip()


def _dist_of(items):
    dist = collections.defaultdict(collections.Counter)
    for it in items:
        f = it.get("fields") or {}
        dist[f.get("归属") or "未知"][f.get("资费类型") or "未知"] += 1
    return {k: dict(v) for k, v in dist.items()}


def merge_qw_into_section(sec, items, q_items, log=True):
    """把「全网资费」中适用地区含本省的条目并入本省视图。

    官网资费公示按「个人/政企」+「全网资费/本省资费」两维展示：北京用户看到的
    是「全网适用北京 + 北京专属」的合集，只抓本省板块会缺一大截。
    仅在配置的板块（默认 beijing）生效，按方案编号/名称去重，不改字段结构。
    """
    if sec not in QW_MERGE_SECTIONS or not q_items:
        return items
    pname = sec_name(sec)
    if not pname:
        return items
    # 去重键用方案编号：同名不同档（如 XX包-20元/30元）是不同资费，
    # 按名称去重会把官网在售的档位吞掉，表现为「官网有、站内搜不到」。
    pids, names = set(), set()
    for it in items:
        pid = _item_pid(it)
        pids.add(pid)
        if pid == (it.get("name") or "").strip():
            names.add(pid)
    out = list(items)
    added = 0
    for it in q_items:
        area = str((it.get("fields") or {}).get("适用地区") or "").strip()
        # 官网「全网资费」tab 对本省用户是全量展示的：适用地区写明含本省的照入，
        # 适用地区为空的（源站记作 000，多为全国统一的集团类套餐）同样在架，
        # 不并入就会出现「官网能查到、本站搜不到」。限定只到其他省的条目才排除。
        # quanguo 现在就是按北京 prov 抓的（见 fetcher._section_map），
        # 返回内容即「北京全网资费」页签本身，故配置板块直接全量并入。
        if pname not in area and area not in ("", "0", "000") and pname not in QW_ALL_FOR:
            continue
        pid, nm = _item_pid(it), (it.get("name") or "").strip()
        if pid in pids or (pid == nm and nm in names):
            continue
        out.append(it)
        pids.add(pid)
        if pid == nm:
            names.add(nm)
        added += 1
    if added and log:
        print("  [全网并入] 板块 %s 并入全网适用本省 %d 条（%d → %d）"
              % (sec, added, len(items), len(out)))
    return out


def _parse_ymd(val):
    """官方日期（2025年5月15日 / 2025-05-15 / 20250515）→ YYYY-MM-DD。"""
    s = str(val or "").strip()
    m = re.match(r"(\d{4})年(\d{1,2})月(\d{1,2})日", s)
    if m:
        return "%s-%02d-%02d" % (m.group(1), int(m.group(2)), int(m.group(3)))
    m = re.match(r"(\d{4})[-/.]?(\d{1,2})[-/.]?(\d{1,2})", s)
    if m:
        try:
            return "%s-%02d-%02d" % (m.group(1), int(m.group(2)), int(m.group(3)))
        except Exception:
            return ""
    return ""


def split_added_by_launch(added, ts):
    """按业务真实上线日期拆分新出现的条目。

    上线日期早于本轮抓取日（超过 CLASSIFY_GRACE_DAYS 天）→ 是「以前就已上线、
    本地缺失」的存量业务，记入补录(restored)；否则才是真实新增(added)。
    官网公示有发布延迟，故留几天缓冲，避免把刚上线但公示晚到的业务误判成补录。
    """
    fresh, back = [], []
    tday = str(ts or "")[:10]
    try:
        tdt = datetime.date.fromisoformat(tday)
    except Exception:
        tdt = None
    for it in (added or []):
        ld = _parse_ymd((it.get("fields") or {}).get("上线日期"))
        if not ld:
            fresh.append(it)
            continue
        try:
            lag = (tdt - datetime.date.fromisoformat(ld)).days if tdt else 0
        except Exception:
            fresh.append(it)
            continue
        (back if lag > CLASSIFY_GRACE_DAYS else fresh).append(it)
    return fresh, back


def union_prov_dist(st, sections):
    """31 省专区并集（不含全网），按业务名去重，返回 (条数, 归属x类型分布)"""
    names = {}
    for sec in sections:
        if sec == "quanguo":
            continue
        items = st[sec][1]
        for it in items:
            n = (it.get("name") or "").strip()
            if n:
                names.setdefault(n, it)
    d = collections.defaultdict(collections.Counter)
    for it in names.values():
        f = it.get("fields") or {}
        own = f.get("归属") or "未知"
        t = f.get("资费类型") or "未知"
        d[own][t] += 1
    return len(names), dict(d)


def prov_stats_map(st, sections):
    """每省资费统计（总数 / 个人 / 政企 / 归属x类型分布），供总览页省份切换秒级联动"""
    out = {}
    for sec in sections:
        if sec == "quanguo":
            continue
        _j, items, dist = st[sec]
        personal = sum((dist.get("个人资费") or {}).values())
        gq = sum((dist.get("政企资费") or {}).values())
        out[sec] = {"total": len(items), "personal": personal, "gq": gq, "dist": dist}
    return out


def main():
    now = datetime.datetime.now(
        datetime.timezone(datetime.timedelta(hours=8))
    ).strftime("%Y-%m-%d %H:%M:%S")
    sections = all_sections()
    if not sections:
        sections = ["quanguo"]

    # 0) 静态页面不再从 site/ 复制（见文件顶部说明）：
    #    根目录 index.html 即部署源，由 git 直接维护，
    #    避免旧副本在每次构建时把它们覆盖回去。

    # 1) 复制当前快照到站点 data/
    st = {}   # section -> (json, items, dist)
    kept_prev = set()   # 本轮因抓取缺失而保留线上数据的板块（不回写基线）
    for sec in sections:
        src = os.path.join(SNAP, sec + ".json")
        old_src = os.path.join(PREV, sec + ".json")
        new_j = load(src) if os.path.exists(src) else None
        old_j = load(old_src)

        # 空扫描保护：本轮快照 0 条、基线却有数据，说明这个接口本轮没返回，
        # 而不是业务集体下架。保留线上数据与基线，否则会把整板块记成下架，
        # 下一轮接口恢复再整批记成新增（历史里河南、江西、河北、山西都跳变过）。
        _new_items = (new_j or {}).get("items") or []
        _old_items = (old_j or {}).get("items") or []
        if old_j and _old_items and not _new_items:
            shutil.copy(old_src, os.path.join(DATA, sec + ".json"))
            st[sec] = stat_section(sec, PREV)
            kept_prev.add(sec)
            print(f"  [空扫描] 板块 {sec} 本轮 0 条、基线 {len(_old_items)} 条，"
                  f"保留线上数据，本轮不比对")
            continue

        # 时间倒退保护：snapshots/ 是持久目录，focus 模式下未重抓的省份会一直
        # 停留在旧快照。拿它当本轮数据会造成双重破坏：
        #   ① 线上 data/<sec>.json 被回退到旧版本（用户看到过期数据）
        #   ② 旧快照独有的业务被当成「本轮新增」→ 凭空虚报上千条
        # 实测 2026-10-11 notify 那轮因此把安徽等 31 省回退到 09-12 数据，
        # 并虚报 3177 条新增。故快照时间早于基线时一律保留线上数据。
        _nts = (new_j or {}).get("timestamp") or ""
        _ots = (old_j or {}).get("timestamp") or ""
        if new_j and old_j and _nts and _ots and _nts < _ots:
            shutil.copy(old_src, os.path.join(DATA, sec + ".json"))
            st[sec] = stat_section(sec, PREV)
            print(f"  [过期快照] 板块 {sec} 快照 {_nts} 早于基线 {_ots}，"
                  f"保留线上数据，本轮不比对")
            continue

        # 抓取结果如实入库：本轮抓到多少就写多少，不再按条数比例保留旧数据。
        # 条数骤减可能是源站限流，但也可能是真实批量下架，一律以抓到的为准。
        if new_j is not None and os.path.exists(src):
            shutil.copy(src, os.path.join(DATA, sec + ".json"))
        st[sec] = stat_section(sec)

    # 1.5) 全网资费并入指定省份视图（默认北京）：
    #      官网公示按「个人/政企 × 全网资费/本省资费」两维展示，北京用户看到的
    #      是「全网适用北京 + 北京专属」合集；只统计本省板块会缺一大截，
    #      表现为「北京资费不全、搜不到」。并入后回写数据文件，保证页面=基线。
    _qw_items = st.get("quanguo", (None, [], {}))[1] if "quanguo" in st else []
    for sec in list(st.keys()):
        if sec not in QW_MERGE_SECTIONS:
            continue
        _j, _items, _d = st[sec]
        _merged = merge_qw_into_section(sec, _items, _qw_items)
        if _merged is _items or len(_merged) == len(_items):
            continue
        st[sec] = (_j, _merged, _dist_of(_merged))
        _p = os.path.join(DATA, sec + ".json")
        _out = dict(_j or {})
        _out["items"] = _merged
        with open(_p, "w", encoding="utf-8") as f:
            json.dump(_out, f, ensure_ascii=False, separators=(",", ":"))

    # 2) latest.json（仪表盘统计：sections 索引 + 全网/31省/各省分布）
    def_sec = DEFAULT_PROV if DEFAULT_PROV in sections else (sections[0] if sections else "quanguo")
    updated = ""
    for sec in sections:
        j = st[sec][0]
        ts = (j or {}).get("timestamp") or ""
        if ts > updated:
            updated = ts
    prov_total, prov_dist = union_prov_dist(st, sections)
    latest = {
        "updated": updated or now,
        "default": def_sec,
        "sections": [
            {
                "section": sec,
                "name": sec_name(sec),
                "total": len(st[sec][1]),
                "updated": (st[sec][0] or {}).get("timestamp") or "",
            }
            for sec in sections
        ],
        "quanguo_total": len(st.get("quanguo", (None, [], {}))[1]),
        "prov_total": prov_total,                 # 31省专区去重合计（不含全网）
        "prov_dist": prov_dist,                   # 31省去重后的归属x类型分布
        "prov_stats": prov_stats_map(st, sections),  # 每省统计，供总览页省份切换联动
        "hunan_total": len(st.get(def_sec, (None, [], {}))[1]),
        "dist": st.get("quanguo", (None, [], {}))[2],
        "def_dist": dict(st.get(def_sec, (None, [], {}))[2].get("个人资费", {})),
    }
    with open(os.path.join(DATA, "latest.json"), "w", encoding="utf-8") as f:
        json.dump(latest, f, ensure_ascii=False, indent=2)

    # 2.5) 全国资费全量索引（携带完整字段）+ 逐条详情分片兜底
    #      全国板块里的政企只有个位数，政企业务实际分布在各省板块：
    #      这里把各省政企并进全国索引，用户才能在「全国资费」查到全部政企。
    if "quanguo" in st:
        gq_extra = []
        for sec in sections:
            if sec == "quanguo":
                continue
            for it in st[sec][1]:
                if ((it.get("fields") or {}).get("归属") or "") == "政企资费":
                    gq_extra.append(it)
        # ── 新上线可达（只补搜索可达性，严格保持用户站优化方案）──
        # 默认「全国资费」搜索走 qindex.json，原本只收录「全网板块 + 各省政企资费」，
        # 各省近期上架 / 补录的个人资费业务因此搜不到（对标站覆盖快照口径下这些
        # 业务表现为大量「已上架」）。这里把 data/new_online.json 台账里的条目并入
        # 全国索引；台账由 scripts/sync_new_online.py 按 12 回节拍刷新。
        # 口径完全不变：快照仍是跨轮累积并集 + 下架围栏 + 分类补齐 + 小段并行，
        # 变化历史 added/removed/modified 与趋势图「今天上架」一律不动，补录业务
        # 不冒充今日上架；对标站参考线路不接管数据请求，已到期的下线业务不纳入。
        no_path = os.path.join(PREV, "new_online.json")
        if not os.path.exists(no_path):
            no_path = os.path.join(ROOT, "data", "new_online.json")
        no_cnt = 0
        if os.path.exists(no_path):
            try:
                no_j = load(no_path) or {}
                no_items = [{"name": x.get("name"), "fields": x.get("fields") or {}}
                            for x in (no_j.get("items") or []) if x.get("name")]
                gq_extra.extend(no_items)
                no_cnt = len(no_items)
                print("  全国索引已并入近期上架 / 补录 %d 条（只补可搜性，口径不变）" % no_cnt)
            except Exception as _e:
                print("  [warn] new_online 台账读取失败，沿用原有索引口径：%s" % _e)
        _write_quanguo_index(DATA, st["quanguo"][0], st["quanguo"][1], gq_extra)
        if gq_extra:
            print("  全国索引已并入各省政企 %d 条" % (len(gq_extra) - no_cnt))

    # 3) 变化历史：逐板块对比上次快照副本（_prev/），rec 含全部板块变更 + 字段级修改明细
    history = load(os.path.join(PREV, "history.json")) or []
    history = _restore_history_from_shards(history, DATA)
    # 清理历史上因字段结构升级产生的全量误报记录（如采集字段新增"其他说明"时全量 modified）
    _pre_clean = len(history)
    history = clean_upgrade_false_records(history, st)
    if len(history) != _pre_clean:
        print(f"[清理] 剔除 {_pre_clean - len(history)} 条字段升级误报历史记录")
    # 清理「空壳 modified」误报记录：某板块 modified>0 但无任何字段级明细
    # （modified_details / modified_before / modified_after 全空）。真实修改必有明细；
    # 只有序列化差异（字段顺序 / HTML / 空白）才会产生这种「有数字没内容」的空壳。
    # 曾导致山西 6 条固定套餐每轮被记 modified=6，推送反复重复粘贴。
    _pre_shell = len(history)
    history = clean_shell_modified_records(history)
    if len(history) != _pre_shell:
        print(f"[清理] 剔除 {_pre_shell - len(history)} 条空壳 modified 误报记录")
    # 空壳 modified 归零后，整条记录若所有板块均无变化（全零），无任何信息量，剔除之
    _pre_zero = len(history)
    history = clean_all_zero_records(history)
    if len(history) != _pre_zero:
        print(f"[清理] 剔除 {_pre_zero - len(history)} 条全零无变化历史记录")
    rec = {"ts": now}
    has_change = False
    diff_details = {}   # sec -> {name: [{field,from,to}, ...]} 供回填旧记录
    # 全国性业务名称基线：全国目录 + 本轮变化业务里带集团标识的条目
    try:
        nat_names = national_names_from_items(
            st.get("quanguo", (None, [], {}))[1] if "quanguo" in st else [])
    except Exception:
        nat_names = set()
    for sec in sections:
        j, items, _dist = st[sec]
        old = load(os.path.join(PREV, sec + ".json"))
        old_items = (old or {}).get("items") if old else None
        if old_items:
            # 基线同样并入全网适用条目，否则每轮都会把并入的这批判成新增
            old_items = merge_qw_into_section(sec, old_items, _qw_items, log=False)
        if old_items is None:
            rec[sec] = {"note": "baseline"}
            continue
        # ★ 字段结构升级不再绕过字段比对（2026-12-20 修复「字段修改消失」）
        # 旧实现：_structure_upgraded(old_items, items) 为真时改调
        # pair_renamed_only，只做改名/改编号配对、完全不做字段比对。
        # 而 mobile-build.yml 把 compact 编码后的 data/*.json 拷成 _prev 基线，
        # unpack_obj 会丢弃空值字段，键集恒为 14 vs 23，该分支每轮命中，
        # 于是 12-06 之后变化历史里「字段修改」彻底消失（modified 恒为 0）。
        # field_diff 用 _norm_val 把 None/""/纯 HTML 标签统一归一为 ""，
        # 结构升级新增的空字段天然不产生差异，无需专门抑制；真实内容改动
        # 一律落到 modified，满足「任何套餐或业务内容变动都要触发」。
        if _structure_upgraded(old_items, items):
            print(f"  [字段口径] 板块 {sec} 非空字段键集有变化，"
                  f"仍按全字段比对（空值字段自动忽略，不漏报真实修改）")
        added, removed, modified, modified_details, mod_before, mod_after = diff_items(old_items, items)
        for _arr in (added, removed, modified):
            for _x in _arr:
                if is_national_item(_x):
                    _nm = name_of(_x)
                    if _nm:
                        nat_names.add(_nm)
        # 按业务真实上线日期拆分：上线日期早于本轮窗口的条目 = 本地以前缺、现在补到的
        # 存量业务，记「补录(restored)」而不是「新增」；只有真正新上线的才算新增。
        fresh_added, back_added = split_added_by_launch(added, now)
        if fresh_added or back_added or removed or modified:
            has_change = True
        rec[sec] = {
            "added": len(fresh_added),
            "removed": len(removed),
            "modified": len(modified),
            "restored": len(back_added),
            "added_names": [name_of(a) for a in fresh_added],
            "removed_names": [name_of(r) for r in removed],
            "modified_names": [name_of(m) for m in modified],
            "restored_names": [name_of(b) for b in back_added],
        }
        if fresh_added:
            rec[sec]["added_details"] = {
                name_of(a): clean_fields(a.get("fields") or {}) for a in fresh_added
            }
            rec[sec]["added_dates"] = {
                name_of(a): _parse_ymd((a.get("fields") or {}).get("上线日期"))
                for a in fresh_added
            }
        if back_added:
            rec[sec]["restored_details"] = {
                name_of(b): clean_fields(b.get("fields") or {}) for b in back_added
            }
            rec[sec]["restored_dates"] = {
                name_of(b): _parse_ymd((b.get("fields") or {}).get("上线日期"))
                for b in back_added
            }
        if removed:
            rec[sec]["removed_details"] = {
                name_of(r): clean_fields(r.get("fields") or {}) for r in removed
            }
            rec[sec]["removed_dates"] = {
                name_of(r): _parse_ymd((r.get("fields") or {}).get("下线日期"))
                for r in removed
            }
        if modified_details:
            diff_details[sec] = modified_details
            # 字段级修改明细量可能极大（一次大调整数百条），完整保留会让 history 膨胀；
            # names 已全量展示，details 保留合理上限即可（默认 500，可用环境变量覆盖）。
            MDET_LIMIT = int(os.getenv("MODIFIED_DETAILS_LIMIT") or "500")
            rec[sec]["modified_details"] = dict(list(modified_details.items())[:MDET_LIMIT])
            # 修改前后完整字段快照（供前端并排对比）。此前上限 60 会让
            # 批量调价时大部分业务只能看到逐字段差异、看不到完整内容，
            # 与「任何内容改动都完整加入变化历史」的要求不符，放宽到 300。
            MSNAP_LIMIT = int(os.getenv("MODIFIED_SNAPSHOT_LIMIT") or "300")
            rec[sec]["modified_before"] = {
                k: clean_fields(v) for k, v in list(mod_before.items())[:MSNAP_LIMIT]
            }
            rec[sec]["modified_after"] = {
                k: clean_fields(v) for k, v in list(mod_after.items())[:MSNAP_LIMIT]
            }

    # 3.1) 全国性业务跨省收敛：全国（集团/全网）业务在 31 个省都会出现，
    #      一旦下架/恢复/改字段会变成「全国 1 条 + 31 省各 1 条」刷屏。
    #      这里把省份里的全国性变化统一收到 quanguo 板块，并登记涉及省份。
    if nat_names:
        _q_all = set(nat_names)
        for _blk in rec.values():
            if isinstance(_blk, dict):
                _q_all |= names_in_block_marked_national(_blk)
        rec, _nstat = route_national_record(rec, _q_all)
        if _nstat.get("moved") or _nstat.get("dropped_artifact"):
            print("  [全国收敛] 收到全国板块 %d 条全国性变化（登记省份 %d 项）"
                  % (_nstat.get("moved", 0), _nstat.get("provs", 0)))

    # 3.2) 字段变更「一次性触发」去重：上游资费专区的一处字段调整只触发一次。
    # 已发布历史（摘要 + data/hist 分片）里的逐字段差异登记成无向指纹，
    # 本轮差异若全部落在窗口内已登记指纹中，说明是同一改动的重复触发，
    # 不再往变化历史里追加橘色「字段修改」。绝不删除任何已发布历史。
    # ★ 必须放在「回填历史明细」之前：回填会把本轮 diff_details 写进内存里的
    #   旧记录，若先回填，本轮真实的新字段值会被误登记成「历史上已触发过」，
    #   从而把新改动也一并抑制（端到端回放实测出的漏报隐患）。
    from field_change_dedup import (load_ledger, filter_record,
                                    has_change as _record_has_change)
    _ledger, _scanned = load_ledger(
        history, os.path.join(ROOT, "data", "hist"),
        _hist_ts_file, now, unpack=unpack_shard)
    rec, _sup, _kept = filter_record(rec, _ledger)
    print("  [字段变更去重] 台账 %d 条字段指纹 / 参考 %d 轮历史；"
          "本轮抑制重复触发 %d 条，保留新改动 %d 条"
          % (len(_ledger), _scanned, _sup, _kept))
    if _sup:
        # 被抑制的改动不再参与历史记录明细回填
        for _sec in list(diff_details):
            _alive = set((((rec.get(_sec) or {}).get("modified_details")) or {}).keys())
            diff_details[_sec] = {n: x for n, x in diff_details[_sec].items()
                                  if n in _alive}
    has_change = _record_has_change(rec)

    # 回填历史记录中缺失的字段级修改明细（当日志只有名称列表、无 detail 时，用本次 diff 补齐）
    for rec0 in history:
        for sec in sections:
            d = rec0.get(sec)
            if not isinstance(d, dict) or d.get("note") == "baseline":
                continue
            if d.get("modified") and not d.get("modified_details"):
                md = diff_details.get(sec) or {}
                fill = {n: md[n] for n in (d.get("modified_names") or []) if n in md}
                if fill:
                    d["modified_details"] = fill

    # 等效变更去重：本次变更与上一条完全相同（prev 基线未更新时）不重复记录
    if has_change and history and is_reverse_change(history[-1], rec):
        # 与上一条完全反向 → 基线回弹产生的假变化，丢弃且不更新历史
        print("  !! 检测到与上一条反向的抖动变化（基线回弹），本轮不记录")
        has_change = False

    _dup = bool(history and same_change(history[-1], rec))
    if _dup and any(isinstance(v, dict) and v.get("modified_details")
                    for k, v in rec.items() if k != "ts"):
        # same_change 只看计数与业务名，历史摘要里没有字段级明细：
        # 若上一轮是 A→B、本轮是 B→A，名称相同但内容确实变了，旧逻辑会
        # 误判成「等效变更」而漏记。带明细的新记录一律照常写入，确保
        # 任何套餐/业务内容变动都进入变化历史。
        _dup = False
    if has_change and not _dup:
        history.append(rec)
    # history.json 只写摘要，详情拆到 data/hist/<ts>.json 按需加载。
    # 原来单文件 15MB，前端一次性下载 + 解析导致「变化历史」打开卡十几分钟。
    _write_history_split(DATA, history)

    # 3.5) 板块数据紧凑编码：字段名/重复值只存一份，显著缩小 JSON。
    _n = compact_dir(DATA)
    _a = compact_dir(os.path.join(DATA, "announce"))
    print(f"  [紧凑编码] {_n} 个板块文件，{_a} 个公告文件")

    # 4) 保存本次快照副本到站点 prev/（下次 diff 用）
    for sec in sections:
        if sec in kept_prev:
            # 本轮抓取缺失：基线原样带过去，否则下一轮没有基线可对、或拿空快照做 diff
            old_src = os.path.join(PREV, sec + ".json")
            if os.path.exists(old_src):
                shutil.copy(old_src, os.path.join(PREV_OUT, sec + ".json"))
            continue
        src = os.path.join(SNAP, sec + ".json")
        if os.path.exists(src):
            shutil.copy(src, os.path.join(PREV_OUT, sec + ".json"))
    shutil.copy(os.path.join(DATA, "history.json"), os.path.join(PREV_OUT, "history.json"))

    print("site built:", json.dumps({
        "sections": [sec_name(s) for s in sections],
        "updated": latest["updated"],
        "quanguo_total": latest["quanguo_total"],
        "prov_total": latest["prov_total"],
        "default": sec_name(def_sec),
        "default_total": latest["hunan_total"],
        "history_records": len(history),
        "this_change": has_change,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
