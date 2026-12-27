#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""五项历史变化标签的「单独二次抓取识别 + 逐项验证 + 流式包更新」。

规则（主站 + 三个子站全部生效）
--------------------------------
当某轮变化历史里出现「改动」或五项标签变动的业务 / 套餐时：
    pre  预计上架   added_names 中上架日期 > 抓取日
    new  新增上架   added_names 中上架日期 = 抓取日（或无日期）
    back 历史补录   added_names 中上架日期 < 抓取日，或 restored_names
    mod  字段修改   modified_names（含字段新增 / 减少 / 值变动）
    off  下线停售   removed_names

对涉及变动的**每一个业务/套餐单独发起定向二次抓取**（只抓变动业务，不抓
整板块全量，详见 REFETCH_TARGETED / --full-scope），然后逐业务二次验证：
  * mod：modified_details 中每条 field 的 to 值是否与二次抓取真实值一致；
         字段新增（from 空 → to 非空）/ 字段减少（from 非空 → to 空）是否真实存在；
         若仍等于 from → reverted（回弹）；与 to 不符 → mismatch。
  * pre / new / back：二次抓取中是否存在该业务，且上架日期与标签关系正确。
  * off：定向查询中是否确实搜不到该业务；若仍存在 → false_removed（误判下架）。

仅在所有定向请求「成功、无超时、无预算截断」时才允许据此判定「未检索到」并
修正误判；上游抖动 / 残缺一律记 incomplete，不改动任何线上数据，也不伪造验证结论。
定向结果只用于验证与误判修正，绝不用局部结果覆盖板块全量数据文件。

验证通过后（--apply）：
  1) 写 <site>/data/change_verify.json（真实二次抓取证据与逐项 verdict）；
  2) 对被判为误判的项，按二次抓取真实结果修正最新历史与该板块数据；
  3) 刷新四站流式压缩包与版本台账：
     updates/day-*.json.gz、hpacks/day-*.json.gz、site-bundle.zip、
     framework.json、version-days.json、stream-hashes.txt、peer-mesh.json。

用法：
  python3 scripts/verify_change_refetch.py                 # 全站只读试算（定向抓变动业务）
  python3 scripts/verify_change_refetch.py --apply         # 全站核验并更新流式包
  python3 scripts/verify_change_refetch.py --site mobile --apply
  python3 scripts/verify_change_refetch.py --site gb --history-ts "2026-12-26 14:26:26" --apply
  python3 scripts/verify_change_refetch.py --full-scope    # 回退：整板块全量二次抓取
"""
import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import time
import traceback
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from pipeline_common import _norm_txt, item_fields, stable_business_key  # noqa: E402
from site_compact import pack_obj, unpack_obj, unpack_shard  # noqa: E402

SITES = {
    "mobile":  {"dir": "",     "tz": 0, "label": "中国移动"},
    "unicom":  {"dir": "lt/",  "tz": 8, "label": "中国联通"},
    "telecom": {"dir": "dx/",  "tz": 8, "label": "中国电信"},
    "gb":      {"dir": "gd/",  "tz": 8, "label": "中国广电"},
}
LABELS = {"pre": "预计上架", "new": "新增上架", "back": "历史补录",
          "mod": "字段修改", "off": "下线停售"}
TYPES = ("added", "removed", "modified", "restored")
DATE_RE = re.compile(r"(\d{4})\D{1,2}(\d{1,2})\D{1,2}(\d{1,2})")

# 全量板块二次抓取样本量最低门槛（相对线上板块条数）；低于此值视为上游抽样残缺
MIN_RATIO = float(os.getenv("REFETCH_MIN_RATIO") or "0.85")
# 每站单轮最多二次抓取的板块数（按变动事件数降序），防止单次运行超时
DEFAULT_MAX_SCOPES = int(os.getenv("REFETCH_MAX_SCOPES") or "32")
# 单项核验最多保留多少条明细证据
DETAIL_CAP = 12


def now_bj():
    return datetime.datetime.utcnow() + datetime.timedelta(hours=8)


def bj_str(dt=None):
    return (dt or now_bj()).strftime("%Y-%m-%d %H:%M:%S")


def read_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def write_json(path, obj):
    tmp = str(path) + ".tmp"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    if os.path.isfile(path) and open(path, encoding="utf-8").read() == \
            open(tmp, encoding="utf-8").read():
        os.unlink(tmp)
        return False
    os.replace(tmp, path)
    return True


def norm(s):
    return _norm_txt(s)


def ymd(s):
    m = DATE_RE.search(str(s or ""))
    if not m:
        return ""
    try:
        return "%04d-%02d-%02d" % (int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return ""


def shard_name(ts, tz):
    """与前端 histDetUrl / build_history_packs 完全一致的分片文件名口径。"""
    try:
        dt = datetime.datetime.strptime(str(ts)[:19], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return ""
    return (dt + datetime.timedelta(hours=tz)).strftime("%Y-%m-%d-%H-%M-%S") + ".json"


def site_dir(site):
    return os.path.join(ROOT, SITES[site]["dir"], "data")


def load_full_record(site, history_ts=None):
    """读取最新版（或指定 ts）历史记录，并合并对应详情分片。"""
    d = site_dir(site)
    hist = read_json(os.path.join(d, "history.json")) or []
    if not isinstance(hist, list):
        return None, {}
    rec = None
    if history_ts:
        for r in hist:
            if isinstance(r, dict) and str(r.get("ts")) == str(history_ts):
                rec = r
                break
    else:
        for r in reversed(hist):
            if isinstance(r, dict) and r.get("ts"):
                rec = r
                break
    if not rec:
        return None, {}
    fn = shard_name(rec["ts"], SITES[site]["tz"])
    shard = unpack_shard(read_json(os.path.join(d, "hist", fn)) or {}) or {}
    blocks = {}
    for sec, blk in rec.items():
        if sec in ("ts", "recovered", "note") or not isinstance(blk, dict):
            continue
        sb = shard.get(sec) if isinstance(shard, dict) else None
        merged = dict(blk)
        if isinstance(sb, dict):
            for k, v in sb.items():
                if k not in merged or not merged[k]:
                    merged[k] = v
        blocks[sec] = merged
    return rec, blocks


def kind_date(blk, name):
    """与前端 histKindDate 完全一致的上架日期取值顺序。"""
    for key in ("added_dates", "restored_dates"):
        v = (blk.get(key) or {}).get(name)
        if v:
            return ymd(v)
    for key in ("added_details", "restored_details"):
        det = (blk.get(key) or {}).get(name)
        if isinstance(det, dict):
            for f in ("上架日期", "上线日期", "onDate", "onlinePeriod", "onDateStr"):
                if det.get(f):
                    return ymd(det.get(f))
    return ""


def extract_targets(site, rec, blocks):
    """按前端五项标签口径提取 (板块, 业务名, 标签, 载荷) 清单。"""
    rec_date = str(rec.get("ts") or "")[:10]
    out = []
    for sec, blk in blocks.items():
        per = {}
        for name in (blk.get("added_names") or []):
            name = str(name or "").strip()
            if not name:
                continue
            d = kind_date(blk, name)
            if d and rec_date and d > rec_date:
                kind = "pre"
            elif d and rec_date and d < rec_date:
                kind = "back"
            else:
                kind = "new"
            per.setdefault((name, kind), {"name": name, "kind": kind, "sec": sec})
            per[(name, kind)]["on_date"] = d
        for name in (blk.get("restored_names") or []):
            name = str(name or "").strip()
            if name:
                per.setdefault((name, "back"),
                               {"name": name, "kind": "back", "sec": sec})
                per[(name, "back")]["on_date"] = kind_date(blk, name)
        for name in (blk.get("modified_names") or []):
            name = str(name or "").strip()
            if name:
                item = per.setdefault((name, "mod"),
                                      {"name": name, "kind": "mod", "sec": sec})
                item["diffs"] = (blk.get("modified_details") or {}).get(name) or []
                item["before"] = (blk.get("modified_before") or {}).get(name) or {}
                item["after"] = (blk.get("modified_after") or {}).get(name) or {}
        for name in (blk.get("removed_names") or []):
            name = str(name or "").strip()
            if name:
                per.setdefault((name, "off"),
                               {"name": name, "kind": "off", "sec": sec})
        out.extend(per.values())
    # 附带业务编号（方案编号 / reportNo），供定向抓取按精确身份定位
    for t in out:
        blk = blocks.get(t["sec"]) or {}
        codes = set(t.get("codes") or [])
        for key in ("added_details", "restored_details", "removed_details",
                    "modified_details", "modified_before", "modified_after"):
            det = (blk.get(key) or {}).get(t["name"])
            if isinstance(det, dict):
                for f in ("方案编号", "reportNo", "detail.reportNo"):
                    c = str(det.get(f) or "").strip()
                    if c:
                        codes.add(c)
        t["codes"] = sorted(codes)
    return out


# ───────────────────────── 四站独立二次真实抓取 ─────────────────────────

def _refetch_mobile(scope, budget=240):
    """移动：用官方加密接口单独重抓该板块（含正确省码与 SSL 兼容配置）。"""
    os.environ.setdefault(
        "OPENSSL_CONF", os.path.join(ROOT, "pipelines", "mobile", "openssl_legacy.cnf"))
    os.environ["FETCH_WORKERS"] = "5"
    os.environ["SECTION_INTERVAL"] = "0"
    os.environ["FETCH_HTTP_TIMEOUT"] = "15"
    os.environ["FETCH_DEADLINE_SECONDS"] = str(max(30, int(budget)))
    sys.path.insert(0, os.path.join(ROOT, "pipelines", "mobile"))
    import fetcher
    # fetch_section_with_retry 依赖模块级 _DEADLINE_AT 做硬截止
    fetcher._DEADLINE_AT = time.time() + max(30, int(budget))
    code = fetcher._section_map().get(scope, ("2", "731"))[1]
    res = fetcher.fetch_section_with_retry(scope, code, attempts=1)
    items = res.get("items") or []
    failed = list(res.get("failed_categories") or [])
    complete = bool(items) and not failed and not res.get("error")
    return {"items": items, "complete": complete,
            "failed": len(failed), "error": (res.get("error") or "")[:200]}


def _refetch_unicom(scope, budget=240):
    """联通：用官方目录 + 列表 + 详情接口单独重抓该板块。"""
    sys.path.insert(0, os.path.join(ROOT, "pipelines"))
    import unicom_pipeline as U
    os.environ["UNICOM_SCOPE_WORKERS"] = "1"
    os.environ["UNICOM_TOTAL_BUDGET"] = str(max(30, int(budget)))
    idx = U.load_index(site_dir("unicom"))
    jobs = U.build_jobs(idx)
    cats = U.build_categories(idx)
    if scope not in jobs:
        return {"items": [], "complete": False, "failed": 1, "error": "未知板块"}
    res = U.build_scope(scope, *jobs[scope], categories=cats,
                        deadline=time.time() + max(30, int(budget)))
    items = res.get("items") or []
    complete = bool(items) and not res.get("partial")
    return {"items": items, "complete": complete,
            "failed": 1 if res.get("partial") else 0, "error": ""}


def _refetch_telecom(scope, budget=240):
    """电信：用官方 wapportalweb 接口单独重抓该板块。"""
    sys.path.insert(0, os.path.join(ROOT, "pipelines"))
    import telecom_pipeline as T
    os.environ["TELECOM_SCOPE_WORKERS"] = "1"
    os.environ["TELECOM_TOTAL_BUDGET"] = str(max(30, int(budget)))
    if scope not in T.SCOPES:
        return {"items": [], "complete": False, "failed": 1, "error": "未知板块"}
    meta = {}
    items = T.fetch_scope(scope, T.SCOPES[scope]["prov"], meta)
    items = T.filter_test_items(items)
    complete = bool(items) and not meta.get("failed")
    return {"items": items, "complete": complete,
            "failed": int(meta.get("failed") or 0), "error": ""}


def _refetch_gb(scope, budget=240):
    """广电：用官方 goods 接口单独重抓该板块。"""
    sys.path.insert(0, os.path.join(ROOT, "pipelines"))
    import gb_pipeline as G
    os.environ["GB_SCOPE_WORKERS"] = "1"
    os.environ["GB_TOTAL_BUDGET"] = str(max(30, int(budget)))
    area = {sc: a for sc, a, _n in G.AREAS}.get(scope)
    if area is None:
        return {"items": [], "complete": False, "failed": 1, "error": "未知板块"}
    items, failed = G.fetch_scope(scope, area)
    return {"items": items, "complete": bool(items) and not failed,
            "failed": int(failed or 0), "error": ""}


REFETCHERS = {"mobile": _refetch_mobile, "unicom": _refetch_unicom,
              "telecom": _refetch_telecom, "gb": _refetch_gb}


# ─────────────────────── 定向抓取：只抓变动业务（默认） ───────────────────────
# 与「整板块全量抓取」不同，这里只针对五项标签变动清单里的业务发起精确查询：
#   移动  动态分类单轮解密查询 → 仅保留命中变动目标的条目（不做多轮重采）
#   联通  threeLevelName 目录枚举 + operateData/<source_id> 单条详情精确查询
#   电信  tariffSectionHome + tariffSectionQuery 并发板块查询 → 仅留命中条目
#   广电  queryTariffAllByCond 带 productName=<业务名> 精确查询
# 仅当所有定向请求均成功（无网络错误 / 无预算截断）才允许据此判定「未检索到」，
# 且定向结果绝不覆盖板块全量数据文件，只用于五项标签验证与误判修正。

def _target_keys(targets):
    names, codes = set(), set()
    for t in targets:
        names.add(norm(t["name"]))
        codes.update(t.get("codes") or [])
        for src in (t.get("before"), t.get("after")):
            if isinstance(src, dict):
                for k in ("方案编号", "reportNo", "detail.reportNo"):
                    c = str(src.get(k) or "").strip()
                    if c:
                        codes.add(c)
    return names, codes


def _name_hit(actual, target):
    """规范化名称匹配，兼容广电 200 字截断（末尾 …）。"""
    a, t = norm(actual), norm(target)
    if not a or not t:
        return False
    if a == t:
        return True
    if t.endswith("…") and len(t) > 1 and a.startswith(t[:-1]):
        return True
    if a.endswith("…") and len(a) > 1 and t.startswith(a[:-1]):
        return True
    return False


def match_target_item(site, target, items):
    """定向结果按业务编号优先匹配，避免同名不同编号互相串号。

    四站上游均存在「同名不同方案编号 / reportNo 是不同资费」的情况；
    若历史目标带编号，则只有编号一致才算同一业务，否则宁可判 missing
    也不拿另一档资费的字段去证伪真实变动。
    """
    codes = set(target.get("codes") or [])
    for src in (target.get("before"), target.get("after")):
        if isinstance(src, dict):
            for k in ("方案编号", "reportNo", "detail.reportNo"):
                c = str(src.get(k) or "").strip()
                if c:
                    codes.add(c)
    if codes:
        for it in items or []:
            f = item_fields_of(site, it)
            for k in ("方案编号", "reportNo", "detail.reportNo"):
                if str(f.get(k) or "").strip() in codes:
                    return it
        return None
    for it in items or []:
        if _name_hit(item_name(site, it), target["name"]):
            return it
    return None


def _refetch_targets_mobile(scope, targets, budget=240):
    """移动：动态分类各发一次单轮解密查询，只保留命中变动目标的条目。"""
    os.environ.setdefault(
        "OPENSSL_CONF", os.path.join(ROOT, "pipelines", "mobile", "openssl_legacy.cnf"))
    os.environ["FETCH_HTTP_TIMEOUT"] = "12"
    os.environ["FETCH_DEADLINE_SECONDS"] = str(max(30, int(budget)))
    sys.path.insert(0, os.path.join(ROOT, "pipelines", "mobile"))
    import fetcher
    fetcher._DEADLINE_AT = time.time() + max(30, int(budget))
    deadline = fetcher._DEADLINE_AT
    code = fetcher._section_map().get(scope, ("2", "731"))[1]
    opener = fetcher._build_opener()
    combos = fetcher._categories(code, opener)
    names, codes = _target_keys(targets)
    items, seen, failed = [], set(), []
    seen_lock = __import__("threading").Lock()
    import concurrent.futures

    def query_combo(ta, t1, t2):
        params = {
            "cellNum": "99999999999", "province": code, "isPublic": "1",
            "linkScn": "1", "tariffAttr": ta, "type1": t1, "type2": t2,
            "page": 1, "limit": 10000, "xk": str(uuid.uuid4()),
        }
        try:
            plain = fetcher._post(opener, fetcher._encrypt(params), fetcher._pick_ua())
            beans = ((json.loads(plain) or {}).get("data") or {}).get("beans") or []
        except Exception as e:
            return None, "分类 %s/%s/%s 定向查询失败: %s" % (ta, t1, t2, str(e)[:100])
        rows = []
        for b in beans:
            for nm in (b.get("nonModuleList") or []):
                rows.append(nm)
            for mod in (b.get("moduleList") or []):
                rows.extend(mod.get("tariffList") or [])
        # 源站偶发返回空集：换 UA 重试一次，避免把变动业务误判成已下架
        if not rows and time.time() <= deadline:
            try:
                params["xk"] = str(uuid.uuid4())
                plain = fetcher._post(opener, fetcher._encrypt(params), fetcher._pick_ua())
                beans = ((json.loads(plain) or {}).get("data") or {}).get("beans") or []
                for b in beans:
                    for nm in (b.get("nonModuleList") or []):
                        rows.append(nm)
                    for mod in (b.get("moduleList") or []):
                        rows.extend(mod.get("tariffList") or [])
            except Exception as e:
                return None, "分类 %s/%s/%s 空集重试失败: %s" % (ta, t1, t2, str(e)[:100])
        hits = []
        for nm in rows:
            name = fetcher._s(nm.get("name"))
            mapped = fetcher._nm_to_fields(nm)
            cno = fetcher._s(mapped.get("方案编号")) or name
            if not any(_name_hit(name, t) for t in names) and cno not in codes:
                continue
            hits.append({"name": name,
                         "fields": {k: (mapped.get(k) or "") for k in fetcher.FIELD_KEYS}})
        return hits, None

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
        futs = [ex.submit(query_combo, ta, t1, t2) for ta, t1, t2 in combos]
        for fut in concurrent.futures.as_completed(futs):
            hits, err = fut.result()
            if err:
                failed.append(err)
            else:
                for it in hits:
                    key = it["fields"].get("方案编号") or it["name"]
                    with seen_lock:
                        if key not in seen:
                            seen.add(key)
                            items.append(it)
    for msg in failed:
        print("  [mobile/%s] %s" % (scope, msg), flush=True)
    return {"items": items, "complete": not failed and bool(combos),
            "failed": len(failed), "error": "", "probes": len(combos), "matched": len(items)}


def _refetch_targets_unicom(scope, targets, budget=240):
    """联通：目录枚举取 id + operateData/<source_id> 按单条精确抓详情。"""
    sys.path.insert(0, os.path.join(ROOT, "pipelines"))
    import unicom_pipeline as U
    idx = U.load_index(site_dir("unicom"))
    jobs = U.build_jobs(idx)
    cats = U.build_categories(idx)
    if scope not in jobs:
        return {"items": [], "complete": False, "failed": 1,
                "error": "未知板块", "probes": 0, "matched": 0}
    pid, cid, attr = jobs[scope]
    attrs = [1, 2] if str(attr) in ("1", "2") else [attr]
    names, codes = _target_keys(targets)
    deadline = time.time() + max(30, int(budget))
    # 本地板块数据中的 source_id 可直接用于精确详情查询
    base = unpack_obj(read_json(os.path.join(site_dir("unicom"), scope + ".json")) or {}) or {}
    local_sid = {}
    for it in base.get("items") or []:
        n = norm(it.get("title") or it.get("name") or "")
        if n and it.get("source_id"):
            local_sid.setdefault(n, it["source_id"])
    # 完整并发枚举目录（仅 id/name，不抓任何非变动业务的详情），
    # 这样「目录里没有」才能作为下线停售的确证。
    # 上游 threeLevelName 频繁 Connection Reset，串行 44 次请求叠加 5 次退避
    # 极易耗尽 180s 板块预算（实测 6 省目录失败、544 项被误标 incomplete）。
    # 并发枚举 + 短重试 + 失败目录补抓一轮，兼顾速度与判定严格性。
    catalog, failed, probes = {}, 0, 0
    cat_lock = __import__("threading").Lock()
    tasks = [(cat, a, {"provinceId": pid, "cityId": cid,
                       "tariffAttributes": int(a) if str(a) in ("1", "2") else 1,
                       "firstLevel": cat["first"], "secondLevel": cat["second"]})
             for a in attrs for cat in cats]

    def fetch_catalog(payload):
        d = U._post("threeLevelName", payload, retries=3)
        code, msg = str(d.get("code") or ""), str(d.get("msg") or "")
        if code == "0001" and msg == "当前目录下暂无资费信息":
            return []
        if code != "0000":
            raise RuntimeError("code=%s msg=%s" % (code, msg[:60]))
        return [x for x in ((d.get("data") or {}).get("dataList") or []) if x.get("id")]

    def collect(cat, rows):
        with cat_lock:
            for x in rows:
                catalog.setdefault(norm(x.get("name")), {"id": x["id"], "cat": cat})

    import concurrent.futures
    cat_errors = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        futs = [(cat, a, p, ex.submit(fetch_catalog, p)) for cat, a, p in tasks]
        for cat, a, p, fut in futs:
            probes += 1
            try:
                collect(cat, fut.result())
            except Exception as e:
                cat_errors.append((cat, a, p, str(e)[:100]))
    # 瞬时重置的目录补抓一轮，仍失败才记 incomplete
    if cat_errors:
        retry_failed = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            futs = [(cat, a, p, ex.submit(fetch_catalog, p))
                    for cat, a, p, _ in cat_errors]
            for cat, a, p, fut in futs:
                probes += 1
                try:
                    collect(cat, fut.result())
                except Exception as e:
                    retry_failed.append((cat, a, str(e)[:100]))
        for cat, a, err in retry_failed:
            failed += 1
            print("  [unicom/%s] 目录 %s/%s(attr=%s) 失败: %s"
                  % (scope, cat.get("first_name"), cat.get("second_name"), a, err),
                  flush=True)
    sid_map = {}
    for t in targets:
        n = norm(t["name"])
        sid = local_sid.get(n) or (catalog.get(n) or {}).get("id")
        if sid:
            sid_map[n] = sid
    items, detail_failed = [], 0

    def fetch_one(n, sid):
        if time.time() > deadline:
            return None, "budget"
        try:
            d = U._post("operateData/" + sid,
                        {"provinceId": pid, "cityId": cid, "page": 1, "size": 10000},
                        retries=3)
            dlist = (d.get("data") or {}).get("dataList") or []
            if not dlist:
                return None, None
            item = dlist[0]
            dl = (item.get("detailsList") or [{}])[0] or {}
            det = U._extract(dl, item)
            cat = (catalog.get(n) or {}).get("cat") or {}
            return {
                "id": "cucc_" + str(det.get("reportNo") or sid),
                "source_id": sid,
                "title": det.get("name") or item.get("name") or "",
                "detail": det,
                "fee": det.get("feesStandard", ""),
                "firstLevel": det.get("codeType") or cat.get("first_name", ""),
                "secondLevel": cat.get("second_name", "") or det.get("secondLevelType", ""),
            }, None
        except Exception as e:
            return None, str(e)[:100]

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(fetch_one, n, sid): n for n, sid in sid_map.items()}
        for fut in concurrent.futures.as_completed(futs):
            it, err = fut.result()
            if err:
                detail_failed += 1
                if err != "budget":
                    print("  [unicom/%s] 详情 %s 失败: %s" % (scope, futs[fut], err), flush=True)
            elif it:
                items.append(it)
    return {"items": items, "complete": failed == 0 and detail_failed == 0 and bool(cats),
            "failed": failed + detail_failed, "error": "",
            "probes": probes + len(sid_map), "matched": len(items)}


def _refetch_targets_telecom(scope, targets, budget=240):
    """电信：并发查询各板块 official 列表，仅保留命中变动目标的条目。"""
    sys.path.insert(0, os.path.join(ROOT, "pipelines"))
    import telecom_pipeline as T
    if scope not in T.SCOPES:
        return {"items": [], "complete": False, "failed": 1,
                "error": "未知板块", "probes": 0, "matched": 0}
    prov = T.SCOPES[scope]["prov"]
    rc = T.home(prov)
    sess = rc.get("sessionid")
    boards = rc.get("lableOneList") or []
    names, codes = _target_keys(targets)
    deadline = time.time() + max(30, int(budget))

    def one(b):
        if time.time() > deadline:
            return [], "budget"
        try:
            rq = T.query(sess, prov, b["id"])
            lst = rq.get("zoneTitleList")
            if not isinstance(lst, list):
                raise RuntimeError("zoneTitleList 非列表")
            expected = rq.get("zoneTitleListCount")
            if expected is not None and int(expected) > 0 and not lst:
                raise RuntimeError("zoneTitleListCount>0 但列表为空")
            out = []
            for x in lst:
                it = T.parse_item(x)
                rn = str((it.get("detail") or {}).get("reportNo") or "").strip()
                if any(_name_hit(it["title"], t) for t in names) or (rn and rn in codes):
                    out.append(it)
            return out, None
        except Exception as e:
            return [], str(e)[:100]

    items, failed = [], 0
    import concurrent.futures
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        for out, err in ex.map(one, boards):
            if err:
                failed += 1
                if err != "budget":
                    print("  [telecom/%s] 板块查询失败: %s" % (scope, err), flush=True)
            items.extend(out)
    return {"items": items, "complete": failed == 0 and bool(boards),
            "failed": failed, "error": "", "probes": len(boards), "matched": len(items)}


def _refetch_targets_gb(scope, targets, budget=240):
    """广电：queryTariffAllByCond 带 productName 按业务名定向精确查询。"""
    sys.path.insert(0, os.path.join(ROOT, "pipelines"))
    import gb_pipeline as G
    area = {sc: a for sc, a, _n in G.AREAS}.get(scope)
    if area is None:
        return {"items": [], "complete": False, "failed": 1,
                "error": "未知板块", "probes": 0, "matched": 0}
    names, codes = _target_keys(targets)
    deadline = time.time() + max(30, int(budget))

    def _query(body):
        """定向核验使用短超时独立请求：正式管线 G._post 的 40s×4 重试
        会把单个板块拖到 600s+，远超核验 180s 板块预算。"""
        import urllib.request
        payload = json.dumps(body).encode("utf-8")
        last = None
        for a in range(3):
            if time.time() > deadline:
                break
            req = urllib.request.Request(G.API + "queryTariffAllByCond", data=payload,
                                         headers=G.HDRS, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=15, context=G._ctx) as r:
                    return json.loads(r.read().decode("utf-8"))
            except Exception as e:
                last = e
                time.sleep(1)
        raise last if last is not None else RuntimeError("budget")

    def one(t):
        if time.time() > deadline:
            return [], "budget"
        body = {
            "channelId": G.CHANNEL, "type1": "GZ", "type2": "", "type3": "",
            "productName": t["name"], "stateFlag": "1", "minPrice": "", "maxPrice": "",
            "applicableArea": area, "pageNum": 1, "pageSize": 10000,
            "timestamp": int(time.time() * 1000),
        }
        try:
            d = _query(body)
            if d.get("ok") is False:
                msg = str(d.get("message") or "")
                # 接口对「确实查不到该业务」返回 ok=false + 查询无数据，
                # 这是正常的空集（off 标签的确证），不是请求失败。
                if any(k in msg for k in ("查询无数据", "无数据", "暂无", "没有查询")):
                    return [], None
                raise RuntimeError(msg[:80] or "ok=false")
            out = []
            for x in (d.get("data") or []):
                it = G.parse_item(x)
                rn = str((it.get("detail") or {}).get("reportNo") or "").strip()
                if _name_hit(it.get("title") or "", t["name"]) or (rn and rn in codes):
                    out.append(it)
            return out, None
        except Exception as e:
            return [], str(e)[:100]

    items, failed, seen = [], 0, set()
    import concurrent.futures
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(one, t) for t in targets]
        for fut in concurrent.futures.as_completed(futs):
            out, err = fut.result()
            if err:
                failed += 1
                if err != "budget":
                    print("  [gb/%s] 定向查询失败: %s" % (scope, err), flush=True)
            for it in out:
                k = str((it.get("detail") or {}).get("reportNo") or it.get("title") or "")
                if k not in seen:
                    seen.add(k)
                    items.append(it)
    return {"items": items, "complete": failed == 0,
            "failed": failed, "error": "", "probes": len(targets), "matched": len(items)}


TARGETED_REFEXCHERS = {
    "mobile": _refetch_targets_mobile,
    "unicom": _refetch_targets_unicom,
    "telecom": _refetch_targets_telecom,
    "gb": _refetch_targets_gb,
}


def item_name(site, it):
    if not isinstance(it, dict):
        return ""
    if site == "mobile":
        return str(it.get("name") or it.get("title") or "").strip()
    return str(it.get("title") or it.get("name") or "").strip()


def item_fields_of(site, it):
    """把二次抓取条目转成与历史 modified_details 同口径的 {字段: 值}。"""
    if site == "mobile":
        f = dict(it.get("fields") or {})
        if it.get("name"):
            # 历史 modified_details 用「业务名称」键记录 name 变化，
            # 与 FIELD_KEYS 口径对齐，避免把业务名变更误判为字段不一致。
            f["name"] = it["name"]
            f["业务名称"] = it["name"]
        return f
    return item_fields(it)


def build_index(site, items):
    """构造名称索引。"""
    by_name = {}
    for it in items or []:
        n = norm(item_name(site, it))
        if n and n not in by_name:
            by_name[n] = it
    return by_name


def find_item(site, by_name, target, all_items=None):
    """按方案编号优先、业务名称兜底定位二次抓取中的同一业务。"""
    code = ""
    for src in (target.get("before"), target.get("after")):
        if isinstance(src, dict):
            code = str(src.get("方案编号") or src.get("reportNo") or
                       src.get("detail.reportNo") or "").strip()
            if code:
                break
    if code:
        for it in (all_items or list(by_name.values())):
            f = item_fields_of(site, it)
            if code in (str(f.get("方案编号") or ""), str(f.get("reportNo") or ""),
                        str(f.get("detail.reportNo") or "")):
                return it
    return by_name.get(norm(target["name"]))


def field_value(fields, key):
    """兼容带 / 不带 detail. 前缀的字段名（随 item_fields 顶层冲突策略变化）。"""
    if key in fields:
        return fields[key]
    if key.startswith("detail."):
        return fields.get(key.split(".", 1)[1], "")
    return ""


def verify_one(site, target, by_name, all_items=None):
    """对单个变动业务执行二次验证，返回 verdict + 真实证据。"""
    kind = target["kind"]
    name = target["name"]
    it = find_item(site, by_name, target, all_items=all_items)
    base = {"name": name, "kind": kind, "label": LABELS[kind],
            "section": target["sec"]}
    if kind == "off":
        if it is None:
            base.update(verdict="verified", evidence="二次抓取中未检索到该业务，下线停售确认")
        else:
            base.update(verdict="false_removed",
                        evidence="二次抓取中仍检索到该业务，下线停售为误判")
        return base
    if it is None:
        base.update(verdict="missing",
                    evidence="二次抓取中未检索到该业务，暂不作结论")
        return base
    fields = item_fields_of(site, it)

    if kind == "mod":
        diffs = target.get("diffs") or []
        if not diffs:
            # 仅名称存在但分片缺明细时，用 before/after 键集合构造差异
            before, after = target.get("before") or {}, target.get("after") or {}
            diffs = [{"field": k, "from": norm(before.get(k)), "to": norm(after.get(k))}
                     for k in sorted(set(before) | set(after))
                     if norm(before.get(k)) != norm(after.get(k))]
        if not diffs:
            base.update(verdict="incomplete", evidence="历史分片缺少字段级明细")
            return base
        matched_to, matched_from, wrong, checks = 0, 0, 0, []
        for row in diffs[:DETAIL_CAP]:
            f = str(row.get("field") or "")
            frm, to = norm(row.get("from")), norm(row.get("to"))
            actual = norm(field_value(fields, f))
            if actual == to and to != frm:
                matched_to += 1
            elif actual == frm:
                matched_from += 1
            else:
                wrong += 1
            checks.append({"field": f, "from": frm, "expected": to,
                           "actual": actual,
                           "change_type": ("字段新增" if not frm and to else
                                           "字段减少" if frm and not to else "字段值修改")})
        base["checks"] = checks
        if matched_to == len(diffs[:DETAIL_CAP]) and wrong == 0:
            base.update(verdict="verified",
                        evidence="二次抓取确认 %d 项字段变动（含增/减字段）" % matched_to)
        elif matched_from == len(diffs[:DETAIL_CAP]) and wrong == 0:
            base.update(verdict="reverted",
                        evidence="二次抓取仍为修改前值，字段变动已回弹")
        else:
            base.update(verdict="mismatch",
                        evidence="二次抓取与记录的修改后值不一致（确认 %d / 回弹 %d / 不符 %d）"
                                 % (matched_to, matched_from, wrong))
        return base

    # pre / new / back：核验业务真实存在 + 上架日期与标签关系
    det = fields
    on_date = ""
    for k in ("上架日期", "上线日期", "onDate", "onlinePeriod", "onlineDay",
              "detail.onDate", "detail.onlinePeriod", "有效期限"):
        if ymd(det.get(k)):
            on_date = ymd(det.get(k))
            break
    on_date = on_date or target.get("on_date") or ""
    base["on_date"] = on_date
    base["expected_on_date"] = target.get("on_date") or ""
    if target.get("on_date") and on_date and on_date != target["on_date"]:
        base.update(verdict="mismatch",
                    evidence="二次抓取上架日期 %s 与历史记录 %s 不一致"
                             % (on_date, target["on_date"]))
    else:
        base.update(verdict="verified",
                    evidence="二次抓取确认业务存在，%s 标签成立（上架日期 %s）"
                             % (LABELS[kind], on_date or "未标注"))
    return base


# ───────────────────────── 误判修正（仅真实二次抓取结果） ─────────────────────────

BAD_VERDICTS = {"reverted", "false_removed", "mismatch"}


def _entry_name(x):
    if isinstance(x, dict):
        return norm(x.get("title") or x.get("name") or "")
    return norm(x)


def drop_from_block(blk, name, kind):
    """从最新历史板块块中移除单个被证伪的变动事件。"""
    tag = {"pre": "added", "new": "added", "back": "added",
           "mod": "modified", "off": "removed"}[kind]
    for suffix in ("_names", "_details", "_dates", "_before", "_after", "_list"):
            key = tag + suffix
            v = blk.get(key)
            if isinstance(v, list):
                blk[key] = [x for x in v if _entry_name(x) != norm(name)]
            elif isinstance(v, dict):
                v.pop(name, None)
    if kind == "back":
        for suffix in ("_names", "_details", "_dates", "_list"):
            key = "restored" + suffix
            v = blk.get(key)
            if isinstance(v, list):
                blk[key] = [x for x in v if _entry_name(x) != norm(name)]
            elif isinstance(v, dict):
                v.pop(name, None)
    # 计数以 names 剩余条数为准，避免数字与列表不一致
    blk[tag] = len(blk.get(tag + "_names") or [])
    blk["restored"] = len(blk.get("restored_names") or [])


def apply_corrections(site, rec, blocks, results):
    """按二次抓取真实结论修正最新历史记录、详情分片与板块数据。"""
    d = site_dir(site)
    bad = [r for r in results if r.get("verdict") in BAD_VERDICTS]
    changed = False
    if bad:
        for sec, name, kind in sorted({(r["section"], r["name"], r["kind"]) for r in bad}):
            blk = blocks.get(sec)
            if isinstance(blk, dict):
                drop_from_block(blk, name, kind)
        for sec, blk in blocks.items():
            if isinstance(rec.get(sec), dict):
                rec[sec] = blk
        hp = os.path.join(d, "history.json")
        hist = read_json(hp) or []
        for i, r in enumerate(hist):
            if isinstance(r, dict) and str(r.get("ts")) == str(rec.get("ts")):
                hist[i] = rec
                break
        write_json(hp, hist)
        # 同步清理该轮详情分片
        from round_history import clean_record, history_recent, history_version
        clean_record(rec)
        write_json(hp, hist)
        fn = shard_name(rec["ts"], SITES[site]["tz"])
        sp = os.path.join(d, "hist", fn)
        shard = unpack_shard(read_json(sp) or {}) or {}
        for sec, name, kind in sorted({(r["section"], r["name"], r["kind"]) for r in bad}):
            sb = shard.get(sec)
            if isinstance(sb, dict):
                drop_from_block(sb, name, kind)
        if shard:
            from site_compact import pack_shard
            write_json(sp, pack_shard(shard))
        write_json(os.path.join(d, "history_version.json"), history_version(hist))
        rp = os.path.join(d, "history_recent.json")
        if os.path.isfile(rp):
            write_json(rp, history_recent(hist))
        from dedup_history_business import process_site as dedup_site
        dedup_site(site, apply=True)
        changed = True
        print("  [%s] 已按二次抓取真实结果修正 %d 项误判" % (site, len(bad)))
    return changed


# ───────────────────────── 流式压缩包刷新 ─────────────────────────

def refresh_stream_packs(sites):
    """把核验后的最终数据打成流式压缩包，更新版本台账与站点包。"""
    cmds = []
    for site in sites:
        rel = SITES[site]["dir"] + "data"
        cmds.append([sys.executable, "scripts/build_update_pack.py",
                     "--site", site, "--dir", rel, "--force"])
    cmds += [
        [sys.executable, "scripts/build_history_packs.py"],
        [sys.executable, "scripts/build_site_bundle.py"],
        [sys.executable, "scripts/gen_framework_hash.py"],
        [sys.executable, "scripts/gen_version_days.py"],
        [sys.executable, "scripts/build_stream_ledger.py"],
    ]
    for cmd in cmds:
        print("[pack]", " ".join(cmd), flush=True)
        r = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
        if r.returncode:
            raise RuntimeError("流式包步骤失败 %s: %s" % (" ".join(cmd), r.stderr[-600:]))
        if r.stdout.strip():
            print("  " + r.stdout.strip().replace("\n", "\n  ")[-600:], flush=True)


# ───────────────────────── 主流程 ─────────────────────────

def verify_site(site, args, budget=None):
    """对自上次核验以来的新轮次做逐板块独立二次抓取与五项标签核验。"""
    # V34 河南界限裁决窗口保护：河南独立二次验证尚未出结论时，
    # 全局核验暂缓写入该站历史与流式包，避免两套核验同时改写同一轮历史。
    from henan_guard import STATE_ACTIVE, load_state
    if load_state(ROOT).get("pending", {}).get(site) in STATE_ACTIVE:
        print("[%s] 河南界限二次验证裁决中，全局核验延后一轮" % site, flush=True)
        return None
    t0 = time.time()
    budget = budget if budget is not None else args.deadline
    d = site_dir(site)
    hist = read_json(os.path.join(d, "history.json")) or []
    all_ts = [str(r.get("ts")) for r in hist
              if isinstance(r, dict) and r.get("ts")]
    if not all_ts:
        print("[%s] 无变化历史记录，跳过" % site, flush=True)
        return None
    prev = read_json(os.path.join(d, "change_verify.json")) or {}
    verified_ts = set(prev.get("verified_ts") or [])
    if args.history_ts:
        pending_raw = [args.history_ts]
    elif args.force:
        # --force 强制重验最近轮次，但不抹掉历史轮次的 verified_ts 台账
        pending_raw = all_ts[-args.max_rounds:]
    else:
        pool = all_ts[-args.max_rounds * 4:]
        pending_raw = [t for t in pool if t not in verified_ts][-args.max_rounds:]
    if not pending_raw:
        print("[%s] 轮次 %s 已完成二次验证，幂等跳过" % (site, all_ts[-1]), flush=True)
        return None

    # 逐轮读取历史 + 详情分片，汇总五项标签变动目标（带来源 ts）
    targets, recs, pending_ts = [], {}, []
    for ts in pending_raw:
        if budget and time.time() - t0 > budget:
            print("[%s] 达到本次核验总预算，剩余轮次留待下轮" % site, flush=True)
            break
        rec, blocks = load_full_record(site, ts)
        if not rec:
            continue
        pending_ts.append(ts)
        recs[ts] = (rec, blocks)
        for t in extract_targets(site, rec, blocks):
            t["history_ts"] = ts
            targets.append(t)
    if not pending_ts:
        return None
    counts = {}
    for t in targets:
        counts[t["kind"]] = counts.get(t["kind"], 0) + 1
    print("[%s] 待核验 %d 轮（%s ~ %s）五项标签变动：%s，共 %d 项" %
          (site, len(pending_ts), pending_ts[0], pending_ts[-1], counts, len(targets)),
          flush=True)
    if not targets:
        report = {"site": site, "label": SITES[site]["label"],
                  "schema_version": 2, "history_ts": all_ts[-1],
                  "verified_at": bj_str(), "status": "completed",
                  "pending_ts": pending_ts,
                  "verified_ts": sorted(verified_ts | set(pending_ts)),
                  "refetch_mode": "full-scope" if args.full_scope else "targeted",
                  "targets": 0, "counts_by_kind": {}, "counts_by_verdict": {},
                  "scopes": [], "results": []}
        if args.apply:
            write_json(os.path.join(d, "change_verify.json"), report)
        return report

    by_scope = {}
    for t in targets:
        by_scope.setdefault(t["sec"], []).append(t)
    ranked = sorted(by_scope.items(), key=lambda kv: -len(kv[1]))[:args.max_scopes]
    covered_scopes = {s for s, _ in ranked}
    targeted = os.getenv("REFETCH_TARGETED", "1") != "0" and not args.full_scope

    results, scope_reports = [], []
    for scope, stargets in ranked:
        if budget and time.time() - t0 > budget:
            print("  [%s] 达到核验时间预算，剩余板块留待下轮" % site, flush=True)
            for t in stargets:
                results.append({"name": t["name"], "kind": t["kind"],
                                "label": LABELS[t["kind"]], "section": scope,
                                "history_ts": t["history_ts"],
                                "verdict": "incomplete", "evidence": "达到核验时间预算"})
            break
        baseline = read_json(os.path.join(d, scope + ".json")) or {}
        base_n = len(unpack_obj(baseline).get("items") or [])
        print("  [%s/%s] %s（变动 %d 项，基线 %d 条）..." %
              (site, scope, "定向二次抓取变动业务" if targeted else "完整二次抓取板块",
               len(stargets), base_n), flush=True)
        ts_fetch = time.time()
        scope_budget = min(180, max(30, int(budget - (time.time() - t0))))
        try:
            if targeted:
                got = TARGETED_REFEXCHERS[site](scope, stargets, budget=scope_budget)
            else:
                got = REFETCHERS[site](scope, budget=scope_budget)
        except Exception as e:
            got = {"items": [], "complete": False, "failed": 1,
                   "error": traceback.format_exc(limit=2)[-300:]}
        items = got.get("items") or []
        ratio = (len(items) / float(base_n)) if base_n else 0.0
        # 定向模式以「全部定向请求成功」为完整标准；
        # 完整板块模式要求样本量达到 MIN_RATIO，避免上游子集波动被当成完整抓取。
        complete = bool(got.get("complete")) and (
            targeted or not base_n or ratio >= MIN_RATIO)
        cost = round(time.time() - ts_fetch, 1)
        print("  [%s/%s] %s %d 条 / 基线 %d 条，完整=%s，用时 %.1fs%s" %
              (site, scope, "命中变动业务" if targeted else "实抓",
               len(items), base_n, complete, cost,
               ("，错误=" + got["error"][:120]) if got.get("error") else ""),
              flush=True)
        scope_reports.append({"scope": scope, "targets": len(stargets),
                              "mode": "targeted" if targeted else "full-scope",
                              "probes": got.get("probes", 0),
                              "matched": got.get("matched", len(items)),
                              "base_items": base_n, "refetched_items": len(items),
                              "ratio": round(ratio, 3), "complete": complete,
                              "failed_categories": got.get("failed", 0),
                              "cost_s": cost, "fetched_at": bj_str()})
        for t in stargets:
            if not complete:
                r = {"name": t["name"], "kind": t["kind"],
                     "label": LABELS[t["kind"]], "section": scope,
                     "history_ts": t["history_ts"],
                     "verdict": "incomplete",
                     "evidence": ("定向核验请求不完整（失败 %d 次），不做判定"
                                  % got.get("failed", 0)) if targeted else
                                 "二次抓取不完整（%d/%d 条），不做判定"
                                 % (len(items), base_n)}
            else:
                # 统一按业务编号精确指认同一业务，杜绝同名不同编号串号
                hit = match_target_item(site, t, items)
                r = verify_one(site, t,
                               {norm(t["name"]): hit} if hit else {},
                               [hit] if hit else [])
                r["history_ts"] = t["history_ts"]
            results.append(r)

    # 超出板块预算的轮次目标记 incomplete，该轮不推进 verified_ts
    for t in targets:
        if t["sec"] not in covered_scopes:
            results.append({"name": t["name"], "kind": t["kind"],
                            "label": LABELS[t["kind"]], "section": t["sec"],
                            "history_ts": t["history_ts"], "verdict": "incomplete",
                            "evidence": "超出单轮板块核验上限，留待下轮二次抓取"})

    vc, vk = {}, {}
    for r in results:
        vc[r["verdict"]] = vc.get(r["verdict"], 0) + 1
        vk[r["kind"]] = vk.get(r["kind"], 0) + 1
    done_ts = [ts for ts in pending_ts
               if not any(r.get("history_ts") == ts and r.get("verdict") == "incomplete"
                          for r in results)]
    verified_ts.update(done_ts)
    report = {"site": site, "label": SITES[site]["label"],
              "schema_version": 2, "history_ts": all_ts[-1],
              "verified_at": bj_str(), "status": "completed",
              "pending_ts": pending_ts, "verified_ts": sorted(verified_ts),
              "refetch_mode": "targeted" if targeted else "full-scope",
              "method": ("五项标签变动业务定向二次真实抓取核验（只抓变动业务，不抓全板块）"
                         if targeted else "五项历史变化标签业务/套餐逐板块独立二次真实抓取核验"),
              "targets": len(targets), "verified_scopes": len(scope_reports),
              "counts_by_kind": vk, "counts_by_verdict": vc,
              "scopes": scope_reports,
              "results": results}
    if args.apply:
        for ts in pending_ts:
            sub = [r for r in results if r.get("history_ts") == ts]
            if not sub or ts not in recs:
                continue
            # 按板块粒度修正：只需二次抓取完整的板块才能据此证伪误判，
            # 不再因同轮其它板块 incomplete 而阻断已确证误判的修正。
            # 板块二次抓取完整才允许按真实结果修正该轮误判
            ok_scopes = {s["scope"] for s in scope_reports if s.get("complete")}
            safe = [r for r in sub if r.get("verdict") in BAD_VERDICTS
                    and r.get("section") in ok_scopes]
            if safe:
                apply_corrections(site, recs[ts][0], recs[ts][1], safe)
                # 二次核验只修正历史误判，绝不用二次抓取结果覆盖板块全量数据：
                # 上游按子集返回时，局部/残缺结果会误删正常业务（详见第1轮全量测试）。
                # 板块在架清单由每 2 小时一次的正式抓取管线维护。
        write_json(os.path.join(d, "change_verify.json"), report)
    print("[%s] 核验完成（%s）：%s，耗时 %.1fs" %
          (site, "定向" if targeted else "全板块", vc, time.time() - t0), flush=True)
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--site", choices=list(SITES) + ["all"], default="all")
    ap.add_argument("--apply", action="store_true", help="写入核验报告、修正误判并刷新流式包")
    ap.add_argument("--force", action="store_true", help="即使该轮已核验也重新抓取")
    ap.add_argument("--history-ts", default="", help="指定要核验的历史轮次 ts")
    ap.add_argument("--max-scopes", type=int, default=DEFAULT_MAX_SCOPES)
    ap.add_argument("--full-scope", action="store_true",
                    help="回退到整板块全量二次抓取模式（默认只定向抓取变动业务）")
    ap.add_argument("--max-rounds", type=int, default=int(os.getenv("REFETCH_MAX_ROUNDS") or "6"),
                    help="单次最多补验的历史轮次数")
    ap.add_argument("--deadline", type=int, default=int(os.getenv("REFETCH_DEADLINE") or "2700"),
                    help="四站共享的总核验预算（秒）")
    ap.add_argument("--skip-packs", action="store_true", help="跳过流式包刷新（调试用）")
    args = ap.parse_args()
    sites = list(SITES) if args.site == "all" else [args.site]
    reports = {}
    started = time.time()
    # 四站上游域名与本地数据目录完全独立，并行核验把总耗时从「四站相加」
    # 压到「最慢一站」，保证 2 小时抓取节拍内稳定完成。
    import concurrent.futures

    def run_site(site):
        # 四站并发执行且上游完全独立：每站使用等量独立预算，
        # 避免慢站（联通/移动）吃掉全部时间导致电信/广电被跳过。
        try:
            return site, verify_site(site, args, budget=args.deadline)
        except Exception as e:
            print("[%s] 核验异常：%s" % (site, e), file=sys.stderr)
            traceback.print_exc()
            return site, None

    if len(sites) > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(sites)) as pool:
            for site, r in pool.map(run_site, sites):
                if r:
                    reports[site] = r
    else:
        _, r = run_site(sites[0])
        if r:
            reports[sites[0]] = r
    if args.apply and reports and not args.skip_packs:
        refresh_stream_packs(sites)
    print("[verify-change-refetch] 站点=%s 应用=%s 报告=%d" %
          (",".join(sites), args.apply, len(reports)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
