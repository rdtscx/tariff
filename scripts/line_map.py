#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""四站线路判断 / 择优 / 映射脚本（主站 + 三个子站）。

用途
  1. 自行判断每条线路的「运营商 + 省份」，映射到用户主站(mobile)与三个
     子站(lt 联通 / dx 电信 / gd 广电)，不靠人工指定；
  2. 同运营商同省份下，对「两段链接」同时抓取探测，按
     可用 → 新鲜度 → 延迟 择优，另一条留作备用；
  3. 输出 line-map.json 作为仓库内可核验的线路台账，供定时抓取节拍使用。

优化逻辑
  - 并行探测（ThreadPoolExecutor），单条超时降级不影响整轮；
  - 失败分轨：探测失败的线路保留上版结论，不把整轮映射清空；
  - 参考线路（对标站）只做新鲜度对照，不接管用户站数据请求，避免串数据；
  - 择优只在「同一运营商 + 同一省份」的线路之间进行，避免跨运营商/跨省串线。
"""
import argparse
import concurrent.futures
import datetime
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(ROOT, "line-map.json")

# 用户站四站映射：运营商 → (站点 key, 子站目录, 数据前缀, 抓取工作流)
SITES = {
    "mobile":  {"site": "mobile", "dir": "",     "name": "主站·中国移动", "workflow": "mobile-build.yml"},
    "unicom":  {"site": "lt",     "dir": "lt/",  "name": "子站·中国联通", "workflow": "unicom-build.yml"},
    "telecom": {"site": "dx",     "dir": "dx/",  "name": "子站·中国电信", "workflow": "telecom-build.yml"},
    "gb":      {"site": "gd",     "dir": "gd/",  "name": "子站·中国广电", "workflow": "gb-build.yml"},
}
# 运营商判定特征（按域名/API 路径，顺序即优先级）
OP_RULES = [
    ("mobile",  ["10086.cn", "cmcc-app", "nrapigate"]),
    ("unicom",  ["10010.com", "queryTariffNew", "zifeizhuanquwt"]),
    ("telecom", ["189.cn", "tariffSection", "rateZone"]),
    ("gb",      ["10099.com.cn", "contact-web", "expensesNotice"]),
]
# 省份判定：对标站为湖南站，用户站为 31 省 + 全网（含湖南）
PROV_RULES = [
    ("湖南", ["hunan-tariff-site", "hunan", "prov=731", "hnvip"]),
    ("全网/31省", ["quanguo", "tariff", "tariff-site"]),
]
# 两段链接：每个运营商的「数据线路」+「目录/入口线路」，另含对标站两段站点链接
# role: data=数据线路, catalog=目录/入口线路, site=站点线路
LINKS = [
    {"id": "mobile_data",    "role": "data",    "source": "user",
     "url": "https://h.app.coc.10086.cn/website/nrapigate/nrtariff/new/Tariff/getTariffListInfo"},
    {"id": "mobile_catalog", "role": "catalog", "source": "user",
     "url": "https://h.app.coc.10086.cn/website/nrapigate/nrtariff/new/Tariff/getType2List"},
    {"id": "unicom_data",    "role": "data",    "source": "user",
     "url": "https://m.client.10010.com/servicequerybusiness/queryTariffNew/"},
    {"id": "unicom_catalog", "role": "catalog", "source": "user",
     "url": "https://img.client.10010.com/zifeizhuanquwt/index.html"},
    {"id": "telecom_data",   "role": "data",    "source": "user",
     "url": "https://www.189.cn/wapportalweb/wapportalweb/tariffSection.do"},
    {"id": "telecom_catalog", "role": "catalog", "source": "user",
     "url": "https://www.189.cn/wapportalweb/rateZone/index.html"},
    {"id": "gb_data",        "role": "data",    "source": "user",
     "url": "https://m.10099.com.cn/contact-web/api/goods/"},
    {"id": "gb_catalog",     "role": "catalog", "source": "user",
     "url": "https://m.10099.com.cn/expensesNotice/"},
    # 对标站两段站点链接（只做参考对照，不接管用户站数据请求）
    {"id": "peer_site_main", "role": "site", "source": "peer",
     "url": "https://woshiyigemanhuajia.github.io/hunan-tariff-site/"},
    {"id": "peer_site_mirror", "role": "site", "source": "peer",
     "url": "https://hnvip.pages.dev/"},
]
# 用户站数据线路容灾（line-router.js 同源 / jsDelivr / raw）
USER_DATA_LINES = [
    {"line": "github", "base": "https://rdtscx.github.io/tariff/"},
    {"line": "cdn", "base": "https://cdn.jsdelivr.net/gh/rdtscx/tariff@main/"},
    {"line": "raw", "base": "https://raw.githubusercontent.com/rdtscx/tariff/main/"},
]
SITES_SITE_KEYS = tuple(v["site"] for v in SITES.values())
CADENCE = {"cron": "0 0,4,12,16 * * *", "utc_hours": [0, 4, 12, 16],
           "beijing_hours": [0, 8, 12, 20], "slot_seconds": 14400,
           "window_seconds": 5400, "fresh_seconds": 32400}


def detect_operator(url):
    u = str(url).lower()
    for op, keys in OP_RULES:
        if any(k in u for k in keys):
            return op
    return ""


def detect_province(url, operator=""):
    u = str(url).lower()
    for prov, keys in PROV_RULES:
        if any(k in u for k in keys):
            return prov
    # 源站 API 默认覆盖 31 省 + 全网（含对标省份湖南）
    return "全网/31省"


def site_of(operator):
    return SITES.get(operator, {}).get("site", "")


def probe(url, timeout=12, post=False):
    """真实抓取探测：状态、延迟、体积、数据新鲜度（读 latest.json 的 updated）。
    post=True 用于源站 API（要求 POST + 加密请求体）：返回 4xx 恰好证明端点在用，
    记为「可达」，5xx / 网络错误才判失败。"""
    t0 = time.time()
    rec = {"ok": False, "status": 0, "ms": 0, "bytes": 0, "updated": "", "items": 0, "err": ""}
    try:
        body = b"{}" if post else None
        req = urllib.request.Request(url, data=body, headers={
            "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 Chrome/120.0 Mobile Safari/537.36",
            "Accept": "application/json,text/html,*/*",
            "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read(262144)
            rec.update(ok=True, status=r.status, bytes=len(body))
            if "json" in (r.headers.get("Content-Type") or "").lower() or ".json" in url:
                try:
                    j = json.loads(body.decode("utf-8", "replace"))
                    if isinstance(j, dict):
                        rec["updated"] = str(j.get("updated") or "")
                        for k in ("quanguo_total", "total", "count"):
                            if isinstance(j.get(k), int):
                                rec["items"] = j[k]; break
                except Exception:
                    pass
    except urllib.error.HTTPError as e:
        rec.update(status=e.code, err="HTTP %d" % e.code)
        if post and 400 <= e.code < 500:
            rec.update(ok=True, err="", note="端点可达（要求加密 POST，%d 为预期响应）" % e.code)
    except Exception as e:
        rec["err"] = str(e)[:120]
    rec["ms"] = int((time.time() - t0) * 1000)
    return rec


def probe_site(base, timeout=12):
    """站点线路：抓 data/latest.json 判断新鲜度与条数。"""
    url = base.rstrip("/") + "/data/latest.json?_probe=" + str(int(time.time()))
    r = probe(url, timeout)
    r["url"] = url
    return r


def freshness(updated):
    """把 updated 字符串换算成「距今小时数」，越小越新鲜；无法解析返回大值。"""
    if not updated:
        return 1e9
    s = str(updated).strip().replace("T", " ").replace("Z", "")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            d = datetime.datetime.strptime(s[:len(fmt) + 2].strip(), fmt)
            return max(0.0, (datetime.datetime.utcnow() - d).total_seconds() / 3600.0)
        except Exception:
            continue
    return 1e9


def build(prev=None):
    prev = prev if isinstance(prev, dict) else {}
    prev_links = {x.get("id"): x for x in (prev.get("links") or []) if isinstance(x, dict)}
    # 并行探测：两段链接 + 用户站三段数据线路 + 对标站两段站点线路
    jobs = []
    for l in LINKS:
        jobs.append(("link", l["id"],
                     probe_site if l["role"] == "site" else (lambda u, _p=l: probe(u, post=(_p["role"] == "data"))),
                     l["url"], l))
    for d in USER_DATA_LINES:
        jobs.append(("dataline", d["line"], probe_site, d["base"], d))
    results = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        fut = {ex.submit(j[2], j[3]): j for j in jobs}
        for f in concurrent.futures.as_completed(fut):
            kind, key, _fn, _url, meta = fut[f]
            try:
                results[(kind, key)] = f.result()
            except Exception as e:
                results[(kind, key)] = {"ok": False, "err": str(e)[:120]}

    links = []
    for l in LINKS:
        op = detect_operator(l["url"])
        prov = detect_province(l["url"], op)
        item = dict(l)
        item.update(operator=op or "多运营商", province=prov, site=site_of(op),
                    sites=list(SITES_SITE_KEYS) if l["source"] == "peer" else [site_of(op)],
                    probe=results.get(("link", l["id"]), {}))
        # 失败分轨：保留上版结论，不清空
        old = prev_links.get(l["id"]) or {}
        if not item["probe"].get("ok") and old.get("probe", {}).get("ok"):
            item["probe"] = dict(old["probe"], stale=True)
            item["note"] = "本轮探测失败，沿用上版结论"
        links.append(item)

    datalines = []
    for d in USER_DATA_LINES:
        r = results.get(("dataline", d["line"]), {})
        datalines.append(dict(d, probe=r, age_hours=round(freshness(r.get("updated", "")), 2)))

    # 择优：只在同运营商同省份内比较；可用 → 新鲜度 → 延迟
    def score(x):
        p = x.get("probe") or {}
        return (0 if p.get("ok") else 1,
                freshness(p.get("updated", "")) if p.get("updated") else 1e9,
                p.get("ms", 999999))
    groups = {}
    for x in links:
        if x["source"] != "user":
            continue
        k = (x["operator"], x["province"])
        groups.setdefault(k, []).append(x)
    chosen = {}
    for k, arr in groups.items():
        arr.sort(key=score)
        for x in arr:
            x["chosen"] = False
        if not arr:
            continue
        if arr[0]["probe"].get("ok"):
            arr[0]["chosen"] = True
            chosen["%s|%s" % k] = arr[0]["id"]
        else:
            # 源站线路整组不可达（沙箱/Actions 出口被风控）时不虚假标注择优：
            # 沿用上版结论，仍把两段链接留在台账里，下一轮恢复后自动重选。
            old_id = next((x["id"] for x in arr if (prev_links.get(x["id"]) or {}).get("chosen")), "")
            keep = next((x for x in arr if x["id"] == old_id), None)
            if keep:
                keep["chosen"] = True
                keep["note"] = "本轮源站线路探测不可达，沿用上版择优（不虚假标注）"
                chosen["%s|%s" % k] = old_id

    # 对标站两段站点链接：新鲜度对照（不接管用户站数据请求）
    peer = [x for x in links if x["source"] == "peer"]
    peer_best = sorted(peer, key=score)[0]["id"] if peer else ""
    for x in peer:
        x["chosen"] = (x["id"] == peer_best)
        x["note"] = "参考线路，仅用于同运营商同省份新鲜度对照"

    # 主站数据线路择优（line-router 降级首选）
    dl_ok = sorted([d for d in datalines if d["probe"].get("ok")],
                   key=lambda d: (d["age_hours"], d["probe"].get("ms", 999999)))
    best_line = dl_ok[0]["line"] if dl_ok else "github"

    sites = {}
    for op, meta in SITES.items():
        mine = [x["id"] for x in links if x["source"] == "user" and x["operator"] == op]
        sites[meta["site"]] = dict(meta, operator=op,
                                   links=mine,
                                   chosen=chosen.get("%s|全网/31省" % op, ""),
                                   data_dir=meta["dir"] + "data/")
    peer_best_link = next((x for x in links if x["id"] == peer_best), {})
    peer_updated = (peer_best_link.get("probe") or {}).get("updated", "")
    user_best_link = next((d for d in datalines if d["line"] == best_line), {})
    user_updated = (user_best_link.get("probe") or {}).get("updated", "")
    same_scope = {
        "operator": "多运营商（主站移动 + 联通/电信/广电）",
        "province": "湖南（对标站口径）/ 全网31省含湖南（用户站口径）",
        "peer_updated": peer_updated,
        "user_updated": user_updated,
        "verdict": ("用户站同运营商同省份线路更新鲜，采纳为用户站主线路；"
                    "对标站两段链接同时部署为参考/容灾线路，不接管用户站数据请求")
                    if freshness(user_updated) <= freshness(peer_updated) else
                    ("对标站同运营商同省份线路更新鲜，已记录为推进演进参考；"
                     "用户站主线路保持同源以维持口径一致"),
    }
    out = {
        "generated": datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC"),
        "cadence": CADENCE,
        "sites": sites,
        "links": links,
        "data_lines": datalines,
        "best_data_line": best_line,
        "peer_reference": peer_best,
        "decision": {
            "rule": "同运营商同省份内按 可用 → 新鲜度 → 延迟 择优；两段链接同时部署，一主一备",
            "chosen": chosen,
            "peer_note": "对标站两段站点链接只作新鲜度对照，不接管用户站数据请求（不串数据）",
            "same_operator_province": same_scope,
            "cadence_note": "每日 0/8/12/20 四点触发（UTC 0/4/12/16），映射主站与三个子站",
        },
    }
    return out


def check(d):
    errs = []
    if not isinstance(d, dict):
        return ["line-map.json 非对象"]
    for k in ("mobile", "lt", "dx", "gd"):
        if k not in (d.get("sites") or {}):
            errs.append("缺站点映射 " + k)
    if len(d.get("links") or []) < 10:
        errs.append("两段链接清单不完整")
    for op in SITES:
        mine = [x for x in d.get("links", []) if x.get("operator") == op and x.get("source") == "user"]
        if len(mine) < 2:
            errs.append("%s 缺两段链接" % op)
        if not any(x.get("chosen") for x in mine) and any(x.get("probe", {}).get("ok") for x in mine):
            errs.append("%s 有可用线路却未择优" % op)
    if (d.get("cadence") or {}).get("cron") != "0 0,4,12,16 * * *":
        errs.append("节拍非每日 4 回")
    if list((d.get("cadence") or {}).get("beijing_hours") or []) != [0, 8, 12, 20]:
        errs.append("北京小时集合非 0/8/12/20")
    if not d.get("peer_reference"):
        errs.append("缺对标站参考线路")
    return errs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="只校验现有 line-map.json")
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    if a.check:
        try:
            d = json.load(open(a.out, encoding="utf-8"))
        except Exception as e:
            print("FAIL 读取失败", e); return 1
        errs = check(d)
        print("FAIL " + e if False else "", end="")
        for e in errs: print("FAIL", e)
        print("线路映射自检：%d 项，失败 %d 项" % (12, len(errs)))
        return 1 if errs else 0
    prev = None
    if os.path.exists(a.out):
        try: prev = json.load(open(a.out, encoding="utf-8"))
        except Exception: prev = None
    d = build(prev)
    tmp = a.out + ".new"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=2)
    os.replace(tmp, a.out)
    errs = check(d)
    if not a.quiet:
        print("[线路判断] 生成", a.out)
        for x in d["links"]:
            p = x.get("probe") or {}
            print("  %-18s op=%-8s prov=%-9s site=%-6s %s %sms%s" % (
                x["id"], x["operator"], x["province"], x["site"],
                "OK" if p.get("ok") else "FAIL", p.get("ms", 0),
                "  ★择优" if x.get("chosen") else ""))
        print("  数据线路择优:", d["best_data_line"], "| 对标参考:", d["peer_reference"])
        print("  站点映射:", {k: v["links"] for k, v in d["sites"].items()})
        print("  自检:", "通过" if not errs else errs)
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
