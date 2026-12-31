#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V32 繁重板块「自动分工」台账与编排表生成器。

背景：四站启动脚本原先在分省链路正常时直接跳过，繁重板块（实测 10~35 分钟）
仍按 0~32 分钟错峰排队，且 1200s 预算经常截断。本生成器把四站点加速仓最近
若干轮真实运行耗时汇总为分工表，供：
  1) 四站启动脚本在 2 小时节拍整点即刻按 lane 并行派发繁重板块（boost=true）；
  2) gen_prov_workflows.py 将繁重板块的自动 cron 从加速仓移交四站启动脚本，
     保留 workflow_dispatch 手动兜底，避免同轮重复抓取。

用法:
  python3 scripts/heavy_scope_planner.py --refresh --write   # API 采集 + 写分工表
  python3 scripts/heavy_scope_planner.py --write             # 仅用现有台账生成分工表
  python3 scripts/heavy_scope_planner.py --check             # 校验分工表一致性
"""
import argparse
import collections
import datetime
import json
import os
import sys
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AR = os.path.join(ROOT, ".github", "autorecover")
DURATIONS = os.path.join(AR, "prov-durations.json")
SOURCES = os.path.join(AR, "prov-sources.json")
PLAN = os.path.join(AR, "heavy-scopes.json")
API = "https://api.github.com"

TOKEN = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or ""
SITES = ("mobile", "unicom", "telecom", "gb")
DEFAULT_THRESHOLD = 600.0     # 秒：站点内平均耗时超过 10 分钟即视为繁重
DEFAULT_MAX_PER_SITE = 8      # 每站最多移交 8 个繁重板块给编排器
DEFAULT_LANES = 4             # 并行工作组数（与错峰密度一致，防上游拥堵）
SPIKE_SECONDS = 1500.0        # 单轮峰值超过 25 分钟的强制纳入繁重


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
        f.write("\n")


def api_call(path, token=TOKEN):
    req = urllib.request.Request(API + path, headers={
        "Authorization": "Bearer " + token,
        "Accept": "application/vnd.github+json",
        "User-Agent": "tariff-heavy-planner",
    })
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def iso(s):
    return datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")


def collect_recent(repo, rounds=4, token=TOKEN):
    """采集加速仓最近 rounds 轮每个 prov-<site>-<scope> 工作流真实耗时。

    返回 {scope: {"samples": [...], "avg_seconds": float, "max_seconds": float}}。
    """
    d = api_call("/repos/%s/actions/runs?per_page=100" % repo, token)
    runs = d.get("workflow_runs") or []
    # 按 UTC 2 小时桶分组，取最近 rounds 个完整轮次
    buckets = collections.defaultdict(list)
    for r in runs:
        if not (r.get("run_started_at") and r.get("updated_at") and r.get("created_at")):
            continue
        if r.get("conclusion") != "success":
            continue
        name = r.get("name") or ""
        if not name.startswith("分省抓取 · "):
            continue
        bucket = int(iso(r["created_at"]).timestamp()) // 14400
        buckets[bucket].append(r)
    recent = sorted(buckets, reverse=True)[:rounds]
    acc = collections.defaultdict(list)
    for b in recent:
        for r in buckets[b]:
            sec = (iso(r["updated_at"]) - iso(r["run_started_at"])).total_seconds()
            if sec <= 0:
                continue
            name = r["name"]
            if "（" in name and "）" in name:
                scope = name.rsplit("（", 1)[1].rsplit("）", 1)[0]
                acc[scope].append(round(sec, 1))
    out = {}
    for scope, samples in acc.items():
        out[scope] = {
            "samples": len(samples),
            "avg_seconds": round(sum(samples) / len(samples), 1),
            "max_seconds": round(max(samples), 1),
        }
    return out, len(recent)


def refresh_durations(rounds=4, token=TOKEN):
    """刷新 .github/autorecover/prov-durations.json，保持既有字段兼容。"""
    cfg = load_json(SOURCES, {}) or {}
    site_repos = cfg.get("sites") or {}
    old = load_json(DURATIONS, {}) or {}
    old_led = old.get("ledger") or {}
    ledger = {}
    seen_rounds = []
    for site in SITES:
        repo = site_repos.get(site)
        if not repo:
            continue
        stats, n = collect_recent(repo, rounds=rounds, token=token)
        seen_rounds.append(n)
        for scope, v in stats.items():
            k = "%s-%s" % (site, scope)
            prev = old_led.get(k) or {}
            ledger[k] = {
                "site": site,
                "scope": scope,
                "samples": v["samples"],
                "avg_seconds": v["avg_seconds"],
                "max_seconds": v["max_seconds"],
                "prev_avg_seconds": prev.get("avg_seconds"),
            }
    out = {
        "note": "四站加速仓最近若干轮真实运行耗时；耗时越长越先启动，并由四站启动脚本自动分工提前派发。",
        "generated_at": utc_now(),
        "rounds": rounds,
        "unit": "seconds",
        "metric": "GitHub Actions run_started_at -> updated_at（job 运行时长）",
        "ledger": ledger,
    }
    save_json(DURATIONS, out)
    return out


def load_minute_map():
    """读取现有加速仓 prov-*.yml 的错峰分钟，作为分工表 minute 字段参考。"""
    wf_dir = os.path.join(ROOT, ".github", "workflows")
    out = {}
    for site in SITES:
        for fn in os.listdir(wf_dir):
            if not fn.startswith("prov-%s-" % site) or not fn.endswith(".yml"):
                continue
            scope = fn[len("prov-%s-" % site):-4]
            try:
                txt = open(os.path.join(wf_dir, fn), encoding="utf-8").read()
                for line in txt.splitlines():
                    if "- cron:" in line and "*/2" in line:
                        out["%s-%s" % (site, scope)] = int(line.split('"')[1].split()[0])
                        break
            except Exception:
                pass
    return out


def plan(durations=None, threshold=DEFAULT_THRESHOLD, max_per_site=DEFAULT_MAX_PER_SITE,
         lanes=DEFAULT_LANES):
    """按站点生成繁重分工表，lane 按耗时贪心均衡分配。"""
    durations = durations if durations is not None else (load_json(DURATIONS, {}) or {})
    led = durations.get("ledger") or durations
    cfg = load_json(SOURCES, {}) or {}
    site_repos = cfg.get("sites") or {}
    minutes = load_minute_map()
    by_site = collections.defaultdict(list)
    for k, v in led.items():
        if not isinstance(v, dict) or "avg_seconds" not in v:
            continue
        site, scope = v.get("site"), v.get("scope")
        if site not in SITES or not scope:
            continue
        by_site[site].append({
            "scope": scope,
            "avg_seconds": float(v["avg_seconds"]),
            "max_seconds": float(v.get("max_seconds") or v["avg_seconds"]),
            "minute": minutes.get(k, 0),
        })

    sites_out = {}
    for site in SITES:
        items = sorted(by_site[site], key=lambda x: (-x["avg_seconds"], x["scope"]))
        if not items:
            sites_out[site] = {"repo": site_repos.get(site, ""), "heavy": [], "lanes": []}
            continue
        # 站点内 P60 与绝对阈值取较小者作为动态基线：耗时分布整体抬升时自动跟进，
        # 又不会把明显轻的板块纳入；再叠加峰值护栏与每站上限。
        p60 = items[int(len(items) * 0.4)]["avg_seconds"]
        cut = min(threshold, max(300.0, p60))
        selected = [x for x in items if x["avg_seconds"] >= cut or x["max_seconds"] >= SPIKE_SECONDS]
        if len(selected) > max_per_site:
            selected = selected[:max_per_site]
        # lane 贪心均衡：按耗时降序放入当前累计耗时最小的 lane
        lane_cost = [0.0] * lanes
        lane_items = [[] for _ in range(lanes)]
        for x in selected:
            li = min(range(lanes), key=lambda i: lane_cost[i])
            x = dict(x, lane=li, boost=True)
            lane_items[li].append(x)
            lane_cost[li] += x["avg_seconds"]
        heavy = sorted([x for row in lane_items for x in row],
                       key=lambda x: (x["lane"], -x["avg_seconds"]))
        sites_out[site] = {
            "repo": site_repos.get(site, ""),
            "threshold_seconds": round(cut, 1),
            "heavy": heavy,
            "lanes": [[x["scope"] for x in row] for row in lane_items],
            "lane_cost_seconds": [round(c, 1) for c in lane_cost],
        }

    return {
        "version": "v32",
        "generated_at": utc_now(),
        "policy": {
            "threshold_seconds": threshold,
            "max_per_site": max_per_site,
            "lanes": lanes,
            "spike_seconds": SPIKE_SECONDS,
            "cron_shift": "繁重板块自动 cron 由四站启动脚本在整点派发，加速仓保留手动兜底",
        },
        "sites": sites_out,
    }


def check(plan_obj):
    errs = []
    if plan_obj.get("version") != "v32":
        errs.append("分工表版本应为 v32")
    for site in SITES:
        s = (plan_obj.get("sites") or {}).get(site) or {}
        heavy = s.get("heavy") or []
        scopes = [x["scope"] for x in heavy]
        if len(scopes) != len(set(scopes)):
            errs.append("%s 繁重清单存在重复板块" % site)
        if len(heavy) > DEFAULT_MAX_PER_SITE:
            errs.append("%s 繁重板块 %d 超过上限 %d" % (site, len(heavy), DEFAULT_MAX_PER_SITE))
        for x in heavy:
            if x.get("boost") is not True:
                errs.append("%s-%s 缺 boost=true" % (site, x["scope"]))
        lanes = s.get("lanes") or []
        flat = [sc for row in lanes for sc in row]
        if sorted(flat) != sorted(scopes):
            errs.append("%s lanes 与 heavy 清单不一致" % site)
    return errs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--refresh", action="store_true", help="从四加速仓 API 采集最近耗时")
    ap.add_argument("--write", action="store_true", help="写入分工表")
    ap.add_argument("--check", action="store_true", help="校验分工表")
    ap.add_argument("--rounds", type=int, default=4)
    ap.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    ap.add_argument("--max-per-site", type=int, default=DEFAULT_MAX_PER_SITE)
    ap.add_argument("--lanes", type=int, default=DEFAULT_LANES)
    ap.add_argument("--json", action="store_true", help="仅输出分工表 JSON")
    args = ap.parse_args()

    durations = refresh_durations(args.rounds) if args.refresh else (load_json(DURATIONS, {}) or {})
    obj = plan(durations, args.threshold, args.max_per_site, args.lanes)
    if args.write:
        save_json(PLAN, obj)
    if args.check:
        errs = check(load_json(PLAN, {}) or {})
        if errs:
            for e in errs:
                print("[FAIL]", e)
            return 1
        print("[OK] 繁重分工表校验通过")
    if args.json:
        print(json.dumps(obj, ensure_ascii=False, indent=1))
        return 0
    for site in SITES:
        s = obj["sites"][site]
        print("[%s] 阈值 %.0fs 繁重 %d 个 lane 成本 %s" % (
            site, s.get("threshold_seconds", 0), len(s["heavy"]), s.get("lane_cost_seconds")))
        for li, row in enumerate(s["lanes"]):
            print("   lane%d: %s" % (li, ",".join(row)))
    if args.write:
        print("已写入", PLAN)
    return 0


if __name__ == "__main__":
    sys.exit(main())
