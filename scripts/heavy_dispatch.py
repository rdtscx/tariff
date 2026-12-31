#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V33 四站启动脚本「全站点分省任务整点总编排」派发器。

V32 只派发繁重板块，轻板块仍依赖加速仓 cron；实测 GitHub 高负载时加速仓
schedule 会被延迟/跳过，而四站启动脚本又误用主仓 PROV_OK 判定分省链路，
导致整点无人派发、整站兜底不写变化历史 → 抓取状态已更新但变化历史停在
旧轮次。V33 让启动脚本一次性编排本站点**全部**分省任务：

  * 繁重板块（heavy-scopes.json）：boost=true 派发，分类并发与预算加速；
  * 轻板块：普通派发，不再依赖加速仓可能延迟的 cron；
  * 幂等：以「本 UTC 2 小时桶内该加速仓已有 prov-<site>-*.yml 运行」为准；
  * 失败：缺令牌 / 状态查询失败 / 全部派发失败时返回 2，让启动脚本退回
    整站全量兜底，避免繁重板块已移交 cron 却无人调度导致停更。

用法:
  GH_TOKEN=<TARIFF_CROSS_TOKEN> python3 scripts/heavy_dispatch.py --site mobile
  python3 scripts/heavy_dispatch.py --site gb --dry-run
"""
import argparse
import datetime
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AR = os.path.join(ROOT, ".github", "autorecover")
PLAN = os.path.join(AR, "heavy-scopes.json")
SOURCES = os.path.join(AR, "prov-sources.json")
API = "https://api.github.com"
ROUND_SECONDS = 14400  # 4 小时幂等桶：新节拍 UTC 0/4/12/16，最短间隔 4h
TOKEN = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or ""


def load_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def call(method, path, repo, token, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + "/repos/" + repo + path, data=data, method=method,
                                 headers={"Authorization": "Bearer " + token,
                                          "Accept": "application/vnd.github+json",
                                          "Content-Type": "application/json",
                                          "User-Agent": "tariff-heavy-dispatch"})
    with urllib.request.urlopen(req, timeout=30) as r:
        b = r.read()
        return json.loads(b) if b else {}


def bucket_start():
    return int(time.time()) // ROUND_SECONDS * ROUND_SECONDS


def iso(s):
    return datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=datetime.timezone.utc).timestamp()


def already_running(repo, wf, start, token):
    """本轮 2 小时桶内该工作流是否已有运行（含排队/成功）。"""
    try:
        names = runs_since(repo, start, token)
    except Exception:
        return False
    if names is None:
        return False
    return wf in names


def runs_since(repo, start, token):
    """一次性拉取本轮桶内该仓所有已启动工作流名；查询失败返回 None。"""
    since = datetime.datetime.fromtimestamp(start, datetime.timezone.utc) \
        .strftime("%Y-%m-%dT%H:%M:%SZ")
    q = urllib.parse.quote(">=%s" % since, safe="")
    names = set()
    for page in range(1, 5):
        try:
            d = call("GET", "/actions/runs?created=%s&per_page=100&page=%d" % (q, page),
                     repo, token)
        except Exception as e:
            print("[warn] 查询 %s 本轮运行失败：%s" % (repo, str(e)[:120]))
            return None
        runs = d.get("workflow_runs") or []
        for r in runs:
            # 推送工作流文件时 GitHub 会为每个改动的 .yml 生成一条 event=push
            # 的校验运行；它不是分省抓取，绝不能计入本轮幂等集合，否则
            # 整轮 32~33 个任务会被误判为「已启动」而全部跳过。
            if r.get("event") not in ("schedule", "workflow_dispatch",
                                      "workflow_run", "repository_dispatch"):
                continue
            if r.get("created_at") and iso(r["created_at"]) >= start:
                names.add(os.path.basename(r.get("path") or ""))
        if len(runs) < 100:
            break
    return names


def site_workflows(repo, site, token):
    """该加速仓的全部 prov-<site>-*.yml；查询失败返回 None。"""
    pat = re.compile(r"^prov-%s-[a-z]+\.yml$" % re.escape(site))
    try:
        d = call("GET", "/actions/workflows?per_page=100", repo, token)
    except Exception as e:
        print("[warn] 查询 %s 工作流清单失败：%s" % (repo, str(e)[:120]))
        return None
    out = sorted(os.path.basename(w.get("path") or "")
                 for w in (d.get("workflows") or []) if pat.match(os.path.basename(w.get("path") or "")))
    return out or None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--site", required=True, choices=["mobile", "unicom", "telecom", "gb"])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="忽略本轮已运行去重")
    args = ap.parse_args()

    plan = load_json(PLAN, {}) or {}
    site = (plan.get("sites") or {}).get(args.site) or {}
    heavy = site.get("heavy") or []
    repo = site.get("repo") or (load_json(SOURCES, {}) or {}).get("sites", {}).get(args.site)
    if not heavy or not repo:
        print("[V33 编排] %s 无繁重分工表，跳过" % args.site)
        return 0
    if not TOKEN and not args.dry_run:
        print("[V33 编排] 缺 GH_TOKEN（TARIFF_CROSS_TOKEN），无法跨仓派发，退回整站兜底")
        return 2

    start = bucket_start()
    heavy_names = {"prov-%s-%s.yml" % (args.site, x.get("scope")) for x in heavy}
    heavy_order = {("prov-%s-%s.yml" % (args.site, x.get("scope"))): x for x in heavy}
    avg_of = lambda wf: float((heavy_order.get(wf) or {}).get("avg_seconds") or 0)
    lane_of = lambda wf: (heavy_order.get(wf) or {}).get("lane", "-")
    label = datetime.datetime.fromtimestamp(start, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    if args.dry_run:
        print("[V33 编排] DRY-RUN 站点=%s 加速仓=%s 轮次=%s 繁重 %d 个" % (
            args.site, repo, label, len(heavy_names)))
        for wf in sorted(heavy_names):
            print("[dispatch] lane%s %s -> %s/%s (boost=true)" % (
                lane_of(wf), wf, repo, wf))
        return 0

    have = runs_since(repo, start, TOKEN)
    if have is None:
        print("[V33 编排] 无法获取 %s 本轮运行状态，退回整站兜底" % repo)
        return 2
    want = site_workflows(repo, args.site, TOKEN)
    if not want:
        print("[V33 编排] 无法获取 %s 分省工作流清单，退回整站兜底" % repo)
        return 2
    # 繁重优先（按耗时降序），随后轻板块，保证整点即刻全量起跑
    order = {wf: (0, -avg_of(wf)) for wf in heavy_names}
    want.sort(key=lambda wf: order.get(wf, (1, 0)))
    print("[V33 编排] 站点=%s 加速仓=%s 轮次=%s 繁重 %d / 全部 %d（其中本轮已启动 %d）" % (
        args.site, repo, label, len(heavy_names), len(want),
        sum(1 for wf in want if wf in have)))

    dispatched = skipped = failed = h_new = l_new = 0
    for wf in want:
        is_heavy = wf in heavy_names
        if not args.force and wf in have:
            skipped += 1
            continue
        inputs = {"force": "true"}
        if is_heavy:
            inputs["boost"] = "true"
        try:
            call("POST", "/actions/workflows/%s/dispatches" % wf, repo, TOKEN,
                 {"ref": "main", "inputs": inputs})
            dispatched += 1
            if is_heavy:
                h_new += 1
            else:
                l_new += 1
            print("[dispatch] %s %s -> %s/%s (avg=%.0fs)" % (
                "繁重" if is_heavy else "轻量", "lane%s" % lane_of(wf) if is_heavy else "-",
                repo, wf, avg_of(wf)))
        except urllib.error.HTTPError as e:
            failed += 1
            detail = ""
            try:
                detail = e.read().decode("utf-8", "ignore").strip()[:300]
            except Exception:
                pass
            print("[error] %s 派发失败 HTTP %s %s" % (wf, e.code, detail))
            # 422 说明加速仓工作流本身无效/缺触发器，继续循环毫无意义
            if e.code in (401, 403, 404, 422):
                print("[V33 编排] 触发层不可派发，立即返回 2 走整站兜底")
                return 2
        except Exception as e:
            failed += 1
            print("[error] %s 派发失败 %s" % (wf, str(e)[:120]))
        time.sleep(0.12)

    todo = len(want) - skipped
    print("[V33 编排] 完成：新派发 %d（繁重 %d / 轻量 %d），幂等跳过 %d，失败 %d" % (
        dispatched, h_new, l_new, skipped, failed))
    if todo and failed == todo:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
