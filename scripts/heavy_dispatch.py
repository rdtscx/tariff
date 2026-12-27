#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V32 四站启动脚本「繁重板块自动分工」派发器。

四站启动脚本在 2 小时节拍整点调用本脚本：读取 heavy-scopes.json，
按 lane 把该站点的繁重板块并派发到对应加速仓的 prov-<site>-<scope>.yml，
携带 boost=true（放宽预算/超时、提高分类并发）。

幂等：以「本 UTC 2 小时桶内该工作流已有运行」为依据，同轮重复调用不重复派发；
失败：令牌缺失或全部派发失败时返回 2，让四站启动脚本退回整站全量兜底，
      避免繁重板块 cron 已移交却无人调度导致停更。

用法:
  GH_TOKEN=<TARIFF_CROSS_TOKEN> python3 scripts/heavy_dispatch.py --site mobile
  python3 scripts/heavy_dispatch.py --site gb --dry-run
"""
import argparse
import datetime
import json
import os
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AR = os.path.join(ROOT, ".github", "autorecover")
PLAN = os.path.join(AR, "heavy-scopes.json")
SOURCES = os.path.join(AR, "prov-sources.json")
API = "https://api.github.com"
ROUND_SECONDS = 7200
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
    """本轮 2 小时桶内该板块工作流是否已有运行（含排队/成功）。"""
    try:
        d = call("GET", "/actions/workflows/%s/runs?per_page=10" % wf, repo, token)
    except Exception as e:
        print("[warn] 查询 %s/%s 运行失败：%s" % (repo, wf, str(e)[:120]))
        return False
    for r in (d.get("workflow_runs") or []):
        if r.get("created_at") and iso(r["created_at"]) >= start:
            return True
    return False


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
        print("[V32 分工] %s 无繁重分工表，跳过" % args.site)
        return 0
    if not TOKEN and not args.dry_run:
        print("[V32 分工] 缺 GH_TOKEN（TARIFF_CROSS_TOKEN），无法跨仓派发，退回整站兜底")
        return 2

    start = bucket_start()
    dispatched, skipped, failed = 0, 0, 0
    print("[V32 分工] 站点=%s 加速仓=%s 轮次起点=%s 繁重 %d 个 / %d lane" % (
        args.site, repo, datetime.datetime.fromtimestamp(start, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        len(heavy), len(site.get("lanes") or [])))
    for item in heavy:
        scope = item.get("scope")
        lane = item.get("lane", 0)
        wf = "prov-%s-%s.yml" % (args.site, scope)
        if not args.force and not args.dry_run and already_running(repo, wf, start, TOKEN):
            skipped += 1
            print("[skip] lane%d %s（本轮已有运行）" % (lane, scope))
            continue
        if args.dry_run:
            dispatched += 1
            print("[dispatch] lane%d %s -> %s/%s (boost=true)" % (lane, scope, repo, wf))
            continue
        try:
            call("POST", "/actions/workflows/%s/dispatches" % wf, repo, TOKEN,
                 {"ref": "main", "inputs": {"force": "true", "boost": "true"}})
            dispatched += 1
            print("[dispatch] lane%d %s -> %s/%s (boost=true, avg=%.0fs)" % (
                lane, scope, repo, wf, float(item.get("avg_seconds") or 0)))
        except urllib.error.HTTPError as e:
            failed += 1
            print("[error] lane%d %s 派发失败 HTTP %s" % (lane, scope, e.code))
        except Exception as e:
            failed += 1
            print("[error] lane%d %s 派发失败 %s" % (lane, scope, str(e)[:120]))
        # 轻微节流，避免同一秒 32 次 API 调用触发次级限流
        time.sleep(0.15)

    print("[V32 分工] 完成：新派发 %d，幂等跳过 %d，失败 %d" % (dispatched, skipped, failed))
    if failed == len(heavy) and len(heavy) > 0:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
