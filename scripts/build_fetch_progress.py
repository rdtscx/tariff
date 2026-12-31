#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成四站抓取进度快照 data/fetch_progress.json（__V29_REAL_PROGRESS）。

百分比只允许来自真实数据，绝不按已过时间、历史平均耗时或随机数估算：
  1) 分省分散抓取链路：当前节拍窗口内「分省抓取 · <运营商>」真实完成的
     工作流数 / 该运营商分省板块总数；
  2) 整站全量抓取链路（主力）：抓取管线每真实完成一个板块即通过
     pipelines/fetch_progress_reporter.py 上报 progress/<site>.json，
     且 run_id 必须与当前运行一致，取 done / total；
  3) 主工作流已 completed：该轮真实结束，100%；
  4) 运行中但尚无匹配真实上报：pct 为 null，前端显示「采集中」，不画假百分比。

各站「HH:MM:SS 完成抓取」取自 data/fetch_status.json 的 done_hms
（与弹窗当日累计口径完全一致），缺则回退 <site>/data/latest.json。

由 ops-heartbeat.yml 常驻循环调用；内容无实质变化或距上次生成不足 60 秒
时不提交，避免高频写文件拖慢 Pages 部署。

用法：
  GITHUB_TOKEN=... python3 scripts/build_fetch_progress.py
"""
import argparse
import base64
import datetime
import glob
import json
import os
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SITES = [
    ("mobile", "移动", "mobile-build.yml", "data/latest.json"),
    ("unicom", "联通", "unicom-build.yml", "lt/data/latest.json"),
    ("telecom", "电信", "telecom-build.yml", "dx/data/latest.json"),
    ("gb", "广电", "gb-build.yml", "gd/data/latest.json"),
]
SLOT = 14400  # 4 小时节拍窗口
MIN_INTERVAL = 60
ACTIVE = ("in_progress", "queued", "waiting")
REAL_POLICY = "real-data-only"


def api_get(url, token, accept="application/vnd.github+json"):
    req = urllib.request.Request(url, headers={
        "Authorization": "Bearer " + token,
        "Accept": accept,
        "User-Agent": "fetch-progress",
    })
    with urllib.request.urlopen(req, timeout=40) as r:
        return json.loads(r.read().decode("utf-8"))


def api_put_json(path, obj, token, repo):
    url = "https://api.github.com/repos/%s/contents/%s" % (repo, path)
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    for attempt in range(6):
        sha = None
        try:
            cur = api_get(url + "?ref=main", token)
            sha = cur.get("sha")
            if cur.get("encoding") == "base64":
                old = json.loads(base64.b64decode(cur["content"]).decode("utf-8"))
                if strip_time(old) == strip_time(obj):
                    print("[progress] 内容未变化，跳过提交")
                    return False
        except Exception as e:
            if "404" not in str(e):
                print("[warn] 读取旧文件失败: %s" % e)
        payload = {
            "message": "chore(status): 更新四站真实抓取进度",
            "content": base64.b64encode(body.encode("utf-8")).decode("ascii"),
            "branch": "main",
        }
        if sha:
            payload["sha"] = sha
        req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                     method="PUT", headers={
                                         "Authorization": "Bearer " + token,
                                         "Accept": "application/vnd.github+json",
                                         "Content-Type": "application/json",
                                         "User-Agent": "fetch-progress",
                                     })
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                r.read()
            return True
        except Exception as e:
            if "409" not in str(e) or attempt == 5:
                raise
            print("[warn] 409 写入冲突，重试 (%d/6)" % (attempt + 1))
            time.sleep(1 + attempt)
    return False


def strip_time(obj):
    if not isinstance(obj, dict):
        return obj
    return {k: v for k, v in obj.items() if k != "generated_at"}


def epoch(text):
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ",
                "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.datetime.strptime(str(text or "").strip(), fmt)
            return dt.replace(tzinfo=datetime.timezone.utc).timestamp()
        except ValueError:
            continue
    return None


def bj_hms(t):
    if t is None:
        return ""
    if t > time.time() + 600:
        t -= 8 * 3600
    return datetime.datetime.fromtimestamp(
        t + 8 * 3600, datetime.timezone.utc).strftime("%H:%M:%S")


def done_hms_of(key, prefix, now_utc, status_map):
    """完成时刻取自已归一化的 fetch_status.json，与弹窗口径一致。"""
    h = (status_map.get(key) or {}).get("done_hms") or ""
    if isinstance(h, str) and len(h) == 8:
        return h
    try:
        latest = json.load(open(os.path.join(ROOT, prefix), encoding="utf-8"))
    except Exception:
        return ""
    return bj_hms(epoch(latest.get("updated")))


def status_done_hms_map(local=False, repo="rdtscx/tariff", token=""):
    """读取 data/fetch_status.json 中各站真实完成时刻。"""
    try:
        if local:
            d = json.load(open(os.path.join(ROOT, "data/fetch_status.json"), encoding="utf-8"))
        else:
            cur = api_get("https://api.github.com/repos/%s/contents/data/fetch_status.json?ref=main"
                          % repo, token)
            d = json.loads(base64.b64decode(cur["content"]).decode("utf-8"))
        return {x["key"]: x for x in (d.get("sites") or []) if isinstance(x, dict)}
    except Exception as e:
        print("[warn] 读取 fetch_status.json 失败: %s" % e)
        return {}


def real_report_of(site, local=False, repo="rdtscx/tariff", token=""):
    """读取抓取管线真实上报的 progress/<site>.json；读不到返回 None。"""
    path = "progress/%s.json" % site
    try:
        if local:
            p = os.path.join(ROOT, path)
            if not os.path.exists(p):
                return None
            return json.load(open(p, encoding="utf-8"))
        cur = api_get("https://api.github.com/repos/%s/contents/%s?ref=main" % (repo, path), token)
        if cur.get("encoding") != "base64":
            return None
        return json.loads(base64.b64decode(cur["content"]).decode("utf-8"))
    except Exception:
        return None


def total_of(key):
    return len(glob.glob(os.path.join(ROOT, ".github", "workflows", "prov-%s-*.yml" % key)))


def collect_prov_runs(repo, token, since_epoch):
    """检测分省任务是否在运行；活跃时返回每个 workflow 的最新一次运行。

    __V31_PROGRESS_FIX：此前固定只扫全仓最近 2 页（200 条）runs，而仓库每
    2 小时有大量部署/心跳/核验运行，200 条窗口常被迅速挤满，导致分省任务
    被漏检；改为按本轮节拍起点 created=>= 精确过滤并翻页，直到取完窗口内
    全部运行，同时兼容分省链路恢复调度后的实时进度检测。
    """
    since_iso = datetime.datetime.fromtimestamp(
        since_epoch, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    best = {}
    for page in range(1, 9):
        url = "https://api.github.com/repos/%s/actions/runs?per_page=100&page=%d&created=>=%s" % (
            repo, page, since_iso)
        try:
            j = api_get(url, token)
        except Exception as e:
            print("[warn] 拉取 runs 第 %d 页失败: %s" % (page, e))
            break
        runs = j.get("workflow_runs") or []
        for r in runs:
            name = str(r.get("name") or "")
            if not name.startswith("分省抓取 · "):
                continue
            created = epoch(r.get("created_at"))
            if created is None or created < since_epoch:
                continue
            wid = r.get("workflow_id")
            prev = best.get(wid)
            if prev is None or int(r.get("id") or 0) > int(prev.get("id") or 0):
                best[wid] = r
        if len(runs) < 100:
            break
        oldest = epoch(runs[-1].get("created_at"))
        if oldest is not None and oldest < since_epoch:
            break
    return list(best.values())


def main_wf_latest(repo, token, wf):
    url = "https://api.github.com/repos/%s/actions/workflows/%s/runs?per_page=5" % (repo, wf)
    try:
        runs = api_get(url, token).get("workflow_runs") or []
        return runs[0] if runs else None
    except Exception as e:
        print("[warn] 读取 %s 失败: %s" % (wf, e))
        return None


def compute_site(key, label, latest, prov_runs,
                 local, repo, token, done_hms, status_map):
    """只使用真实数据计算单站进度；不得出现任何时间/比例估算。"""
    prov_done = prov_active = 0
    for r in prov_runs:
        name = str(r.get("name") or "")
        if (" · %s " % label) not in name and (" · %s（" % label) not in name:
            continue
        if r.get("status") == "completed":
            prov_done += 1
        elif r.get("status") in ACTIVE:
            prov_active += 1
    prov_total = total_of(key) or 32
    main_active = bool(latest and latest.get("status") in ACTIVE)

    if prov_active or (prov_done > 0 and not main_active):
        done = min(prov_done, prov_total)
        return {
            "state": "running" if prov_active else "done",
            "pct": round(done * 100 / prov_total),
            "done": done,
            "total": prov_total,
            "source": "prov",
            "run_id": "",
            "done_hms": done_hms,
        }, "prov"

    # __V31_PROGRESS_FIX：运行中优先采纳 run_id 与当前运行一致的真实板块上报；
    # 从前的顺序先判 not main_active，导致整站抓取在编排层短暂 completed 时
    # 丢掉仍在写入的逐板块上报，进度条提前跳成 100% 静止。
    report = real_report_of(key, local=local, repo=repo, token=token)
    run_id = str((latest or {}).get("id") or "")
    if (report and str(report.get("run_id") or "") == run_id
            and report.get("total") and isinstance(report.get("done"), int)):
        done = max(0, min(int(report["done"]), int(report["total"])))
        total = int(report["total"])
        return {
            "state": "running",
            "pct": round(done * 100 / total),
            "done": done,
            "total": total,
            "source": "report",
            "run_id": run_id,
            "done_hms": done_hms,
        }, "report"

    if not main_active:
        # 主工作流真实结束（completed），100% 为真实完成而非估算
        return {
            "state": "done",
            "pct": 100,
            "done": prov_total,
            "total": prov_total,
            "source": "workflow",
            "run_id": str((latest or {}).get("id") or ""),
            "done_hms": done_hms,
        }, "workflow"

    # 无匹配真实数据 → 不给百分比，前端显示「采集中」
    return {
        "state": "running",
        "pct": None,
        "done": None,
        "total": None,
        "source": "unknown",
        "run_id": run_id,
        "done_hms": done_hms,
    }, "unknown"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--token", default=os.getenv("GITHUB_TOKEN") or "")
    ap.add_argument("--repo", default=os.getenv("GITHUB_REPOSITORY") or "rdtscx/tariff")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--local", action="store_true", help="只写本地文件，不提交到仓库")
    args = ap.parse_args()
    if not args.token and not args.local:
        print("缺少 GITHUB_TOKEN", file=sys.stderr)
        return 2

    now = time.time()
    repo = args.repo
    path = "data/fetch_progress.json"
    if not args.force and not args.local:
        try:
            cur = api_get("https://api.github.com/repos/%s/contents/%s?ref=main" % (repo, path),
                          args.token)
            old = json.loads(base64.b64decode(cur["content"]).decode("utf-8"))
            # generated_at 是北京时间朴素串，epoch() 按 UTC 解析会偏未来 8 小时，
            # 导致 now - t 恒为负、节流永远命中、进度文件永久冻结；此处回拨 8 小时。
            t = epoch(old.get("generated_at"))
            if t is not None:
                t -= 8 * 3600
            if t is not None and now - t < MIN_INTERVAL and strip_time(old).get("sites"):
                print("[progress] 距上次生成不足 %d 秒，跳过" % MIN_INTERVAL)
                return 0
        except Exception:
            pass

    slot_start = int(now // SLOT) * SLOT
    prov_runs = (collect_prov_runs(repo, args.token, slot_start) if not args.local else [])
    status_map = status_done_hms_map(local=args.local, repo=repo, token=args.token)

    sites = {}
    sources = {}
    for key, label, wf, latest_path in SITES:
        latest = (main_wf_latest(repo, args.token, wf) if not args.local else None)
        done_hms = done_hms_of(key, latest_path, now, status_map)
        info, src = compute_site(key, label, latest, prov_runs,
                                 args.local, repo, args.token, done_hms, status_map)
        sites[key] = info
        sources[key] = src

    bj = datetime.datetime.fromtimestamp(now + 8 * 3600, datetime.timezone.utc)
    payload = {
        "__V29_REAL_PROGRESS": True,
        "policy": REAL_POLICY,
        "generated_at": bj.strftime("%Y-%m-%d %H:%M:%S"),
        "slot": datetime.datetime.fromtimestamp(
            slot_start + 8 * 3600, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "sites": sites,
    }
    print(json.dumps(payload, ensure_ascii=False))
    if args.local:
        out = os.path.join(ROOT, path)
        tmp = out + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1)
        os.replace(tmp, out)
    else:
        api_put_json(path, payload, args.token, repo)
    return 0


if __name__ == "__main__":
    sys.exit(main())
