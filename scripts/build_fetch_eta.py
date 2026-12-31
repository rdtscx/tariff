#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""计算主站与三子站「本轮预计成功抓取完成时间」（北京时间，精确到秒）。

严格真实数据，无任何估算/捏造：
  1. 从主仓 git 历史读取四站 <prefix>data/latest.json 在「round fetch」合并提交
     中的 updated 字段；该提交由 scripts/merge_round_commit.py 在等齐本轮全部
     分省产物后一次性写入四站，是每轮成功抓取的唯一真实收尾标记，
     「fetch+build」等过程写入不会冒充成功轮次。
  2. latest.json 的 updated 存在 UTC / 北京时间两种写入口径
     （见 scripts/merge_round_commit.py 与 .github/workflows/fetch-status.yml），
     用提交作者时间（UTC，唯一无歧义）作为锚点，并优先按各站已知口径
     （主站北京时间、三子站 UTC）在 UTC 与 UTC-8 两个候选中消歧，
     归一化成 UTC epoch。
  3. 按 14400 秒（北京时间 0/8/12/20 整点）节拍窗口分组，每轮取该窗口内
     所有真实提交中最大的归一化完成时刻，耗时 = 完成时刻 - 窗口起点，
     仅保留 0 <= 耗时 < 14400 的真实轮次（同窗口过程写入不会低估完成时刻）。

计算口径（14 天累计平均 × 滚动 14 天数据范围）：
  - 基准窗口 BASELINE_DAYS = 14 天，数据范围 DATA_DAYS = 14 天；
  - 每成功抓取一次即依次递进：以该轮「最新时间」done_i 为右端点，
    取 [done_i - 14 天, done_i] 期间所有真实成功轮次的耗时累计平均；
    旧于 14 天的轮次自动滑出，绝不沿用固定起点的陈旧平均；
  - 最近一次递进得到的滚动 14 天累计平均，即该站平均抓取速度；
  - 目标节拍始终锚定「当前 2 小时窗口起点」（如 04:00:00），
    预计完成时间 = 当前窗口起点 + 该站 14 天累计平均耗时；
    当前窗口尚未出现 round fetch 收尾提交前，其过程写入不计入成功轮次，
    一旦本轮真实完成即递进纳入平均。

产物 data/fetch_eta.json 由本脚本提交到 main，供 index.html 抓取状态弹窗读取；
进度条仍完全由 data/fetch_progress.json 的真实进度驱动，本脚本不改动进度。

用法：
  GITHUB_TOKEN=... python3 scripts/build_fetch_eta.py
  python3 scripts/build_fetch_eta.py --local     # 仅写本地文件，不提交
"""
import argparse
import base64
import collections
import datetime
import json
import os
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SITES = [
    ("mobile", "中国移动", "data/latest.json", 8),
    ("unicom", "中国联通", "lt/data/latest.json", 0),
    ("telecom", "中国电信", "dx/data/latest.json", 0),
    ("gb", "中国广电", "gd/data/latest.json", 0),
]
ROUND_MSG_PREFIX = "round fetch "
SLOT = 14400  # 4 小时节拍窗口
BASELINE_DAYS = 14
DATA_DAYS = 14
SCHEMA_VERSION = 3
# 最近若干个窗口每次运行都从真实提交重新核对，避免缓存陈旧
REFRESH_SLOTS = 3
# 单窗口最多检查的候选提交数（按提交时间倒序）
MAX_CANDIDATES = 40
TZ_OFFSET = 8 * 3600
DAY = 86400
POLICY = "real-git-history-only"
OUT_PATH = "data/fetch_eta.json"
API = "https://api.github.com/repos/"


def api_get(url, token, raw=False):
    accept = "application/vnd.github.raw" if raw else "application/vnd.github+json"
    last = None
    for attempt in range(5):
        req = urllib.request.Request(url, headers={
            "Authorization": "Bearer " + token,
            "Accept": accept,
            "User-Agent": "fetch-eta",
        })
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                return r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (403, 429, 500, 502, 503, 504):
                time.sleep(1 + attempt * 2)
                continue
            if e.code == 404:
                return None
            raise
        except Exception as e:
            last = e
            time.sleep(1 + attempt)
    raise last


def api_json(url, token):
    txt = api_get(url, token)
    return json.loads(txt) if txt else None


def put_json(path, obj, token, repo):
    url = API + repo + "/contents/" + path
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    volatile = {"generated_at", "origin_bj", "data_start_bj"}
    norm = lambda o: {k: v for k, v in o.items() if k not in volatile}
    for attempt in range(8):
        sha = None
        try:
            cur = api_json(url + "?ref=main", token)
            sha = cur.get("sha")
            old = json.loads(base64.b64decode(cur["content"]).decode("utf-8")) if cur.get("encoding") == "base64" else None
            if old and norm(old) == norm(obj):
                print("[eta] 内容未变化，跳过提交")
                return False
        except Exception as e:
            if "404" not in str(e):
                print("[warn] 读取旧文件失败: %s" % e)
        payload = {
            "message": "chore(status): 更新四站预计抓取完成时间（14 天滚动累计平均）",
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
                                         "User-Agent": "fetch-eta",
                                     })
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                r.read()
            return True
        except urllib.error.HTTPError as e:
            if e.code == 409 and attempt < 7:
                print("[warn] 409 写入冲突，重试 (%d/8)" % (attempt + 1))
                time.sleep(1 + attempt)
                continue
            raise
    return False


def parse_epoch(text):
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ",
                "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.datetime.strptime(str(text or "").strip(), fmt).replace(
                tzinfo=datetime.timezone.utc).timestamp()
        except ValueError:
            continue
    return None


def utc_str(epoch_s):
    return datetime.datetime.fromtimestamp(epoch_s, datetime.timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def bj_str(epoch_s):
    return datetime.datetime.fromtimestamp(epoch_s + TZ_OFFSET, datetime.timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S")


def hms(epoch_s):
    return bj_str(epoch_s)[-8:]


def normalize_updated(updated, commit_epoch, pref_offset_hours):
    """用各站写入口径与提交时间消除 latest.updated 的 UTC/北京时间双口径歧义。"""
    t = parse_epoch(updated)
    if t is None:
        return None
    pref = t - pref_offset_hours * 3600
    alt = t if pref_offset_hours else t - TZ_OFFSET
    best = min((pref, alt), key=lambda x: abs(x - commit_epoch))
    if abs(best - commit_epoch) > SLOT:
        return None
    return best


def commits_since(repo, path, since_str, token):
    out = []
    for page in range(1, 101):
        url = "%s%s/commits?path=%s&since=%s&per_page=100&page=%d" % (
            API, repo, path, since_str, page)
        batch = api_json(url, token)
        if not isinstance(batch, list) or not batch:
            break
        out.extend(batch)
        if len(batch) < 100:
            break
    return out


def latest_updated(repo, path, sha, token):
    url = "%s%s/contents/%s?ref=%s" % (API, repo, path, sha)
    txt = api_get(url, token, raw=True)
    try:
        return json.loads(txt).get("updated")
    except Exception:
        return None


def load_cache(local):
    p = os.path.join(ROOT, OUT_PATH)
    try:
        if local:
            if not os.path.exists(p):
                return None
            return json.load(open(p, encoding="utf-8"))
        txt = api_get(API + os.getenv("GITHUB_REPOSITORY", "rdtscx/tariff") +
                      "/contents/" + OUT_PATH + "?ref=main",
                      os.getenv("GITHUB_TOKEN", ""), raw=True)
        return json.loads(txt) if txt else None
    except Exception as e:
        print("[warn] 读取已有 ETA 缓存失败，将全量重算: %s" % e)
        return None


def valid_round(r, min_done, max_done):
    try:
        done = int(r.get("done_epoch") or 0)
        slot = int(r.get("slot") or 0)
    except (TypeError, ValueError):
        return False
    return (min_done <= done <= max_done and 0 <= done - slot < SLOT)


def rolling_avg(rounds, hi):
    """以 hi 为「最新时间」，取 [hi - 14 天, hi] 内所有成功轮次的累计平均耗时。"""
    lo = hi - DATA_DAYS * DAY
    window = [r["duration_s"] for r in rounds if lo <= r["done_epoch"] <= hi]
    if not window:
        return None, lo, 0
    return int(round(sum(window) / len(window))), lo, len(window)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--token", default=os.getenv("GITHUB_TOKEN") or "")
    ap.add_argument("--repo", default=os.getenv("GITHUB_REPOSITORY") or "rdtscx/tariff")
    ap.add_argument("--local", action="store_true")
    args = ap.parse_args()
    if not args.token and not args.local:
        print("缺少 GITHUB_TOKEN", file=sys.stderr)
        return 2

    now = time.time()
    data_start = now - DATA_DAYS * DAY
    origin = now - BASELINE_DAYS * DAY
    cur_slot = int(now // SLOT) * SLOT
    # 提交查询起点提前一个窗口，防止完成时刻落在 14 天前对应时刻附近却被 since 截掉
    scan_start = int(data_start // SLOT) * SLOT - SLOT
    cache = load_cache(args.local) or {}
    cached_rounds = cache.get("rounds") or {}
    cache_ok = (cache.get("schema_version") == SCHEMA_VERSION and
                cache.get("data_days") == DATA_DAYS and
                cache.get("baseline_days") == BASELINE_DAYS)
    if not cache_ok:
        cached_rounds = {}
        print("[eta] 缓存版本/口径变更，执行全量重算")
    print("[eta] 14 天累计平均窗口 %s ~ %s；当前节拍 %s" % (
        bj_str(data_start), bj_str(now), bj_str(cur_slot)))

    blob_cache = {}
    sites = {}
    all_rounds = {}
    slot_end = cur_slot + SLOT
    for key, name, path, pref_offset in SITES:
        by_slot = {}
        for r in (cached_rounds.get(key) or []):
            if valid_round(r, data_start - SLOT, now):
                by_slot[int(r["slot"])] = {
                    "slot": int(r["slot"]),
                    "done_epoch": int(r["done_epoch"]),
                    "duration_s": int(r["done_epoch"]) - int(r["slot"]),
                    "commit_sha": r.get("commit_sha", ""),
                    "updated": r.get("updated", ""),
                }

        # 当前窗口一并刷新：一旦 round fetch 收尾提交出现即递进纳入平均
        refresh = {s for s in range(scan_start, cur_slot + 1, SLOT)
                   if s not in by_slot or s >= cur_slot - (REFRESH_SLOTS - 1) * SLOT}

        cs = commits_since(args.repo, path, utc_str(scan_start), args.token)
        cand = collections.defaultdict(list)
        for c in cs:
            msg = (c.get("commit", {}).get("message") or "").lstrip()
            # 只认一轮抓取的唯一真实收尾提交，排除 fetch+build 等过程写入
            if not msg.startswith(ROUND_MSG_PREFIX):
                continue
            sha = c.get("sha") or ""
            ct = parse_epoch(c.get("commit", {}).get("author", {}).get("date"))
            if ct is None:
                continue
            # 提交时间通常与其 updated 同窗口；兼容跨节拍边界情况，
            # 同时把提交归入所在窗口与前一窗口作为候选。
            s = int(ct // SLOT) * SLOT
            for w in (s, s - SLOT):
                if w >= scan_start and w < slot_end:
                    cand[w].append((ct, sha))

        fetched = 0
        for slot in sorted(refresh):
            if not cand.get(slot):
                continue
            best_t = None
            best_sha = ""
            best_updated = ""
            # 同窗口若有多次 round fetch（重试/分块），取最大的真实完成时刻
            for ct, sha in sorted(cand[slot], reverse=True)[:MAX_CANDIDATES]:
                bkey = (sha, path)
                if bkey not in blob_cache:
                    blob_cache[bkey] = latest_updated(args.repo, path, sha, args.token)
                    fetched += 1
                updated = blob_cache[bkey]
                t = normalize_updated(updated, ct, pref_offset)
                if t is None:
                    continue
                if not (slot <= t < slot + SLOT and t <= now):
                    continue
                if best_t is None or t > best_t:
                    best_t, best_sha, best_updated = int(t), sha, updated
            if best_t is not None:
                prev = by_slot.get(slot)
                if prev is None or best_t > prev["done_epoch"]:
                    by_slot[slot] = {
                        "slot": slot,
                        "done_epoch": best_t,
                        "duration_s": best_t - slot,
                        "commit_sha": best_sha,
                        "updated": best_updated,
                    }

        # 按真实完成时刻过滤出 14 天范围内、且不晚于当前时刻的轮次
        rounds = [by_slot[s] for s in sorted(by_slot)
                  if valid_round(by_slot[s], data_start, now)]
        all_rounds[key] = rounds

        # 每成功抓取一次即依次递进：以该轮完成时刻为最新时间，
        # 取该时刻到 14 天前对应时间之间所有轮次的耗时累计平均。
        prog = []
        for r in rounds:
            avg, lo, n = rolling_avg(rounds, r["done_epoch"])
            if avg is None:
                continue
            prog.append({
                "slot_bj": bj_str(r["slot"]),
                "done_bj": bj_str(r["done_epoch"]),
                "duration_s": r["duration_s"],
                "avg_s": avg,
                "window_rounds": n,
                "window_start_bj": bj_str(lo),
            })
        if not prog:
            sites[key] = {"name": name, "eta_hms": "", "eta_bj": "", "target_slot_bj": "",
                          "avg_s": None, "rounds": 0, "progression": []}
            print("[eta] %s 无真实成功轮次，不输出估算值" % key)
            continue
        avg_s = prog[-1]["avg_s"]
        # 始终预估当前窗口（本轮触发）的完成时间；跨过下一个偶数整点后才切换下一轮
        target_slot = cur_slot
        eta_epoch = target_slot + avg_s
        sites[key] = {
            "name": name,
            "eta_hms": hms(eta_epoch),
            "eta_bj": bj_str(eta_epoch),
            "eta_epoch": eta_epoch,
            "target_slot_bj": bj_str(target_slot),
            "avg_s": avg_s,
            "avg_rounds": prog[-1]["window_rounds"],
            "avg_window_start_bj": prog[-1]["window_start_bj"],
            "avg_window_end_bj": prog[-1]["done_bj"],
            "rounds": len(rounds),
            "first_slot_bj": bj_str(rounds[0]["slot"]),
            "last_slot_bj": bj_str(rounds[-1]["slot"]),
            "progression": prog,
        }
        print("[eta] %s commits=%d blobs=%d rounds=%d avg14=%ds (%dm%02ds) target=%s eta=%s" % (
            key, len(cs), fetched, len(rounds), avg_s, avg_s // 60, avg_s % 60,
            bj_str(target_slot), bj_str(eta_epoch)))

    payload = {
        "policy": POLICY,
        "schema_version": SCHEMA_VERSION,
        "generated_at": bj_str(now),
        "timezone": "Asia/Shanghai",
        "baseline_days": BASELINE_DAYS,
        "data_days": DATA_DAYS,
        "slot_seconds": SLOT,
        "origin_bj": bj_str(origin),
        "data_start_bj": bj_str(data_start),
        "sources": [p for _, _, p, _ in SITES],
        "sites": sites,
        "rounds": all_rounds,
    }
    if args.local:
        out = os.path.join(ROOT, OUT_PATH)
        tmp = out + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1)
        os.replace(tmp, out)
        print("[eta] 已写入本地 " + OUT_PATH)
    else:
        changed = put_json(OUT_PATH, payload, args.token, args.repo)
        if changed:
            print("[eta] 已提交 " + OUT_PATH)
    return 0


if __name__ == "__main__":
    sys.exit(main())
