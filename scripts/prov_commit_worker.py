#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""分省产物「按抓取轮次」汇聚提交器。

为什么按轮次：
  129 个分省定时任务在 UTC 每 2 小时一个节拍里错峰并行抓取。旧实现逐个
  artifact 下载并立即提交，于是同一轮会出现 129 次提交、十几条变化历史
  （全国一条 + 各省各一条），用户看到的「变化历史」被同一次抓取刷屏。
  现在改为：
    1) 把待汇聚 artifact 按所属 2 小时轮次分组；
    2) 查询该轮启动的 prov-* 工作流运行状态，全部完成前不写仓库（每 8 分钟
       探测一次，跨运行等待；本工作流不长时间占用 runner）；
    3) 全部成功后一次性下载本轮全部产物，调用 merge_round_commit.py 把四站
       数据合并、本轮多条历史合并成一条，只做一次 commit + push；
    4) 保底超时（轮次起点 + ROUND_TIMEOUT 分钟）：仍有省份失败/卡住时跳过
       该省份，用已成功的产物照常映射一次，不让单省拖垮整轮；
    5) 单省份产物损坏/下载失败重试 3 次后跳过（其余省份照常入库）。

用法（GitHub Actions）:
  python3 scripts/prov_commit_worker.py --budget 1500
"""
import argparse
import collections
import datetime
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.request
import urllib.parse
import zipfile

quote = urllib.parse.quote

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
API = "https://api.github.com"
NAME_RE = re.compile(r"^prov-(mobile|unicom|telecom|gb)-([a-z]+)$")
PROV_RUN_RE = re.compile(r"^\.github/workflows/prov-(mobile|unicom|telecom|gb)-[a-z]+\.yml$")
ROUND_SECONDS = 14400  # 4 小时幂等桶（新节拍 UTC 0/4/12/16）
# 100 分钟保底汇总超时（短于 150 分钟节拍窗口，确保汇总后仍在补发窗口内）；超过即保底汇总，跳过仍未成功的省份
ROUND_TIMEOUT = 100 * 60
ACTIVE = ("queued", "in_progress", "waiting", "requested", "pending")

# 四个站点加速仓库：各自定时启动分省管线，只上传 artifact；本汇聚器是唯一
# 跨仓库消费者，把四仓库产物映射回主仓库的四站点。配置缺失即退化为仅主仓库。
SOURCE_CONFIG = os.path.join(ROOT, ".github", "autorecover", "prov-sources.json")


def source_repos():
    """主仓库 + 四个站点加速仓库；读不到配置时只扫主仓库（能力不退步）。"""
    repos = [os.environ.get("GITHUB_REPOSITORY", "rdtscx/tariff")]
    try:
        with open(SOURCE_CONFIG, encoding="utf-8") as f:
            extra = (json.load(f) or {}).get("repos") or []
        for r in extra:
            if isinstance(r, str) and r and r not in repos:
                repos.append(r)
    except Exception:
        pass
    return repos


class StripAuthOnRedirect(urllib.request.HTTPRedirectHandler):
    """/actions/artifacts/<id>/zip 会 302 到 Azure Blob 的 SAS 签名 URL。

    urllib 默认把 Authorization 头也带到新 host，Azure Blob 会报
    「401 Server failed to authenticate the request」，产物永远下不下来。
    重定向到其它 host 时必须剥离 Authorization，只靠 URL 里的签名鉴权。
    """

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None:
            new.headers.pop("Authorization", None)
            new.unredirected_hdrs.pop("Authorization", None)
        return new


OPENER = urllib.request.build_opener(StripAuthOnRedirect())


def api(method, path, binary=False, repo=None):
    repo = repo or os.environ.get("GITHUB_REPOSITORY", "rdtscx/tariff")
    q = urllib.request.Request(API + "/repos/" + repo + path, method=method)
    q.add_header("Authorization", "Bearer " + os.environ.get("GH_TOKEN", os.environ.get("GITHUB_TOKEN", "")))
    q.add_header("Accept", "application/vnd.github+json")
    q.add_header("User-Agent", "tariff-prov-commit-worker")
    for i in range(4):
        try:
            with OPENER.open(q, timeout=120) as r:
                data = r.read()
                return data if binary else (json.loads(data.decode()) if data else {})
        except Exception as e:
            if i == 3:
                raise
            print("[warn] API %s %s 重试 %d: %s" % (method, path, i + 1, str(e)[:120]))
            time.sleep(3 + i * 2)


def pending():
    """全部待汇聚产物（分页拉完；四个加速仓库各自上传，需逐仓库扫描）。"""
    out = []
    for repo in source_repos():
        page = 1
        while page <= 10:
            try:
                arts = api("GET", "/actions/artifacts?per_page=100&page=%d" % page,
                           repo=repo).get("artifacts") or []
            except Exception as e:
                print("[warn] %s 产物清单读取失败，跳过该仓库：%s" % (repo, str(e)[:150]))
                break
            for a in arts:
                if a.get("expired") or not NAME_RE.match(a.get("name") or ""):
                    continue
                out.append({"id": a["id"], "name": a["name"], "repo": repo,
                            "created_at": a.get("created_at") or "",
                            "size": a.get("size_in_bytes") or 0})
            if len(arts) < 100:
                break
            page += 1
    # 老 → 新：同一板块可能残留上一节拍未消费的同名产物，
    # 必须让旧数据先入库，否则旧产物会后写入库把新数据覆盖回去。
    out.sort(key=lambda x: x["id"])
    return out


def iso_epoch(s):
    try:
        return datetime.datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S") \
            .replace(tzinfo=datetime.timezone.utc).timestamp()
    except Exception:
        return 0.0


def artifact_round(a):
    """artifact 上传时间所属 UTC 2 小时桶 == 抓取轮次。

    任务在本轮 0~32 分钟错峰启动、job 上限 35 分钟，最晚 67 分钟上传完成，
    必然落在同一个 2 小时桶内，不会跨轮。
    """
    ep = iso_epoch(a.get("created_at"))
    return int(ep // ROUND_SECONDS) if ep else None


def active_prov_runs(round_start):
    """该轮启动、仍未结束的分省抓取工作流数量。

    用 /actions/runs?created=>=轮次起点 分页拉取，按 workflow path 精确过滤，
    避免把 prov-commit-worker 自身或整站兜底抓取算成分省任务。
    """
    since = datetime.datetime.fromtimestamp(round_start, datetime.timezone.utc) \
        .strftime("%Y-%m-%dT%H:%M:%SZ")
    end = round_start + ROUND_SECONDS
    out = []
    # 四个加速仓库各自定时启动，必须全部查完才能判定「本轮并行任务已收齐」
    for repo in source_repos():
        page = 1
        while page <= 6:
            # created=>= 里的 > 与 = 必须百分号编码，否则 GitHub API 直接 400
            q = quote(">=%s" % since, safe="")
            try:
                d = api("GET", "/actions/runs?created=%s&per_page=100&page=%d" % (q, page),
                        repo=repo)
            except Exception as e:
                # 状态查询失败时宁可多等，也不能把「查不到」当成「全部完成」
                print("[warn] %s 运行状态查询失败：%s" % (repo, str(e)[:150]))
                out.append({"repo": repo, "unknown": True})
                break
            runs = d.get("workflow_runs") or []
            for r in runs:
                if not PROV_RUN_RE.match(r.get("path") or ""):
                    continue
                st = iso_epoch(r.get("run_started_at") or r.get("created_at") or "")
                if not st or not (round_start - 300 <= st < end):
                    continue
                if str(r.get("status")) in ACTIVE:
                    r["repo"] = repo
                    out.append(r)
            if len(runs) < 100:
                break
            page += 1
    return len(out), out


def extract(aid, dest, repo=None):
    blob = api("GET", "/actions/artifacts/%d/zip" % aid, binary=True, repo=repo)
    shutil.rmtree(dest, ignore_errors=True)
    os.makedirs(dest, exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        cands = [n for n in z.namelist() if n.endswith("prov_art.tar.gz")]
        if not cands:
            raise RuntimeError("artifact 内缺 prov_art.tar.gz")
        with tarfile.open(fileobj=io.BytesIO(z.read(cands[0])), mode="r:gz") as t:
            t.extractall(dest)


def drain_round(key, items, deadline, fail_count, retries=3):
    """下载本轮全部产物 → 一次汇总提交 → 清理 artifact。返回 (成功数, 失败数)。

    单省份产物下载失败最多重试 retries 次；仍失败则跳过该省份，其余省份照常
    汇总映射（保底不让单省拖垮整轮）。
    """
    label = datetime.datetime.fromtimestamp(key * ROUND_SECONDS,
                                            datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    dest = "/tmp/prov_round_%d" % key
    shutil.rmtree(dest, ignore_errors=True)
    os.makedirs(dest, exist_ok=True)
    # 同板块可能残留多轮/重试产物（schedule 静默时会堆积）：只保留 id 最大的
    # 最新一份参与映射，旧份在汇总成功后清理，避免一次合并几百份全量历史。
    by_name = {}
    for it in items:
        n = it["name"]
        if n not in by_name or it["id"] > by_name[n]["id"]:
            by_name[n] = it
    chosen = sorted(by_name.values(), key=lambda x: x["id"])
    chosen_ids = {c["id"] for c in chosen}
    drop_dups = [it for it in items if it["id"] not in chosen_ids]
    if drop_dups:
        print("[去重] 同板块旧产物 %d 份，仅映射最新一份" % len(drop_dups))
    items = chosen
    ok, bad, skipped, processed = 0, 0, set(), set()
    for it in items:
        if time.time() >= deadline:
            print("时间预算到点，本轮剩余产物由下次运行继续")
            break
        processed.add(it["id"])
        d = os.path.join(dest, "%s__%d" % (it["name"], it["id"]))
        for k in range(1, retries + 1):
            try:
                extract(it["id"], d, repo=it.get("repo"))
                ok += 1
                break
            except Exception as e:
                print("[warn] %s 产物下载失败（%d/%d）：%s"
                      % (it["name"], k, retries, str(e)[:200]))
                if k < retries:
                    time.sleep(2 + k * 2)
                else:
                    skipped.add(it["id"])
                    bad += 1
                    print("[跳过] %s 重试 %d 次仍失败，本轮跳过该省份并映射其余省份"
                          % (it["name"], retries))
        fail_count[it["id"]] = 0
    if not ok:
        print("[warn] 轮次 %s 无可下载产物，保留 artifact 供下轮重试" % label)
        return 0, bad
    cmd = [sys.executable, "scripts/merge_round_commit.py", "--arts", dest,
           "--round", str(key)]
    r = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
    out = (r.stdout or "") + (r.stderr or "")
    print(out[-3000:])
    if r.returncode:
        print("[warn] 轮次 %s 汇总提交失败，artifact 保留供下轮重试" % label)
        return 0, ok + bad
    # 只清理「已成功下载 / 明确重试失败跳过 / 去重淘汰」的产物；时间预算中断
    # 而尚未尝试的产物必须保留供下轮继续，不可静默丢弃该省份本轮数据。
    for it in items:
        if it["id"] not in processed:
            continue
        if it["id"] in skipped:
            print("[跳过并清理] %s 单省份失败，本轮不映射" % it["name"])
        try:
            api("DELETE", "/actions/artifacts/%d" % it["id"], repo=it.get("repo"))
        except Exception as e:
            print("[warn] 清理 artifact %s 失败：%s" % (it["name"], str(e)[:120]))
    for it in drop_dups:
        try:
            api("DELETE", "/actions/artifacts/%d" % it["id"], repo=it.get("repo"))
        except Exception as e:
            print("[warn] 清理重复产物 %s 失败：%s" % (it["name"], str(e)[:120]))
    shutil.rmtree(dest, ignore_errors=True)
    print("[轮次汇总完成] %s：成功 %d 个省份，跳过 %d 个" % (label, ok, bad))
    return ok, bad


WAIT_STEP = 45


def scan_once(deadline, fail_count):
    """扫描一轮产物；返回 (成功数, 失败数, 是否仍有轮次在等并行任务完成)。"""
    total, failed, waiting = 0, 0, False
    arts = pending()
    if not arts:
        print("当前无待汇聚的分省产物")
        return 0, 0, False
    groups = collections.defaultdict(list)
    for a in arts:
        k = artifact_round(a)
        if k is None:
            print("[warn] artifact %s 无有效创建时间，跳过" % a["name"])
            continue
        groups[k].append(a)
    print("待汇聚 %d 个产物，分属 %d 个抓取轮次" % (len(arts), len(groups)))
    for key in sorted(groups):
        if time.time() >= deadline:
            print("时间预算到点，剩余轮次由下次运行继续")
            break
        items = groups[key]
        start = key * ROUND_SECONDS
        label = datetime.datetime.fromtimestamp(start, datetime.timezone.utc) \
            .strftime("%Y-%m-%d %H:%M UTC")
        try:
            n_active, act = active_prov_runs(start)
        except Exception as e:
            # 状态查询失败时不猜、不写仓库，等下次探测，避免误判成「已全部完成」
            print("[warn] 轮次 %s 运行状态查询失败，本轮不汇总：%s" % (label, str(e)[:200]))
            continue
        timed_out = time.time() >= start + ROUND_TIMEOUT
        if n_active and not timed_out:
            print("轮次 %s 仍有 %d 个分省抓取运行中（产物已就绪 %d 个），"
                  "等待全部完成后再总结映射" % (label, n_active, len(items)))
            waiting = True
            continue
        if timed_out and n_active:
            print("[保底超时] 轮次 %s 仍有 %d 个任务未完成，跳过这些省份并映射"
                  % (label, n_active))
        print("=== 汇总轮次 %s：%d 个产物（活跃任务 %d）===" % (label, len(items), n_active))
        ok, bad = drain_round(key, items, deadline, fail_count)
        total += ok
        failed += bad
    return total, failed, waiting


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--budget", type=int, default=1500, help="单次运行时间预算（秒）")
    ap.add_argument("--wait", type=int, default=0,
                    help="等待态最长轮询秒数：GitHub schedule 会被延迟/跳过，"
                         "运行内短轮询可在最后一批任务完成时立即汇总")
    ap.add_argument("--check-pending", action="store_true",
                    help="只读：输出待汇聚产物 JSON（供抓取状态同步守门），不下载不提交")
    args = ap.parse_args()
    if args.check_pending:
        arts = pending()
        rounds = sorted({k for a in arts if (k := artifact_round(a)) is not None})
        print(json.dumps({"pending": len(arts), "rounds": rounds,
                          "latest_created_at": max((a["created_at"] for a in arts), default="")},
                         ensure_ascii=False))
        return 0
    deadline = time.time() + args.budget
    wait_until = time.time() + max(0, min(args.wait, args.budget - 60))
    total, failed = 0, 0
    fail_count = {}
    while time.time() < deadline:
        t, f, waiting = scan_once(deadline, fail_count)
        total += t
        failed += f
        if not waiting:
            break
        if time.time() + WAIT_STEP > deadline or time.time() >= wait_until:
            print("等待上限到点，剩余轮次由下次探测继续")
            break
        print("[等待] 本轮尚未收齐，%d 秒后重新探测（不再依赖 8 分钟 schedule）" % WAIT_STEP)
        time.sleep(WAIT_STEP)
    print("汇聚结束：成功 %d，跳过/失败 %d，剩余 %d" % (total, failed, len(pending())))
    _output(total)
    # 一个都没入库却有失败项：让运行失败可见，不许用 success 掩盖缺陷
    if failed and not total:
        print("::error::本轮 %d 个产物全部处理失败，artifact 保留供下轮重试" % failed)
        return 1
    return 0


def _output(total):
    go = os.environ.get("GITHUB_OUTPUT")
    henan_pending = {}
    try:
        with open(os.path.join(ROOT, "data", "henan_guard.json"), encoding="utf-8") as f:
            henan_pending = (json.load(f) or {}).get("pending") or {}
    except Exception:
        pass
    if henan_pending:
        print("[河南界限] 待二次验证站点：%s；将派发 henan-change-verify.yml"
              % ",".join(sorted(henan_pending)))
    if go:
        with open(go, "a", encoding="utf-8") as f:
            f.write("merged=%d\n" % total)
            f.write("henan_verify=%d\n" % (1 if henan_pending else 0))
            f.write("henan_sites=%s\n" % ",".join(sorted(henan_pending)))


if __name__ == "__main__":
    sys.exit(main())
