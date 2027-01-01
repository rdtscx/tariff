#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tariff 站点无人值守自动恢复（self-healing / disaster recovery）。

目标：遇到「人工不介入就修不好」的错误时，由本脚本自行把站点拉回可用状态。

设计原则（稳定性优先）：
  1. 自包含：仅用 Python 标准库，不 import 仓库里任何其它脚本/配置 ——
     仓库数据被写坏时，恢复器自身不能跟着坏。
  2. 只读探测与写恢复分离：所有判断都是纯函数，可离线穷举测试；
     所有写动作幂等、带冷却、带上限，异常逐项隔离。
  3. 写仓库只用 Git Data API：先重新对齐 HEAD，再以 base_tree 增量提交，
     绝不 force push、绝不整目录覆盖、绝不删除既有数据。
  4. 已知良好基线（known-good ledger）三级冗余：
     主 ledger → 上一版备份 → 从最近历史提交重建。恢复时直接引用历史
     blob 的 sha 构造 tree entry，10MB 级大文件也能瞬时还原、无需重传。
  5. 失败可见：确认存在未解决的关键缺陷时脚本非零退出，绝不假报 success。

用法:
  python3 scripts/auto_recover.py                     # 正常巡检 + 自愈（CI）
  python3 scripts/auto_recover.py --dry-run          # 只探测并打印计划，不写任何东西
  python3 scripts/auto_recover.py --deep             # 强制全量读取大文件做深度校验
  python3 scripts/auto_recover.py --self-test        # 离线演练：注入各类故障推演决策
  python3 scripts/auto_recover.py --drill <path>     # 只读演练：模拟该文件不可挽回损坏，打印恢复计划
  python3 scripts/auto_recover.py --json             # 以 JSON 输出本轮报告
"""
import argparse
import base64
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

API = "https://api.github.com"
REPO = os.environ.get("GITHUB_REPOSITORY", "rdtscx/tariff")
SITE = "https://rdtscx.github.io/tariff/"
LEDGER = ".github/autorecover/known-good.json"
LEDGER_BAK = ".github/autorecover/known-good.prev.json"
STATUS = ".github/autorecover/status.json"
UA = "tariff-auto-recover"

SLOT_HOURS = (0, 4, 12, 16)  # 每日 4 回节拍：UTC 槽 = 北京 8/12/20/0 整点
WINDOW = 9000               # 节拍窗口 150 分钟（覆盖 Actions schedule 高延迟，短于 4h 幂等桶）


def _slot_since(now):
    """距当前已过最近目标槽（UTC 0/4/12/16）的秒数；槽不连续，不能用取模。"""
    lt = time.gmtime(now)
    utc_h = lt.tm_hour
    utc_m = lt.tm_min
    utc_s = lt.tm_sec
    now_min = utc_h * 60 + utc_m + utc_s / 60.0
    prev = -1.0
    for h in SLOT_HOURS:
        if h * 60 <= now_min:
            prev = h * 60
    if prev < 0:  # 当天 0 点槽之前，归到前一天 16 点槽
        prev = -8 * 60
    return max(0.0, now_min - prev) * 60
COOLDOWN = 20 * 60          # 同类动作冷却：20 分钟（> 巡检间隔，避免风暴）
MAX_ACTIONS = 14            # 单轮动作上限
MAX_REPAIRS = 6             # 单轮文件恢复上限
FRESH_LIMIT = 12 * 3600     # 「不可挽回」级停更阈值：3 个节拍（4h/节拍）
DEEP_INTERVAL = 3600        # 大文件全量校验间隔
ZOMBIE_PROV = 45 * 60
ZOMBIE_OTHER = 120 * 60
ART_STUCK = 15 * 60
WATCHDOG_SILENCE = 45 * 60
REDISPATCH_WINDOW = 20 * 60    # 补抓去重窗口：20 分钟内已有派发不再重派

# 核心工作流：任一被停用都会让自愈链断掉，必须自动启用
CORE_WORKFLOWS = (
    "auto-recover.yml", "build-watchdog.yml", "prov-commit-worker.yml",
    "mobile-build.yml", "unicom-build.yml", "telecom-build.yml", "gb-build.yml",
    "fetch-status.yml", "history-pack-sync.yml", "prov-pack-sync.yml",
    "bundle-sync.yml", "mobile-heartbeat.yml", "ops-heartbeat.yml",
    "hist-full-watchdog.yml", "parallel-mirror-sync.yml",
)
FALLBACK_BUILDS = ("mobile-build.yml", "unicom-build.yml",
                   "telecom-build.yml", "gb-build.yml")

# 关键文件契约：kind 决定校验方式，lazy=True 的大文件按低频深度校验
CRITICAL = {
    "data/latest.json":          {"kind": "latest", "min_sections": 32},
    "lt/data/latest.json":       {"kind": "latest", "min_sections": 32},
    "dx/data/latest.json":       {"kind": "latest", "min_sections": 32},
    "gd/data/latest.json":       {"kind": "latest", "min_sections": 33},
    "data/history.json":         {"kind": "jsonlist", "lazy": True, "min_bytes": 1000},
    "lt/data/history.json":      {"kind": "jsonlist", "lazy": True, "min_bytes": 1000},
    "dx/data/history.json":      {"kind": "jsonlist", "lazy": True, "min_bytes": 1000},
    "gd/data/history.json":      {"kind": "jsonlist", "lazy": True, "min_bytes": 1000},
    "data/qindex.json":          {"kind": "anyjson", "lazy": True, "min_bytes": 1000},
    "data/new_online.json":      {"kind": "fields", "keys": ("items", "stats"), "min_bytes": 1000},
    "data/ppacks/manifest.json": {"kind": "ppacks", "min_packs": 32},
    "data/hpacks/manifest.json": {"kind": "hpacks"},
    "data/updates/manifest.json": {"kind": "fields", "keys": ("packages",)},
    "framework.json":            {"kind": "fields", "keys": ("hash", "sites")},
    "version.json":              {"kind": "fields", "keys": ("ver", "html")},
    "index.html":                {"kind": "html"},
    "lt/index.html":             {"kind": "html"},
    "dx/index.html":             {"kind": "html"},
    "gd/index.html":             {"kind": "html"},
    "sw.js":                     {"kind": "swjs"},
    "lt/sw.js":                  {"kind": "swjs"},
    "dx/sw.js":                  {"kind": "swjs"},
    "gd/sw.js":                  {"kind": "swjs"},
    # 守护/兜底工作流自身也纳入基线：文件被误删或写坏时可自行还原
    ".github/workflows/auto-recover.yml":       {"kind": "workflow_yml"},
    ".github/workflows/build-watchdog.yml":     {"kind": "workflow_yml"},
    ".github/workflows/hist-full-watchdog.yml": {"kind": "workflow_yml"},
    ".github/workflows/prov-commit-worker.yml": {"kind": "workflow_yml"},
    ".github/workflows/mobile-build.yml":       {"kind": "workflow_yml"},
    ".github/workflows/unicom-build.yml":       {"kind": "workflow_yml"},
    ".github/workflows/telecom-build.yml":      {"kind": "workflow_yml"},
    ".github/workflows/gb-build.yml":           {"kind": "workflow_yml"},
}
PROV_NAME = "分省抓取"
PROV_EXPECT = 129
ART_RE = re.compile(r"^prov-(mobile|unicom|telecom|gb)-[a-z]+$")
RUNNING = ("in_progress", "queued", "waiting", "pending", "requested")


def iso(epoch=None):
    return datetime.fromtimestamp(epoch if epoch is not None else time.time(),
                                  timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_time(s):
    """GitHub API / 站点时间戳 → epoch（UTC）。"""
    if not s:
        return 0.0
    try:
        return datetime.strptime(s.replace("Z", ""), "%Y-%m-%dT%H:%M:%S") \
            .replace(tzinfo=timezone.utc).timestamp()
    except Exception:
        return 0.0


def parse_updated(s):
    """把 latest.json 的 updated 解析成 epoch。

    四站口径不同：主站写北京时间，子站写 UTC。分别按两种口径算，
    取「非负且最小」的时间差，兼容两种写法而不误判为过期/未来。
    """
    if not s:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            naive = datetime.strptime(str(s)[:19], fmt)
        except Exception:
            continue
        now = time.time()
        cands = [naive.replace(tzinfo=timezone.utc).timestamp() + off
                 for off in (0, -8 * 3600)]
        cands = [c for c in cands if now - c >= -600]
        if cands:
            return min(cands, key=lambda c: now - c)
    return None


class StripAuthOnRedirect(urllib.request.HTTPRedirectHandler):
    """302 到 Azure Blob / raw 等外部 host 时必须剥离 Authorization。

    urllib 默认会带着 Bearer 头跨 host 跳转，Azure Blob 的 SAS 签名
    URL 会返回 401（v14 已踩过一次），导致产物永远下不来。
    """

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None:
            new.headers.pop("Authorization", None)
            new.unredirected_hdrs.pop("Authorization", None)
        return new


OPENER = urllib.request.build_opener(StripAuthOnRedirect())


class Api:
    """GitHub API 薄封装：统一重试、超时、退避、二进制与错误隔离。"""

    def __init__(self, token=None, repo=REPO, opener=OPENER):
        self.token = token if token is not None else os.environ.get(
            "GH_TOKEN", os.environ.get("GITHUB_TOKEN", ""))
        self.repo = repo
        self.opener = opener
        self.calls = 0

    def call(self, method, path, body=None, binary=False, retry=4, timeout=90):
        url = path if path.startswith("http") else API + "/repos/" + self.repo + path
        data = json.dumps(body).encode() if body is not None else None
        q = urllib.request.Request(url, data=data, method=method)
        q.add_header("Authorization", "Bearer " + self.token)
        q.add_header("Accept", "application/vnd.github+json")
        q.add_header("Content-Type", "application/json")
        q.add_header("User-Agent", UA)
        for i in range(retry):
            try:
                self.calls += 1
                with self.opener.open(q, timeout=timeout) as r:
                    raw = r.read()
                    if binary:
                        return raw
                    return json.loads(raw.decode()) if raw else {}
            except urllib.error.HTTPError as e:
                if e.code in (404, 409, 422) or i == retry - 1:
                    raise
            except Exception:
                if i == retry - 1:
                    raise
            time.sleep(1.5 + i * 1.5 + random.uniform(0, 1.2))
        raise RuntimeError("unreachable")

    def blob(self, path, with_content=True):
        """强一致读取：contents API 取 sha/size，Git Blobs API 取内容。

        不能用 contents 的 .content 字段 —— 大于 1MB 的文件（history.json
        10MB、qindex.json 8.5MB）该字段为空字符串，会被误判成文件损坏。
        """
        try:
            d = self.call("GET", "/contents/" + path + "?ref=main")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            raise
        meta = {"sha": d.get("sha"), "size": int(d.get("size") or 0), "raw": None}
        if with_content:
            # 小文件 contents 自带 base64，省一次 API；大文件必须走 blobs
            if d.get("encoding") == "base64" and d.get("content"):
                meta["raw"] = base64.b64decode(d["content"])
            elif meta["sha"]:
                b = self.call("GET", "/git/blobs/" + meta["sha"], timeout=120)
                meta["raw"] = base64.b64decode(b.get("content") or "")
            else:
                meta["raw"] = b""
        return meta

    def paged(self, path, pages=3, per_page=100):
        out = []
        sep = "&" if "?" in path else "?"
        for p in range(1, pages + 1):
            d = self.call("GET", path + sep + ("per_page=%d&page=%d" % (per_page, p)))
            key = "workflow_runs" if "workflow_runs" in d else (
                "artifacts" if "artifacts" in d else (
                    "workflows" if "workflows" in d else None))
            rows = d.get(key) if key else (d if isinstance(d, list) else [])
            out += rows or []
            if len(rows or []) < per_page:
                break
        return out

    def head(self):
        return self.call("GET", "/git/ref/heads/main")["object"]["sha"]

    def put(self, blobs=None, shas=None, message="chore(autorecover): 状态更新"):
        """增量提交：重新对齐 HEAD + base_tree，失败自动重试，永不 force。

        blobs: {path: bytes} 新建 blob；shas: {path: blob_sha} 直接引用
        已存在的 git 对象（恢复大文件时不需要重新上传内容）。
        """
        entries = [{"path": p, "mode": "100644", "type": "blob", "sha": s}
                   for p, s in sorted((shas or {}).items())]
        for p, raw in sorted((blobs or {}).items()):
            b = self.call("POST", "/git/blobs",
                          {"content": base64.b64encode(raw).decode(), "encoding": "base64"})
            entries.append({"path": p, "mode": "100644", "type": "blob", "sha": b["sha"]})
        if not entries:
            return None
        for i in range(12):
            try:
                head = self.head()
                base = self.call("GET", "/commits/" + head)["commit"]["tree"]["sha"]
                nt = self.call("POST", "/git/trees", {"base_tree": base, "tree": entries})
                c = self.call("POST", "/git/commits",
                              {"message": message, "tree": nt["sha"], "parents": [head]})
                self.call("PATCH", "/git/refs/heads/main",
                          {"sha": c["sha"], "force": False}, retry=1)
                return c["sha"]
            except Exception as e:
                if i == 11:
                    raise
                print("[warn] 提交冲突，重新对齐 HEAD 后重试 %d/12: %s" %
                      (i + 1, str(e)[:120]), flush=True)
                time.sleep(2 + min(i, 8) * 1.5 + random.uniform(0, 2))
        return None

    def enable(self, wid):
        self.call("PUT", "/actions/workflows/%s/enable" % wid, retry=2)

    def dispatch(self, wf, inputs=None):
        body = {"ref": "main"}
        if inputs:
            body["inputs"] = inputs
        self.call("POST", "/actions/workflows/%s/dispatches" % wf, body, retry=2)

    def cancel(self, rid):
        self.call("POST", "/actions/runs/%s/cancel" % rid, retry=2)

    def rebuild_pages(self):
        self.call("POST", "/pages/builds", retry=2)

    def site_version(self):
        """站点 version.json（独立于 API，可被离线测试替换）。"""
        url = SITE + "version.json?x=%d" % int(time.time())
        q = urllib.request.Request(url)
        q.add_header("User-Agent", UA)
        with self.opener.open(q, timeout=25) as r:
            return json.loads(r.read().decode())


# ────────────────────────── 纯函数：结构契约 ──────────────────────────

def metrics_of(path, spec, raw):
    """抽取用于「相对基线骤降」检测的数值指标。"""
    m = {"size": len(raw or b"")}
    kind = spec["kind"]
    try:
        if kind in ("latest", "ppacks", "hpacks", "fields", "anyjson", "jsonlist"):
            d = json.loads(raw.decode("utf-8"))
            if kind == "latest" and isinstance(d, dict):
                m["sections"] = len(d.get("sections") or [])
                m["prov_total"] = float(d.get("prov_total") or 0)
                m["quanguo_total"] = float(d.get("quanguo_total") or 0)
            elif kind == "ppacks" and isinstance(d, dict):
                m["packs"] = len(d.get("packs") or {})
                m["total"] = float(d.get("total") or 0)
            elif kind == "hpacks" and isinstance(d, dict):
                m["count"] = float(d.get("count") or 0)
                m["days"] = len(d.get("days") or [])
            elif kind == "fields" and isinstance(d, dict):
                for k in ("items", "packages", "days"):
                    if isinstance(d.get(k), (list, dict)):
                        m[k] = len(d[k])
            elif isinstance(d, list):
                m["items"] = len(d)
    except Exception:
        pass
    return m


def validate(path, spec, raw, base=None):
    """校验单个关键文件。返回 (ok, reason, metrics)。纯函数，无网络。"""
    kind = spec["kind"]
    min_bytes = spec.get("min_bytes", 0)
    if raw is None:
        return False, "文件缺失", {}
    if len(raw) < min_bytes:
        return False, "体积异常（%d < %d）" % (len(raw), min_bytes), {"size": len(raw)}
    reason = ""
    try:
        if kind in ("latest", "ppacks", "hpacks", "fields", "anyjson", "jsonlist"):
            d = json.loads(raw.decode("utf-8"))
            if kind == "latest":
                if not isinstance(d, dict):
                    raise ValueError("latest 非对象")
                secs = d.get("sections")
                if not isinstance(secs, list) or len(secs) < spec["min_sections"]:
                    raise ValueError("sections %s < %d" %
                                     (len(secs) if isinstance(secs, list) else "缺失",
                                      spec["min_sections"]))
                if any(not isinstance(s.get("section"), str) or
                       not isinstance(s.get("total"), (int, float))
                       for s in secs if isinstance(s, dict)):
                    raise ValueError("sections 结构损坏")
                if not isinstance(d.get("prov_stats"), dict):
                    raise ValueError("prov_stats 缺失")
                if not d.get("updated"):
                    raise ValueError("updated 缺失")
            elif kind == "jsonlist":
                if not isinstance(d, list):
                    raise ValueError("应为数组")
            elif kind == "ppacks":
                if not isinstance(d.get("packs"), dict) or len(d["packs"]) < spec["min_packs"]:
                    raise ValueError("packs 少于 %d" % spec["min_packs"])
                if not isinstance(d.get("dict"), dict):
                    raise ValueError("共享字典缺失")
            elif kind == "hpacks":
                if not isinstance(d.get("days"), list) or not d["days"]:
                    raise ValueError("days 为空")
                if not isinstance(d.get("count"), (int, float)) or d["count"] <= 0:
                    raise ValueError("count 非法")
            elif kind == "fields":
                for k in spec.get("keys", ()):
                    if k not in d:
                        raise ValueError("缺字段 %s" % k)
        elif kind == "html":
            t = raw.decode("utf-8", "replace")
            for token in ("data-fw-hash", "__ensureQuan", "ppack-client.js"):
                if token not in t:
                    raise ValueError("缺关键标记 %s" % token)
            if len(raw) < 5000:
                raise ValueError("页面被截断")
        elif kind == "swjs":
            t = raw.decode("utf-8", "replace")
            for token in ("CACHE", "ppacks"):
                if token not in t:
                    raise ValueError("缺关键标记 %s" % token)
            if len(raw) < 2000:
                raise ValueError("SW 被截断")
        elif kind == "workflow_yml":
            t = raw.decode("utf-8", "replace")
            for token in ("name:", "jobs:", "runs-on:"):
                if token not in t:
                    raise ValueError("缺 YAML 关键项 %s" % token)
            if len(raw) < 400:
                raise ValueError("工作流定义被截断")
    except Exception as e:
        return False, "结构校验失败: %s" % str(e)[:120], metrics_of(path, spec, raw)

    m = metrics_of(path, spec, raw)
    bm = (base or {}).get("metrics") or {}
    for k, floor in (("sections", 0.9), ("packs", 0.9), ("items", 0.5),
                     ("prov_total", 0.5), ("quanguo_total", 0.5),
                     ("total", 0.5), ("count", 0.5), ("size", 0.4)):
        if k in m and k in bm and bm[k] > 0 and m[k] < bm[k] * floor:
            reason = "%s 由 %s 骤降至 %s（相对已知良好基线）" % (k, bm[k], m[k])
            break
    if reason:
        return False, reason, m
    return True, "ok", m


def cooldown_ok(status, key, now, cooldown=COOLDOWN):
    return now - float((status.get("cooldowns") or {}).get(key, 0)) >= cooldown


def act(kind, target, level="info", **kw):
    d = {"kind": kind, "target": target, "key": "%s:%s" % (kind, target), "level": level}
    d.update(kw)
    return d


def decide(obs, ledger, status, now):
    """根据观测生成恢复动作（纯函数）。按「越重越靠后」排序，天然幂等。"""
    files = obs["files"]
    wfs = obs["workflows"]
    runs = obs["runs"]
    arts = obs["artifacts"]
    pages = obs["pages"]
    cool = status.get("cooldowns") or {}
    actions, unresolved = [], []

    skipped = []

    def add(a):
        if len(actions) >= MAX_ACTIONS:
            return
        if not cooldown_ok(status, a["key"], now):
            skipped.append(a)
            return
        actions.append(a)

    # 1) 关键文件损坏 / 丢失 → 从已知良好基线还原（最高优先级）
    repairs = 0
    for path, st in sorted(files.items()):
        if st.get("ok"):
            continue
        good = (ledger.get("files") or {}).get(path)
        if good and good.get("sha") and good["sha"] != st.get("sha") and repairs < MAX_REPAIRS:
            a = act("repair", path, "critical", sha=good["sha"],
                    commit=good.get("commit"), reason=st.get("reason"))
            if cooldown_ok(status, a["key"], now):
                actions.append(a)
                repairs += 1
        else:
            unresolved.append("%s: %s（无可恢复基线）" % (path, st.get("reason")))

    # 2) 核心工作流被停用 → 启用；被误删的工作流文件由基线还原（已在第 1 步排入）
    for wf, wid in wfs.get("inactive", []):
        add(act("enable", wf, "critical", wid=wid))
    repair_keys = {a["target"] for a in actions if a["kind"] == "repair"} | \
                  {a["target"] for a in skipped if a["kind"] == "repair"}
    for wf in wfs.get("missing", []):
        p = ".github/workflows/" + wf
        if p in repair_keys:
            continue        # 已排入还原或处于冷却期，不算「不可挽回」
        good = (ledger.get("files") or {}).get(p)
        if good and good.get("sha") and repairs < MAX_REPAIRS and \
                cooldown_ok(status, a_key("repair", p), now):
            a = act("repair", p, "critical", sha=good["sha"],
                    commit=good.get("commit"), reason="工作流定义缺失")
            actions.append(a)
            repairs += 1
        else:
            unresolved.append("核心工作流缺失且无可恢复基线: %s" % wf)

    # 3) 僵尸运行 → 取消，让出并发名额
    for rid, name in runs.get("zombies", [])[:6]:
        add(act("cancel", str(rid), "warn", name=name,
                cooldown_override=ZOMBIE_PROV))

    # 3b) 近 90 分钟分省抓取失败 → 自动补抓。上游抖动/限流属外部故障，
    #     恢复后尽快把该板块补上，不必等下一个 2 小时节拍；20 分钟冷却 +
    #     单轮 6 个上限防止重派风暴。上游仍不可用时分省管线走干净降级
    #     （warning + 不上传旧数据），不会再制造新的 failure。
    redispatch = []
    byfile = obs["workflows"].get("byfile") or {}
    for name, conc, rid in runs.get("failures", []):
        if not name.startswith(PROV_NAME):
            continue
        fn = next((f for f, w in byfile.items()
                   if (w.get("name") or "") == name), None)
        if not fn or fn in redispatch:
            continue
        # 并发巡检时 status 冷却会互相覆盖；以「近 20 分钟真实已派发运行」
        # 为事实做幂等，既不依赖 concurrency 组，也不依赖状态文件写入顺序。
        if runs.get("running_by_wf", {}).get(fn, 0) or \
                runs.get("recent_dispatch_by_wf", {}).get(fn):
            continue
        redispatch.append(fn)
    for wf in redispatch[:6]:
        add(act("dispatch", wf, "warn", why="分省抓取近 90 分钟失败，自动补抓"))

    # 4) 产物堆积且汇聚器无运行 → 派发唯一串行消费者
    if arts["pending"] > 0 and arts["oldest_age"] >= ART_STUCK and runs["worker_running"] == 0:
        add(act("dispatch", "prov-commit-worker.yml", "critical",
                why="%d 个产物滞留 %.1f 分钟" % (arts["pending"], arts["oldest_age"] / 60)))

    # 5) 派生同步产物落后 → 派发对应同步链（已有运行则不重复）
    for wf in obs.get("stale_sync", []):
        if runs.get("running_by_wf", {}).get(wf, 0) == 0:
            add(act("dispatch", wf, "warn", why="派生产物落后"))

    # 6) 长时间停更 + 分省链路整体失效 + 落在节拍窗口 → 派发整站兜底
    if (obs["beat"]["in_window"] and runs["prov_recent_success"] < 8 and
            obs["freshness"]["worst_age"] >= FRESH_LIMIT):
        target = obs["freshness"]["worst_site"]
        wf = FALLBACK_BUILDS[{"data": 0, "lt": 1, "dx": 2, "gd": 3}.get(target, 0)]
        if runs.get("running_by_wf", {}).get(wf, 0) == 0:
            add(act("dispatch", wf, "critical",
                    why="数据停更 %.1f 小时且分省链路失效" %
                        (obs["freshness"]["worst_age"] / 3600)))

    # 7) 看门狗静默 → 补发，恢复自愈链自身
    if runs["watchdog_silence"] and runs.get("running_by_wf", {}).get("build-watchdog.yml", 0) == 0:
        add(act("dispatch", "build-watchdog.yml", "warn", why="看门狗长时间无运行"))

    # 8) Pages 异常 → 重建（不改任何数据）
    if not pages["ok"]:
        add(act("rebuild_pages", "pages", "warn", why=pages["reason"]))

    return actions[:MAX_ACTIONS], unresolved, skipped


# ────────────────────────── 只读探测 ──────────────────────────

def load_ledger(api):
    """主 ledger → 备份 → 历史提交重建，三级降级。返回 (ledger, source)。"""
    for path in (LEDGER, LEDGER_BAK):
        try:
            m = api.blob(path)
            d = json.loads((m or {}).get("raw") or b"{}")
            if isinstance(d, dict) and isinstance(d.get("files"), dict) and d["files"]:
                print("[ledger] 使用 %s（%d 条基线）" % (path, len(d["files"])), flush=True)
                return d, path
        except Exception as e:
            print("[warn] ledger %s 不可读: %s" % (path, str(e)[:120]), flush=True)
    print("[warn] 主/备 ledger 均不可用，尝试从历史提交重建", flush=True)
    d = rebuild_ledger(api)
    return d, "rebuilt"


def rebuild_ledger(api):
    """从最近历史提交重建基线：只取路径齐全且小文件契约通过的那个提交。"""
    empty = {"version": 1, "updated": iso(), "files": {}, "head": ""}
    try:
        commits = api.call("GET", "/commits?per_page=15")
    except Exception as e:
        print("[warn] 历史提交查询失败: %s" % str(e)[:120], flush=True)
        return empty
    for c in commits if isinstance(commits, list) else []:
        sha = c.get("sha")
        if not sha:
            continue
        try:
            tr = api.call("GET", "/git/trees/" + sha + "?recursive=1", timeout=120)
            if tr.get("truncated"):
                continue
            bypath = {t["path"]: t.get("sha") for t in tr.get("tree", [])
                      if t.get("type") == "blob"}
            if any(p not in bypath for p in CRITICAL):
                continue
            # 用小文件契约确认这个提交本身是健康的
            probe = api.call("GET", "/git/blobs/" + bypath["data/latest.json"])
            raw = base64.b64decode(probe.get("content") or "")
            if not validate("data/latest.json", CRITICAL["data/latest.json"], raw)[0]:
                continue
            for p, s in bypath.items():
                if p in CRITICAL:
                    empty["files"][p] = {"sha": s, "size": 0, "at": iso(),
                                         "commit": sha, "metrics": {}}
            empty["head"] = sha
            print("[ledger] 已从提交 %s 重建 %d 条基线" % (sha[:10], len(empty["files"])), flush=True)
            return empty
        except Exception as e:
            print("[warn] 提交 %s 重建失败: %s" % (str(sha)[:10], str(e)[:100]), flush=True)
            continue
    return empty


def load_status(api):
    try:
        m = api.blob(STATUS)
        d = json.loads((m or {}).get("raw") or b"{}")
        if isinstance(d, dict):
            d.setdefault("cooldowns", {})
            return d
    except Exception:
        pass
    return {"version": 1, "cooldowns": {}, "last_run": "", "last_run_epoch": 0}


def observe(api, ledger, status, now, deep=False):
    """逐项隔离的只读体检；任何单项异常只记入 errors，不中断整轮。"""
    obs = {"now": now, "files": {}, "workflows": {}, "runs": {}, "artifacts": {},
           "pages": {}, "freshness": {}, "beat": {}, "errors": [], "stale_sync": [],
           "head": ""}
    errs = obs["errors"]

    def safe(label, fn, default):
        try:
            return fn()
        except Exception as e:
            errs.append("%s: %s" % (label, str(e)[:160]))
            return default

    obs["head"] = safe("HEAD", api.head, "")

    # ── 文件契约 ──
    last_deep = float(status.get("last_deep") or 0)
    do_deep = deep or (now - last_deep >= DEEP_INTERVAL)
    base_files = ledger.get("files") or {}
    for path, spec in CRITICAL.items():
        def one(path=path, spec=spec):
            lazy = spec.get("lazy")
            want = (not lazy) or do_deep
            m = api.blob(path, with_content=want)
            if m is None:
                return {"ok": False, "reason": "文件缺失", "sha": None, "size": 0,
                        "metrics": {}}
            if not want:
                # history.json 的合法「轮次收敛 / 全国性去重」会让体积大幅下降
                # （曾把 10MB 收敛到 2MB），按旧基线 * 0.4 判「体积骤降」会把
                # 收敛结果误当成损坏并还原成刷屏的旧版本。历史文件只保留极低
                # 的空文件兜底，结构合法性交由 deep 校验（jsonlist 数组解析）。
                ratio = 0.05 if spec.get("kind") == "jsonlist" else 0.4
                floor = max(spec.get("min_bytes", 0),
                            int(float((base_files.get(path) or {}).get("size") or 0) * ratio))
                ok = m["size"] >= floor
                return {"ok": ok,
                        "reason": "ok" if ok else "体积骤降（%d < %d）" % (m["size"], floor),
                        "sha": m["sha"], "size": m["size"], "metrics": {},
                        "shallow": True}
            ok, reason, metrics = validate(path, spec, m["raw"], base_files.get(path))
            return {"ok": ok, "reason": reason, "sha": m["sha"],
                    "size": m["size"], "metrics": metrics}
        obs["files"][path] = safe("file:" + path, one,
                                  {"ok": False, "reason": "读取异常", "sha": None,
                                   "size": 0, "metrics": {}})
    obs["deep"] = do_deep

    # ── 工作流状态 ──
    def wf_probe():
        ws = api.paged("/actions/workflows", pages=2)
        byfile = {}
        for w in ws:
            byfile[os.path.basename(w.get("path") or "")] = w
        inactive, missing = [], []
        for f in CORE_WORKFLOWS:
            w = byfile.get(f)
            if not w:
                missing.append(f)
            elif w.get("state") != "active":
                inactive.append((f, w.get("id")))
        prov = [w for w in ws if (w.get("name") or "").startswith(PROV_NAME)]
        prov_inactive = [(w.get("name"), w.get("id")) for w in prov
                         if w.get("state") != "active"]
        return {"total": len(ws), "prov": len(prov), "inactive": inactive,
                "missing": missing,
                "prov_inactive": prov_inactive[:20],
                "byfile": byfile}
    obs["workflows"] = safe("workflows", wf_probe,
                            {"total": 0, "prov": 0, "inactive": [], "missing": list(CORE_WORKFLOWS),
                             "prov_inactive": [], "byfile": {}})

    # ── 运行 / 僵尸 / 分省活跃度 ──
    def run_probe():
        rs = api.paged("/actions/runs", pages=2)
        zombies, failures, running_by_wf = [], [], {}
        prov_ok = 0
        worker_running = 0
        worker_last = 0.0
        watchdog_last = 0.0
        for r in rs:
            name = r.get("name") or ""
            st = r.get("status") or ""
            conc = r.get("conclusion") or ""
            created = parse_time(r.get("created_at"))
            age = now - created
            if st in RUNNING:
                running_by_wf[r.get("workflow_id")] = running_by_wf.get(r.get("workflow_id"), 0) + 1
                cut = ZOMBIE_PROV if name.startswith(PROV_NAME) else ZOMBIE_OTHER
                if created > 0 and age > cut:
                    zombies.append((r["id"], name))
                if name == "Province Commit Worker":
                    worker_running += 1
            if conc in ("failure", "timed_out", "action_required") and age <= 90 * 60:
                failures.append((name, conc, r["id"]))
            if name.startswith(PROV_NAME) and conc == "success" and age <= 90 * 60:
                prov_ok += 1
            if name == "Province Commit Worker" and st == "completed":
                worker_last = max(worker_last, created)
            if name == "Build Watchdog":
                watchdog_last = max(watchdog_last, created)
        # 分省高峰时「最近 200 runs」可能只覆盖几分钟，02:00 那批失败
        # 会被挤出窗口，导致自动补抓看不到它们。用专用 failure 查询补齐
        # 近 90 分钟的分省失败（与上面结果按 run_id 去重）。
        try:
            frs = api.call("GET", "/actions/runs?status=failure&per_page=100") \
                     .get("workflow_runs") or []
            for r in frs:
                nm = r.get("name") or ""
                c = parse_time(r.get("created_at"))
                if nm.startswith(PROV_NAME) and 0 < now - c <= 90 * 60:
                    failures.append((nm, "failure", r["id"]))
        except Exception as e:
            errs.append("runs:failure: %s" % str(e)[:120])
        seen, uniq = set(), []
        for x in failures:
            if x[2] not in seen:
                seen.add(x[2])
                uniq.append(x)
        failures = uniq
        # workflow_id → 文件名
        byid = {w.get("id"): os.path.basename(w.get("path") or "")
                for w in (obs["workflows"]["byfile"].values())}
        # 近 20 分钟已派发的分省任务：用专用查询，避免高峰期最近 200 runs
        # 把 15 分钟前的派发挤出窗口（会产生重复补抓风暴）。
        disp_recent = {}
        try:
            drs = api.call("GET", "/actions/runs?event=workflow_dispatch&per_page=100") \
                     .get("workflow_runs") or []
            for r in drs:
                nm = r.get("name") or ""
                c = parse_time(r.get("created_at"))
                if nm.startswith(PROV_NAME) and 0 < now - c <= REDISPATCH_WINDOW:
                    wid = r.get("workflow_id")
                    disp_recent[wid] = max(disp_recent.get(wid, 0), c)
        except Exception as e:
            errs.append("runs:dispatch: %s" % str(e)[:120])
        recent_dispatch_by_wf = {byid.get(k, str(k)): v
                                 for k, v in disp_recent.items()}
        running = {byid.get(k, str(k)): v for k, v in running_by_wf.items()}
        # 分省高峰时「最近 200 runs」可能只覆盖几分钟，会把正常链路误判成
        # 静默/无运行。用专用查询校正三条关键链路的最近运行时间与运行中数量。
        for wf, field, cntfield in (
                ("build-watchdog.yml", "watchdog_last", None),
                ("prov-commit-worker.yml", "worker_last", "worker_running"),
                ("mobile-build.yml", None, None)):
            try:
                rows = api.call("GET", "/actions/workflows/%s/runs?per_page=5" % wf) \
                          .get("workflow_runs") or []
                for r in rows:
                    c = parse_time(r.get("created_at"))
                    if field == "watchdog_last" and c > watchdog_last:
                        watchdog_last = c
                    if field == "worker_last" and (r.get("status") or "") == "completed" \
                            and c > worker_last:
                        worker_last = c
                if cntfield == "worker_running":
                    worker_running = sum(1 for r in rows if (r.get("status") or "") in RUNNING)
                running[wf] = sum(1 for r in rows if (r.get("status") or "") in RUNNING)
            except Exception as e:
                errs.append("runs:%s: %s" % (wf, str(e)[:120]))
        return {"count": len(rs), "zombies": zombies, "failures": failures[:20],
                "prov_recent_success": prov_ok, "worker_running": worker_running,
                "worker_last": worker_last, "watchdog_last": watchdog_last,
                "running_by_wf": running,
                "recent_dispatch_by_wf": recent_dispatch_by_wf,
                "watchdog_silence": (watchdog_last == 0 or
                                     now - watchdog_last > WATCHDOG_SILENCE)}
    obs["runs"] = safe("runs", run_probe,
                       {"count": 0, "zombies": [], "failures": [], "prov_recent_success": 0,
                        "worker_running": 0, "worker_last": 0, "watchdog_last": 0,
                        "running_by_wf": {}, "recent_dispatch_by_wf": {},
                        "watchdog_silence": False})

    # ── 待汇聚产物 ──
    def art_probe():
        arts = api.paged("/actions/artifacts", pages=2)
        prov = [a for a in arts if not a.get("expired") and
                ART_RE.match(a.get("name") or "")]
        ages = [now - parse_time(a.get("created_at")) for a in prov
                if parse_time(a.get("created_at")) > 0]
        return {"pending": len(prov), "oldest_age": max(ages) if ages else 0.0}
    obs["artifacts"] = safe("artifacts", art_probe, {"pending": 0, "oldest_age": 0.0})

    # ── Pages 与站点版本文件 ──
    def page_probe():
        reason, ok = "", True
        try:
            b = api.call("GET", "/pages/builds/latest")
            st = b.get("status")
            if st == "errored":
                ok, reason = False, "Pages 最新构建 errored"
            elif st in ("building", "queued") and now - parse_time(b.get("created_at")) > 3600:
                ok, reason = False, "Pages 构建卡住超过 1 小时"
        except Exception as e:
            errs.append("pages build: %s" % str(e)[:120])
        try:
            d = api.site_version()
            if not (isinstance(d, dict) and d.get("ver") and d.get("html")):
                ok, reason = False, "version.json 结构异常"
        except Exception as e:
            ok, reason = False, "version.json 不可读 (%s)" % str(e)[:100]
        return {"ok": ok, "reason": reason or "ok"}
    obs["pages"] = safe("pages", page_probe, {"ok": True, "reason": "探测异常，按健康处理"})

    # ── 数据新鲜度（四站） ──
    worst_age, worst_site = 0.0, "data"
    ages = {}
    for d, p in (("data", "data/latest.json"), ("lt", "lt/data/latest.json"),
                 ("dx", "dx/data/latest.json"), ("gd", "gd/data/latest.json")):
        st = obs["files"].get(p) or {}
        age = None
        if st.get("ok") and not st.get("shallow"):
            def rd(p=p):
                m = api.blob(p)
                return parse_updated((json.loads(m["raw"].decode()) or {}).get("updated"))
            ts = safe("fresh:" + p, rd, None)
            if ts:
                age = max(0.0, now - ts)
        ages[d] = age
        if age is not None and age > worst_age:
            worst_age, worst_site = age, d
    obs["freshness"] = {"ages": ages, "worst_age": worst_age, "worst_site": worst_site}
    _since = _slot_since(float(now))
    obs["beat"] = {"in_window": _since <= WINDOW, "since": int(_since)}

    # ── 派生同步落后（四站 history 条数 vs hpacks manifest.count） ──
    def sync_probe():
        stale = []
        for d in ("", "lt/", "dx/", "gd/"):
            try:
                hp = d + "data/hpacks/manifest.json"
                m = api.blob(hp)
                j = json.loads(m["raw"].decode())
                if float(j.get("count") or 0) <= 0:
                    stale.append("history-pack-sync.yml")
            except Exception:
                pass
        # ── 变化历史全量包同步链心跳（V21）──
        # 台账由抓取后同步器按小时刷新；超过 3 小时没刷新说明
        # 「抓取 → 压缩入 hist_full.json」链路停摆，派发专用看门狗自愈。
        try:
            m = api.blob("data/hist_full_status.json")
            led = json.loads((m or {}).get("raw", b"{}").decode())
            ts = str(led.get("updated_at") or "")[:19].replace("T", " ")
            epoch = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(
                tzinfo=timezone.utc).timestamp()
            if now - epoch > 3 * 3600:
                stale.append("hist-full-watchdog.yml")
        except Exception:
            stale.append("hist-full-watchdog.yml")
        # 省份包 manifest 的板块数 vs latest 板块数
        try:
            pm = api.blob("data/ppacks/manifest.json")
            packs = len((json.loads(pm["raw"].decode()) or {}).get("packs") or {})
            lm = api.blob("data/latest.json")
            secs = len((json.loads(lm["raw"].decode()) or {}).get("sections") or [])
            if packs < secs:
                stale.append("prov-pack-sync.yml")
        except Exception:
            pass
        return sorted(set(stale))
    obs["stale_sync"] = safe("stale_sync", sync_probe, [])
    return obs


def apply(api, actions, obs, ledger, now):
    """执行动作：异常逐项隔离，返回 (results, 更新后的 cooldowns)。"""
    results = []
    cool = {}
    repairs = {}
    for a in actions:
        kind, target = a["kind"], a["target"]
        rec = {"key": a["key"], "kind": kind, "target": target,
               "level": a.get("level"), "why": a.get("why") or a.get("reason") or "",
               "ok": False, "detail": ""}
        try:
            if kind == "repair":
                repairs[target] = a["sha"]      # 合并成一次提交，避免多次 push 冲突
                rec["ok"], rec["detail"] = True, "已排入同批还原（引用历史 blob）"
            elif kind == "enable":
                api.enable(a["wid"])
                rec["ok"], rec["detail"] = True, "已启用"
            elif kind == "cancel":
                api.cancel(target)
                rec["ok"], rec["detail"] = True, "已取消僵尸运行"
            elif kind == "dispatch":
                api.dispatch(target)
                rec["ok"], rec["detail"] = True, "已派发"
            elif kind == "rebuild_pages":
                api.rebuild_pages()
                rec["ok"], rec["detail"] = True, "已请求重建 Pages"
            results.append(rec)
            cool[a["key"]] = now
        except Exception as e:
            rec["detail"] = "失败: %s" % str(e)[:160]
            results.append(rec)
            # 失败不写冷却，下一轮可重试（但受 MAX_ACTIONS / 巡检间隔约束）
    if repairs:
        try:
            sha = api.put(shas=dict(repairs),
                          message="fix(autorecover): 从已知良好基线还原 %d 个关键文件" % len(repairs))
            results.append({"key": "repair:commit", "kind": "repair_commit",
                            "target": str(len(repairs)), "level": "critical", "why": "",
                            "ok": True, "detail": "commit %s" % str(sha)[:10]})
            for p in repairs:
                for r in results:
                    if r.get("kind") == "repair" and r.get("target") == p:
                        r["detail"] = "已还原（commit %s）" % str(sha)[:10]
        except Exception as e:
            results.append({"key": "repair:commit", "kind": "repair_commit",
                            "target": str(len(repairs)), "level": "critical", "why": "",
                            "ok": False, "detail": "还原提交失败: %s" % str(e)[:160]})
            for p in repairs:
                for r in results:
                    if r.get("kind") == "repair" and r.get("target") == p:
                        r["ok"], r["detail"] = False, "还原提交失败"
                        cool.pop(a_key("repair", p), None)
    return results, cool


def a_key(kind, target):
    return "%s:%s" % (kind, target)


def update_ledger(ledger, obs, now, head):
    """健康文件才更新基线；被写坏但结构合法（骤降）的绝不记为良好。"""
    files = ledger.setdefault("files", {})
    changed = False
    for p, st in obs["files"].items():
        if not st.get("ok") or not st.get("sha") or st.get("shallow"):
            continue
        old = files.get(p) or {}
        age = now - parse_time(old.get("at"))
        if old.get("sha") == st["sha"] and age < 6 * 3600:
            continue
        files[p] = {"sha": st["sha"], "size": st.get("size") or 0,
                    "metrics": st.get("metrics") or {}, "at": iso(now),
                    "commit": head or obs.get("head") or ""}
        changed = True
    if changed:
        ledger["updated"] = iso(now)
        ledger["version"] = 1
        ledger["head"] = head or obs.get("head") or ""
    return changed


def report(status, obs, actions, results, unresolved, errs, as_json=False):
    health = "critical" if unresolved or any(
        r.get("level") == "critical" and not r.get("ok") for r in results) else (
        "degraded" if actions or errs else "ok")
    if as_json:
        print(json.dumps({"health": health, "actions": actions, "results": results,
                          "unresolved": unresolved, "errors": errs,
                          "files_bad": {p: s["reason"] for p, s in obs["files"].items()
                                        if not s.get("ok")},
                          "checks": {"workflows": {k: v for k, v in obs["workflows"].items()
                                                   if k != "byfile"},
                                     "runs": {k: v for k, v in obs["runs"].items()
                                              if k not in ("running_by_wf",)},
                                     "artifacts": obs["artifacts"], "pages": obs["pages"],
                                     "freshness": obs["freshness"], "beat": obs["beat"]}},
                         ensure_ascii=False, indent=2))
        return health
    bad = {p: s["reason"] for p, s in obs["files"].items() if not s.get("ok")}
    print("=== 自动恢复巡检 %s ===" % iso(obs["now"]))
    print("健康度: %s | 关键文件 %d/%d | 工作流 %d（分省 %d，停用 %d，缺失 %d）" %
          (health, len(CRITICAL) - len(bad), len(CRITICAL),
           obs["workflows"]["total"], obs["workflows"]["prov"],
           len(obs["workflows"]["inactive"]) + len(obs["workflows"]["prov_inactive"]),
           len(obs["workflows"]["missing"])))
    print("分省近 90 分钟 success: %d | 汇聚器运行中: %d | 待汇聚产物: %d（最老 %.1f 分钟）" %
          (obs["runs"]["prov_recent_success"], obs["runs"]["worker_running"],
           obs["artifacts"]["pending"], obs["artifacts"]["oldest_age"] / 60))
    print("最旧数据距今 %.1f 小时 | Pages: %s | 十二回窗口: %s | 深度校验: %s" %
          (obs["freshness"]["worst_age"] / 3600, obs["pages"]["reason"],
           obs["beat"]["in_window"], obs["deep"]))
    for p, r in bad.items():
        print("  [损坏] %-32s %s" % (p, r))
    for e in obs["errors"]:
        print("  [探测异常] %s" % e)
    for r in results:
        print("  [动作] %-10s %-34s %s %s" % (r["kind"], r["target"],
                                             "OK" if r["ok"] else "FAIL", r["detail"][:110]))
    if not results:
        print("  无需恢复动作")
    for u in unresolved:
        print("  [未解决] %s" % u)
    print("结论: %s" % ("存在未解决的关键缺陷" if unresolved else "站点稳定，无缺陷"))
    return health


def write_summary(obs, results, unresolved, health):
    p = os.environ.get("GITHUB_STEP_SUMMARY")
    if not p:
        return
    try:
        with open(p, "a", encoding="utf-8") as f:
            f.write("## 自动恢复巡检 · %s\n\n" % iso(obs["now"]))
            f.write("健康度 **%s**；关键文件 %d/%d 通过；分省工作流 %d/%d；"
                    "待汇聚产物 %d；最旧数据 %.1f 小时。\n\n" %
                    (health, sum(1 for s in obs["files"].values() if s.get("ok")),
                     len(CRITICAL), obs["workflows"]["prov"], PROV_EXPECT,
                     obs["artifacts"]["pending"], obs["freshness"]["worst_age"] / 3600))
            f.write("| 动作 | 目标 | 结果 |\n|---|---|---|\n")
            for r in results:
                f.write("| %s | `%s` | %s %s |\n" % (r["kind"], r["target"],
                        "OK" if r["ok"] else "FAIL", r["detail"][:80]))
            if unresolved:
                f.write("\n**未解决**: %s\n" % "; ".join(unresolved))
    except Exception:
        pass


def self_test():
    """离线演练：注入各类不可挽回故障，验证决策与恢复计划正确。"""
    now = time.time()
    files = {p: {"ok": True, "reason": "ok", "sha": "good-" + p,
                 "size": 10000, "metrics": {"sections": 32, "prov_total": 40000,
                                            "size": 10000}} for p in CRITICAL}
    ledger = {"version": 1, "files": {p: {"sha": "good-" + p, "size": 10000,
                                          "metrics": files[p]["metrics"],
                                          "commit": "HEAD", "at": iso(now)} for p in CRITICAL}}
    base = {"now": now, "files": files,
            "workflows": {"total": 152, "prov": 129, "inactive": [], "missing": [],
                          "prov_inactive": [], "byfile": {}},
            "runs": {"count": 200, "zombies": [], "failures": [],
                     "prov_recent_success": 129, "worker_running": 0, "worker_last": now,
                     "watchdog_last": now, "running_by_wf": {},
                     "recent_dispatch_by_wf": {}, "watchdog_silence": False},
            "artifacts": {"pending": 0, "oldest_age": 0},
            "pages": {"ok": True, "reason": "ok"},
            "freshness": {"ages": {}, "worst_age": 600, "worst_site": "data"},
            "beat": {"in_window": True, "since": 100},
            "errors": [], "stale_sync": [], "deep": True, "head": "HEAD"}

    def clone(**kw):
        import copy
        d = copy.deepcopy(base)
        for k, v in kw.items():
            if isinstance(v, dict) and isinstance(d.get(k), dict):
                d[k].update(v)
            else:
                d[k] = v
        return d

    cases = []
    cases.append(("健康态", clone(), lambda a, u: (len(a) == 0 and not u)))
    bad = clone()
    bad["files"]["data/latest.json"] = {"ok": False, "reason": "结构校验失败",
                                        "sha": "broken", "size": 10, "metrics": {}}
    cases.append(("主站 latest.json 被写坏", bad,
                  lambda a, u: any(x["kind"] == "repair" and x["target"] == "data/latest.json"
                                   for x in a) and not u))
    miss = clone()
    miss["files"]["gd/data/history.json"] = {"ok": False, "reason": "文件缺失",
                                             "sha": None, "size": 0, "metrics": {}}
    cases.append(("子站历史被误删", miss,
                  lambda a, u: any(x["kind"] == "repair" and
                                   x["target"] == "gd/data/history.json" for x in a)))
    stuck = clone(artifacts={"pending": 40, "oldest_age": 1800})
    cases.append(("产物堆积且汇聚器停摆", stuck,
                  lambda a, u: any(x["target"] == "prov-commit-worker.yml" for x in a)))
    stopped = clone()
    stopped["workflows"]["inactive"] = [("build-watchdog.yml", 42),
                                        ("prov-commit-worker.yml", 43)]
    cases.append(("核心工作流被批量停用", stopped,
                  lambda a, u: sum(1 for x in a if x["kind"] == "enable") == 2))
    stale = clone()
    stale["runs"]["prov_recent_success"] = 0
    stale["freshness"]["worst_age"] = 8 * 3600
    stale["freshness"]["worst_site"] = "gd"
    cases.append(("数据停更 8 小时且分省链路失效", stale,
                  lambda a, u: any(x["target"] == "gb-build.yml" for x in a)))
    zom = clone()
    zom["runs"]["zombies"] = [(1, "分省抓取 · 联通 北京"), (2, "分省抓取 · 移动 湖南")]
    cases.append(("僵尸运行占住并发名额", zom,
                  lambda a, u: sum(1 for x in a if x["kind"] == "cancel") == 2))
    pg = clone(pages={"ok": False, "reason": "version.json 不可读"})
    cases.append(("Pages 版本文件不可读", pg,
                  lambda a, u: any(x["kind"] == "rebuild_pages" for x in a)))
    no_ledger = clone()
    no_ledger["files"]["data/latest.json"] = {"ok": False, "reason": "文件缺失",
                                              "sha": None, "size": 0, "metrics": {}}
    a2, u2, _ = decide(no_ledger, {"files": {}}, {"cooldowns": {}}, now)
    cases.append(("基线缺失时不误报成功", no_ledger,
                  lambda a, u, _u=u2: len(_u) > 0))
    # 幂等：已冷却的动作不再生成
    cooled = clone()
    cooled["files"]["sw.js"] = {"ok": False, "reason": "被截断", "sha": "x",
                                "size": 100, "metrics": {}}
    st = {"cooldowns": {"repair:sw.js": now - 60}}
    a3, _, _ = decide(cooled, ledger, st, now)
    cases.append(("冷却期内不重复动作", cooled,
                  lambda a, u, _a=a3: len(_a) == 0))
    ok = True
    for name, obs, check in cases:
        a, u, _ = decide(obs, ledger, {"cooldowns": {}}, now)
        good = check(a, u)
        print("  %-34s %s  动作=%d 未解决=%d" %
              (name, "PASS" if good else "FAIL", len(a), len(u)))
        ok = ok and good
    # 结构契约样本
    samples = [
        (b"{bad json", "data/latest.json", False),
        (json.dumps({"sections": [], "prov_stats": {}, "updated": "x"}).encode(),
         "data/latest.json", False),
        (b"<html></html>", "index.html", False),
        (b"/* x */", "sw.js", False),
    ]
    for raw, path, expect_ok in samples:
        got = validate(path, CRITICAL[path], raw, ledger["files"][path])[0]
        print("  %-34s %s" % ("契约:" + path + " 损坏样本", "PASS" if got == expect_ok else "FAIL"))
        ok = ok and (got == expect_ok)
    print("自测结论:", "全部通过" if ok else "存在失败")
    return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--deep", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--drill", default="", help="只读演练：模拟该文件损坏/丢失")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        return self_test()

    api = Api()
    now = time.time()
    ledger, ledger_src = load_ledger(api)
    status = load_status(api)
    obs = observe(api, ledger, status, now, deep=args.deep)

    if args.drill:
        # 只读演练：在内存里把目标文件标记为不可挽回损坏，推演恢复计划。
        # 绝不写仓库、不改冷却、不派发任何工作流。
        p = args.drill
        if p not in CRITICAL:
            print("[drill] %s 不在关键文件清单内，清单共 %d 项" % (p, len(CRITICAL)))
            return 1
        obs["files"][p] = {"ok": False, "reason": "DRILL 模拟文件被写坏/丢失",
                           "sha": "DRILL-BROKEN", "size": 0, "metrics": {}}
        actions, unresolved, _ = decide(obs, ledger, {"cooldowns": {}}, now)
        good = (ledger.get("files") or {}).get(p) or {}
        print("=== 故障演练（只读，未做任何改动）%s ===" % iso(now))
        print("目标: %s" % p)
        print("已知良好基线 blob: %s (commit %s, 记录于 %s)" %
              (good.get("sha", "<无>"), str(good.get("commit"))[:10], good.get("at")))
        for a in actions:
            print("  [恢复计划] %-12s %-40s %s" %
                  (a["kind"], a["target"], a.get("why") or a.get("reason") or ""))
        print("未解决项: %s" % (unresolved or "无"))
        ok = any(a["kind"] == "repair" and a["target"] == p and
                 a.get("sha") == good.get("sha") for a in actions) and not unresolved
        print("演练结论: %s" % ("可自行恢复" if ok else "无法自行恢复，需人工介入"))
        return 0 if ok else 1

    actions, unresolved, _ = decide(obs, ledger, status, now)

    if args.dry_run:
        report(status, obs, actions, [], unresolved, obs["errors"], as_json=args.json)
        for a in actions:
            print("  [计划] %-12s %-36s %s" % (a["kind"], a["target"], a.get("why") or ""))
        return 0

    results, cool = apply(api, actions, obs, ledger, now)
    led_changed = update_ledger(ledger, obs, now, obs["head"])
    cooldowns = dict(status.get("cooldowns") or {})
    cooldowns.update(cool)
    # 冷却表只保留最近 24 小时，避免状态文件无限膨胀
    cooldowns = {k: v for k, v in cooldowns.items() if now - float(v) < 24 * 3600}
    st = {"version": 1, "last_run": iso(now), "last_run_epoch": now,
          "last_deep": now if obs["deep"] else float(status.get("last_deep") or 0),
          "head": obs["head"], "ledger_source": ledger_src,
          "cooldowns": cooldowns, "actions": results,
          "unresolved": unresolved, "errors": obs["errors"],
          "files_bad": {p: s["reason"] for p, s in obs["files"].items() if not s.get("ok")}}
    blobs = {STATUS: json.dumps(st, ensure_ascii=False, indent=2).encode()}
    if led_changed:
        # 只有主 ledger 本身有效时才把它另存为备份；若本轮是从备份恢复的，
        # 绝不能把损坏的主版本覆盖掉唯一完好的备份。
        if ledger_src == LEDGER:
            try:
                cur = api.blob(LEDGER)
                if cur and cur.get("raw"):
                    blobs[LEDGER_BAK] = cur["raw"]
            except Exception:
                pass
        blobs[LEDGER] = json.dumps(ledger, ensure_ascii=False, indent=2).encode()
    # 写节流：完全健康且无动作时，每小时才落一次状态心跳。
    # 避免每 10 分钟制造一个提交、与分省/派生同步抢 HEAD，进一步降低写冲突。
    need_write = (bool(results) or bool(unresolved) or bool(obs["errors"]) or
                  led_changed or now - float(status.get("last_run_epoch") or 0) >= 3600)
    if need_write:
        try:
            api.put(blobs=blobs, message="chore(autorecover): 巡检 %s（动作 %d，未解决 %d）" %
                    (iso(now), len(results), len(unresolved)))
        except Exception as e:
            print("[warn] 状态写入失败（不影响本轮恢复动作）: %s" % str(e)[:160], flush=True)
            obs["errors"].append("状态写入失败: %s" % str(e)[:120])
    else:
        print("[状态] 健康且无动作，本轮跳过状态写入（每小时一次心跳）", flush=True)

    health = report(st, obs, actions, results, unresolved, obs["errors"], as_json=args.json)
    write_summary(obs, results, unresolved, health)
    return 1 if unresolved else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("[fatal] 自动恢复脚本异常: %s" % str(exc)[:400], flush=True)
        raise
