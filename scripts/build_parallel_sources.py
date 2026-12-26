#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V22 四仓库并联线路清单：把四个站点加速仓库挂到主站与三个子站。

背景：
  .github/autorecover/prov-sources.json 里的四个加速仓库（移动/联通/电信/广电）
  原先只用于分省抓取并行（上传 artifact），主仓库汇聚器把产物映射回四站点。
  用户要求「并联运行四个关联子仓库，将子仓库并行至用户主站点和子站点」，
  即让这四个仓库也成为前端数据/更新包的并联线路，加速打开与载入速度。

本脚本生成仓库根 parallel-sources.json（四站共用、长效缓存）：
  lines  = 主仓 3 条线路 + 8 条镜像线路（4 仓库 × jsDelivr/raw @mirror 分支）
  sites  = 四站点 → 对应加速仓库、数据前缀、可用镜像线路
  race   = 并联竞速白名单与并发上限
  cache  = 长效缓存映射台账口径
镜像仓库的 mirror 分支由 scripts/sync_parallel_mirrors.py 维护，目录结构与
主仓一致（<dir>data/updates/...），因此线路 base 可直接拼接页面相对路径。

用法：
    python3 scripts/build_parallel_sources.py           # 生成（内容不变不重写）
    python3 scripts/build_parallel_sources.py --check  # 只校验
"""
import argparse
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG = os.path.join(ROOT, ".github", "autorecover", "prov-sources.json")
OUT = os.path.join(ROOT, "parallel-sources.json")
VERSION = 22

# 站点 key（与 prov-sources.json 一致）→ 子站目录 / 数据前缀
SITES = {
    "mobile": {"dir": "", "name": "主站·中国移动"},
    "unicom": {"dir": "lt/", "name": "子站·中国联通"},
    "telecom": {"dir": "dx/", "name": "子站·中国电信"},
    "gb": {"dir": "gd/", "name": "子站·中国广电"},
}
MAIN_REPO = "rdtscx/tariff"
MAIN_BASE = "https://rdtscx.github.io/tariff/"

# V30 ghfast.top 数据加速线路（兼容 v22 协议，扩展 ghfast 字段）
# ghfast.top 是 gh-proxy 系 GitHub 文件代理，URL 规则为
#   https://ghfast.top/<原始 GitHub URL>
# 支持 raw.githubusercontent.com / github.com / gist 的文件与克隆；
# **不支持** rdtscx.github.io（GitHub Pages）页面本身，因此不能作为 HTML
# 导航线路，只能作为数据/更新包/清单线路的加速旁路：
#   · 主仓 main：version.json / latest.json / history.json / 更新包 / 哈希清单
#   · 四个加速仓 mirror：与 mirror-<site> 共享同一份 parallel.json files 台账
# 第三方公益代理不保证 CORS、稳定性与内容可信，前端必须「探测准入 + JSON 结构
# 校验 + sha256 完整性校验 + 失败自动降级」，且优先级低于 Pages/jsDelivr/raw。
GHFAST_PREFIX = "https://ghfast.top/"
GHFAST_UPSTREAM = "https://raw.githubusercontent.com/"
GHFAST = {
    "prefix": GHFAST_PREFIX,
    "upstream": GHFAST_UPSTREAM,
    "enabled": True,
    "probe_ms": 3500,
    "note": "仅代理 raw.githubusercontent.com 文件；不承载 Pages HTML；探测准入+sha256校验+失败降级",
}

# V23 主仓 ↔ 加速仓库关联口径：镜像分支实际承载的核心小文件（相对 data/）。
# 由 sync_parallel_mirrors.py 逐轮同步，并写入镜像 parallel.json 的 files 台账；
# line-router.js 只对「白名单 ∩ 台账」竞速，绝不向镜像发必定 404 的请求。
MIRROR_FILES = [
    "data/latest.json",
    "data/announce.json",
    "data/hpacks/manifest.json",
    "data/updates/manifest.json",
]
MAX_MIRROR_BYTES = 512 * 1024

RACE = {
    "max": 4,
    "probe_ms": 4000,
    # 只对这些「打开站点就要载入 / 体积大」的资源做并联竞速，
    # 其余请求沿用原有顺序降级，避免无谓的多线流量。
    # V23：实际是否发往镜像还要看 parallel.json 的 files 台账（见 matchMirrors）。
    "whitelist": [
        "\\.json\\.gz$",                    # 新数据压缩包（更新包）
        "(^|/)latest\\.json$",
        "(^|/)history\\.json$",
        "(^|/)hist_full\\.json$",
        "(^|/)qindex\\.json$",
        "(^|/)announce\\.json$",
        "(^|/)hpacks/manifest\\.json$",
        "(^|/)updates/manifest\\.json$",
    ],
}
CACHE = {
    "name_prefix": "tariff-site-v",
    "map_key": "tariffParallelMap.v1:",
    "long_lived": True,
    "pack_state_dir": "data/updates/.pack-state/",
    "note": "CacheStorage 长效保留；本地台账只作映射索引，不删除缓存条目",
}


def read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def atomic_write(path, text):
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            if f.read() == text:
                return False
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)
    return True


def build():
    cfg = read_json(CONFIG) or {}
    repos = cfg.get("sites") or {}
    lines = [
        {"id": "github", "base": MAIN_BASE, "kind": "pages", "repo": MAIN_REPO,
         "branch": "main", "site": "*", "paths": [""], "primary": True},
        {"id": "cdn", "base": "https://cdn.jsdelivr.net/gh/%s@main/" % MAIN_REPO,
         "kind": "jsdelivr", "repo": MAIN_REPO, "branch": "main", "site": "*", "paths": [""]},
        {"id": "raw", "base": "https://raw.githubusercontent.com/%s/main/" % MAIN_REPO,
         "kind": "raw", "repo": MAIN_REPO, "branch": "main", "site": "*", "paths": [""]},
    ]
    ghfast_lines = [{
        "id": "ghfast", "repo": MAIN_REPO, "branch": "main", "site": "*",
        "kind": "ghfast", "base": GHFAST_PREFIX + GHFAST_UPSTREAM + MAIN_REPO + "/main/",
        "paths": [""], "probe": "version.json", "peer": "raw",
    }]
    sites = {}
    for key, meta in SITES.items():
        repo = repos.get(key) or ""
        d = meta["dir"]
        own = []
        for kind, base in (
            ("jsdelivr", "https://cdn.jsdelivr.net/gh/%s@mirror/" % repo),
            ("raw", "https://raw.githubusercontent.com/%s/mirror/" % repo),
        ):
            lid = "mirror-" + key + ("" if kind == "jsdelivr" else "-raw")
            line = {"id": lid, "base": base, "kind": kind, "repo": repo,
                    "branch": "mirror", "site": key,
                    "paths": [d + "data/"],
                    "probe": d + "parallel.json"}
            lines.append(line)
            own.append(lid)
        # ghfast 镜像线路与 mirror-<site> 共享 files 台账，避免重复维护能力集
        gh_id = "ghfast-" + key
        ghfast_lines.append({
            "id": gh_id, "repo": repo, "branch": "mirror", "site": key,
            "kind": "ghfast", "base": GHFAST_PREFIX + GHFAST_UPSTREAM + repo + "/mirror/",
            "paths": [d + "data/"], "probe": d + "parallel.json",
            "peer": "mirror-" + key,
        })
        sites[key] = {
            "dir": d, "name": meta["name"], "repo": repo,
            "data_prefix": d + "data/", "lines": own,
            "ghfast_line": gh_id,
            "manifest": d + "data/updates/manifest.json",
            "pack_dir": d + "data/updates/",
            "mirror_files": [d + x for x in MIRROR_FILES],
            "url": MAIN_BASE + d,
            "framework_bundle": "site-bundle.zip",
            "shell_cache": "tariff-site-v32",
        }
    bundle = read_json(os.path.join(ROOT, "site-bundle.json")) or {}
    ghfast = dict(GHFAST)
    ghfast["lines"] = ghfast_lines
    return {
        "v": VERSION,
        "note": "四站点加速仓库并联线路；镜像分支由 parallel-mirror-sync 自动维护；ghfast.top 为可选数据加速旁路",
        "main_repo": MAIN_REPO,
        "lines": lines,
        "ghfast": ghfast,
        "sites": sites,
        "race": RACE,
        "cache": CACHE,
        "mirror_files": MIRROR_FILES,
        "max_mirror_bytes": MAX_MIRROR_BYTES,
        "bundle": {
            "file": bundle.get("file", "site-bundle.zip"),
            "hash": bundle.get("hash", ""),
            "size": bundle.get("size", 0),
            "version_file": "bundle-version.json",
            "shell_cache": "tariff-site-v32",
            "long_lived": True,
            "note": "四站整体框架长效缓存包：首次打开流式解压落盘，之后仅载入流式增量压缩包",
        },
    }


def check(payload):
    errs = []
    if not isinstance(payload, dict) or payload.get("v") != VERSION:
        return ["parallel-sources.json 版本异常"]
    lines = payload.get("lines") or []
    by_id = {x.get("id"): x for x in lines if isinstance(x, dict)}
    for x in ("github", "cdn", "raw"):
        if x not in by_id:
            errs.append("缺主仓线路 " + x)
    cfg = read_json(CONFIG) or {}
    for key, repo in (cfg.get("sites") or {}).items():
        own = [x for x in lines if x.get("repo") == repo and x.get("branch") == "mirror"]
        if len(own) != 2:
            errs.append("%s 镜像线路数异常 (%d)" % (key, len(own)))
        if not all(x.get("base", "").startswith("https://") for x in own):
            errs.append("%s 镜像线路 base 非法" % key)
    sites = payload.get("sites") or {}
    for key in SITES:
        s = sites.get(key) or {}
        if not s.get("manifest") or not s.get("lines"):
            errs.append("%s 站点映射不完整" % key)
        if not s.get("mirror_files") or len(s["mirror_files"]) != len(MIRROR_FILES):
            errs.append("%s 镜像文件台账口径缺失" % key)
    if not (payload.get("race") or {}).get("whitelist"):
        errs.append("缺竞速白名单")
    if not (payload.get("cache") or {}).get("long_lived"):
        errs.append("长效缓存标记缺失")
    gh = payload.get("ghfast") or {}
    gh_lines = gh.get("lines") or []
    if not (gh.get("enabled") and gh.get("prefix") == GHFAST_PREFIX
            and gh.get("upstream") == GHFAST_UPSTREAM):
        errs.append("ghfast 加速配置缺失或前缀非法")
    if len(gh_lines) != 1 + len(SITES):
        errs.append("ghfast 线路数异常 (%d)" % len(gh_lines))
    for gl in gh_lines:
        if not str(gl.get("base", "")).startswith(GHFAST_PREFIX + GHFAST_UPSTREAM):
            errs.append("ghfast 线路 base 非法: %s" % gl.get("id"))
        if gl.get("kind") != "ghfast":
            errs.append("ghfast 线路 kind 异常: %s" % gl.get("id"))
    return errs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    payload = build()
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True) + "\n"
    if a.check:
        cur = read_json(OUT)
        errs = check(cur) if cur else ["parallel-sources.json 不存在"]
        if cur != payload:
            errs.append("清单与配置不同源，需重新生成")
        for e in errs:
            print("[parallel-sources] FAIL", e)
        print("[parallel-sources]", "校验通过" if not errs else "校验失败 %d 项" % len(errs))
        return 1 if errs else 0
    changed = atomic_write(OUT, text)
    print("[parallel-sources]", "已生成" if changed else "内容不变，未重写",
          "| 线路", len(payload["lines"]), "| 站点", len(payload["sites"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
