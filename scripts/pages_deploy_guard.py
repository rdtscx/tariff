#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Pages 部署保底：线上站点派生文件落后于 main 时补一次 Pages 构建。

背景：仓库自动提交密集时，GitHub Pages 的 legacy 构建会频繁出现
"Page build failed."（duration=0 的排队冲突）。恢复器只检查「最新 build
是否 errored」；若某次较早的 build 恰好 built，之后的新提交构建全部失败，
最新 build 看起来健康、线上内容却停在旧 commit，恢复器不会察觉。实测
18:00 轮次入库后线上四站 manifest 均落后 1 条，直到手动 POST /pages/builds
才追平。

本脚本挂在主仓库活跃的 auto-recover 自愈链上，比较线上与 main 的四站
manifest（count + version）；只在确实落后、且没有正在排队/构建的 Pages
build 时补发一次构建。不改任何数据，schedule 正常时不做任何事。

用法（GitHub Actions）:
  GH_TOKEN=<跨仓库 PAT> python3 scripts/pages_deploy_guard.py
"""
import json
import os
import sys
import time
import urllib.request

API = "https://api.github.com"
SITE = "https://rdtscx.github.io/tariff/"
RAW = "https://raw.githubusercontent.com/rdtscx/tariff/main/"
MAIN = os.environ.get("GITHUB_REPOSITORY") or "rdtscx/tariff"
TOKEN = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or ""
UA = "pages-deploy-guard"
MANIFESTS = ("data/hpacks/manifest.json", "lt/data/hpacks/manifest.json",
             "dx/data/hpacks/manifest.json", "gd/data/hpacks/manifest.json",
             # __V31_PROGRESS_FIX：框架/前端修复只改 HTML 与脚本，四站日包清单不变；
             # 只用日包清单判定会导致这类发布永久落后线上，故一并比对框架版本哈希。
             "framework.json")
BUSY = ("queued", "building")


def http(url, method="GET", body=None, api=False):
    data = json.dumps(body).encode() if body is not None else None
    h = {"User-Agent": UA}
    if api:
        h.update({"Authorization": "Bearer " + TOKEN,
                 "Accept": "application/vnd.github+json",
                 "Content-Type": "application/json"})
    q = urllib.request.Request(url, data=data, method=method, headers=h)
    with urllib.request.urlopen(q, timeout=60) as r:
        b = r.read()
        return json.loads(b) if b else {}


def signature(obj, path=""):
    if not isinstance(obj, dict):
        return None
    if path == "framework.json":
        return obj.get("hash")
    return (obj.get("count"), obj.get("version"))


def stale():
    """返回线上与 main 签名不一致的清单 / 框架版本。"""
    out = []
    for p in MANIFESTS:
        try:
            live = http(SITE + p + "?x=%d" % int(time.time()))
            head = http(RAW + p + "?x=%d" % int(time.time()))
        except Exception as e:
            print("  [warn] %s 读取失败：%s" % (p, str(e)[:120]))
            continue
        if signature(live, p) != signature(head, p):
            out.append(p)
            print("  %s 线上=%s main=%s 落后" % (p, signature(live, p), signature(head, p)))
    return out


def main():
    if not TOKEN:
        print("[Pages保底] 缺失令牌，跳过")
        return 0
    bad = stale()
    if not bad:
        print("[Pages保底] 四站日包清单与框架版本均与 main 一致，无需重建")
        return 0
    try:
        b = http(API + "/repos/" + MAIN + "/pages/builds/latest", api=True)
        st = b.get("status")
        if st in BUSY:
            print("[Pages保底] 已有 Pages 构建 %s，等待其完成" % st)
            return 0
        print("[Pages保底] 最新构建状态 %s，落后 %d 个清单，补发一次 Pages 构建"
              % (st, len(bad)))
        http(API + "/repos/" + MAIN + "/pages/builds", method="POST", body={}, api=True)
        print("[Pages保底] 已请求重建 Pages")
    except Exception as e:
        print("  [warn] Pages 构建补发失败：%s" % str(e)[:160])
    return 0


if __name__ == "__main__":
    sys.exit(main())
