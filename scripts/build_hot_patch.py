#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成热补丁清单 hot-patch.json。

目录 hotpatch/ 下的每个 .js 都是一个函数级热补丁：脚本自行调用
window.__tariffHot.patch(id, fn) 替换某个纯函数的实现，不碰 DOM 结构。
本脚本按文件内容算出 sha256 写进清单，客户端下载后先校验哈希再执行，
哈希不一致（缓存串味、内容被改）则直接丢弃。

没有 hotpatch/ 目录或目录为空时，输出空清单 —— 通道存在但不产生任何行为。
"""
import hashlib
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "hotpatch")
OUT = os.path.join(ROOT, "hot-patch.json")


def main():
    patches = []
    if os.path.isdir(SRC):
        for name in sorted(os.listdir(SRC)):
            if not name.endswith(".js"):
                continue
            path = os.path.join(SRC, name)
            with open(path, "rb") as f:
                data = f.read()
            patches.append({
                "id": name[:-3],
                "file": "hotpatch/" + name,
                "hash": hashlib.sha256(data).hexdigest(),
                "version": hashlib.sha256(data).hexdigest()[:8],
            })
    manifest = {"v": 1, "count": len(patches), "patches": patches}
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
        f.write("\n")
    print("[hot-patch] %d 个补丁 -> %s" % (len(patches), OUT))
    return 0


if __name__ == "__main__":
    sys.exit(main())
