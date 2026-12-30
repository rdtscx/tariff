#!/usr/bin/env python3
"""每次主站/子站内容更新时，主动缓存一次「当前四站点所有内容」并生成压缩包。

产出（仓库根，随 main 发布，用户可从关于页直接拉取）：
  site-bundle.zip    可离线部署的本地框架包：四站 HTML/SW/共享脚本 +
                     四站当前核心数据（latest、近 7 天历史、抓取状态、更新包清单）
  site-bundle.json   本次缓存的清单：包哈希（内容 SHA-256 前 8 位，参考 tc
                     gen-hash.js 的计算与补齐方式）、文件数、体积、四站版本，
                     以及「当前四站点所有内容」的完整文件索引（路径 + 大小 + 前 8 位哈希）。

设计要点：
  - 哈希输入是「有序相对路径 + 内容 SHA-256」序列，补齐成 8 位十六进制；
    包本身不参与自身哈希，故脚本可重复运行且幂等。
  - 不把 31 省大分片、hist/qd 详情、10MB 级 .json.gz 更新包塞进 zip：
    这些由站点自身的增量更新包机制拉取，避免每轮更新重打几十 MB 撑爆仓库。
  - 先写临时文件再原子替换，失败不留半个包。

用法：
    python3 scripts/build_site_bundle.py
"""
import datetime
import hashlib
import json
import os
import sys
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_ZIP = "site-bundle.zip"
OUT_META = "site-bundle.json"
OUT_VER = "bundle-version.json"
SITE_DIRS = {"mobile": "", "unicom": "lt/", "telecom": "dx/", "gb": "gd/"}

# 打进压缩包的框架文件
FRAMEWORK = [
    "index.html", "sw.js", "line-router.js", "update-client.js", "ppack-client.js", "prefetch.js",
    "content-cache.js", "framework-guard.js", "history-pack-client.js",
    "parallel-sites.js", "bundle-unzip.js", "bundle-client.js", "refresh-gate.js",
    "url-lock.js", "stream-hash-client.js",
    "html-setters-polyfill.js", "template-for-polyfill.js", "partial-stream.js",
    "hot-patch-client.js", "live-patch-client.js", "hot-patch.json",
    "hotpatch/hist-signature.js",
    "manifest.json", "version.json", "nav.html", "_headers",
    "logo.png",
    "lt/index.html", "lt/sw.js", "lt/version.json", "lt/unicom_logo.webp",
    "dx/index.html", "dx/sw.js", "dx/version.json", "dx/telecom_logo.webp",
    "gd/index.html", "gd/sw.js", "gd/version.json", "gd/gb_logo.webp",
]
# 打进压缩包的「当前核心数据」（相对站点目录）
CORE_DATA = [
    "data/latest.json", "data/history_recent.json", "data/history_version.json",
    "data/fetch_status.json", "data/fetch_eta.json", "data/announce.json", "data/updates/manifest.json",
    "data/hpacks/manifest.json",
]
# 内容索引扫描范围：四站 data/ 全部文件 + 框架文件
SCAN_SKIP_SUFFIX = {".pyc", ".tmp", ".log"}


def relpath(p):
    return os.path.relpath(p, ROOT).replace(os.sep, "/")


def digest8(raw):
    return hashlib.sha256(raw).hexdigest()[:8]


def normalize_html(raw):
    """包哈希对 HTML 里的版本号回填补齐为占位符（与 tc gen-hash.js 同一思路），
    这样「写版本号 → 包哈希变 → 版本号变」的自引用循环被彻底打断，脚本幂等。"""
    import re
    s = raw.decode("utf-8", "replace")
    s = re.sub(r'data-fw-hash="[0-9a-f]{8}"', 'data-fw-hash="__FRAMEWORK_HASH__"', s)
    s = re.sub(r'id="fwHash">[0-9a-f]{8}<', 'id="fwHash">__FRAMEWORK_HASH__<', s)
    s = re.sub(r'data-bundle-hash="[0-9a-f]{8}"', 'data-bundle-hash="__BUNDLE_HASH__"', s)
    return s.encode("utf-8")


def content_index():
    """当前四站点所有内容的完整索引：路径 / 大小 / 内容哈希前 8 位。"""
    items = []
    for root, dirs, files in os.walk(ROOT):
        dirs[:] = [d for d in dirs if d not in (".git", "__pycache__", "scripts",
                                                  ".github", "pipelines", "snapshots")]
        rp = relpath(root)
        # 只索引站点框架与四站 data/
        if rp == ".":
            # 排除三个自生成文件（framework.json / site-bundle.json / site-bundle.zip），
            # 否则「写版本号 → 索引变化 → 包哈希变化 → 版本号变化」会自引用循环。
            keep = [f for f in files if f in FRAMEWORK and "/" not in f]
        elif reldir_is_data(rp):
            keep = [f for f in files if os.path.splitext(f)[1].lower() not in SCAN_SKIP_SUFFIX]
        else:
            continue
        for fn in sorted(keep):
            p = os.path.join(root, fn)
            if not os.path.isfile(p):
                continue
            r = relpath(p)
            try:
                raw = open(p, "rb").read()
            except OSError:
                continue
            norm = normalize_html(raw) if r.endswith(".html") else raw
            items.append({"path": r, "size": len(norm), "hash": digest8(norm)})
    items.sort(key=lambda x: x["path"])
    return items


def reldir_is_data(rp):
    """rp 是 <站点>/data/... 或 data/..."""
    if rp == "data" or rp.startswith("data/"):
        return True
    for d in ("lt", "dx", "gd"):
        if rp == d + "/data" or rp.startswith(d + "/data/"):
            return True
    return False


def put_deterministic(z, rel, raw):
    """确定性写入：固定时间戳/权限，保证内容不变时 zip 字节完全一致，
    否则每次重打都产生一次新提交并反复触发 bundle-sync 工作流。"""
    zi = zipfile.ZipInfo(rel, date_time=(1980, 1, 1, 0, 0, 0))
    zi.compress_type = zipfile.ZIP_DEFLATED
    zi.external_attr = 0o644 << 16
    zi.create_system = 3
    z.writestr(zi, raw, compresslevel=9)


def pack_files():
    files = []
    for f in FRAMEWORK:
        if os.path.isfile(os.path.join(ROOT, f)):
            files.append(f)
    for d in SITE_DIRS.values():
        for f in CORE_DATA:
            r = d + f
            if os.path.isfile(os.path.join(ROOT, r)):
                files.append(r)
    return sorted(set(files))


def main():
    now = datetime.datetime.now(datetime.timezone.utc)
    files = pack_files()
    idx = content_index()

    tmp = os.path.join(ROOT, OUT_ZIP + ".tmp")
    h = hashlib.sha256()
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        for rel in files:
            raw = open(os.path.join(ROOT, rel), "rb").read()
            # HTML 里的版本号回填位统一替换为占位符后再入包：
            # 否则「重算版本号 → zip 字节变 → size 变 → 版本号又变」会自引用死循环。
            packed = normalize_html(raw) if rel.endswith(".html") else raw
            put_deterministic(z, rel, packed)
            # 包哈希：有序「路径 + 内容哈希」序列，补齐 8 位
            h.update(rel.encode("utf-8"))
            h.update(b"\0")
            h.update(digest8(packed).encode("ascii"))
            h.update(b"\n")
        readme = (
            "# 资费监控 · 四站点本地框架包\n\n"
            "本包由 scripts/build_site_bundle.py 在每次站点/业务更新时自动生成，\n"
            "内含主站与 lt/dx/gd 三个子站的完整前端框架与当前核心数据，\n"
            "解压后直接用任意静态服务器托管根目录即可离线查看：\n\n"
            "    python3 -m http.server 8080\n\n"
            "历史详情分片、省分大快照与增量更新包（data/updates/*.json.gz）\n"
            "未打入本包，联网时页面会按站点自身机制自动补齐。\n"
            "包内 HTML 的版本号位置统一为 __FRAMEWORK_HASH__ 占位符，保证打包幂等；\n"
            "本地部署时版本守卫不生效，联网部署由 bundle-sync 工作流自动补齐版本号。\n"
            "完整内容索引见 site-bundle.json 的 contents 字段。\n"
        )
        put_deterministic(z, "怎么用.txt", readme.encode("utf-8"))
        h.update(b"\0readme\0")
    os.replace(tmp, os.path.join(ROOT, OUT_ZIP))
    size = os.path.getsize(os.path.join(ROOT, OUT_ZIP))

    meta = {
        "file": OUT_ZIP,
        "hash": h.hexdigest()[:8],
        "size": size,
        "files": len(files) + 1,
        "generated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "sites": {},
        "contents": idx,
    }
    # 幂等：内容没变就沿用旧时间戳，避免每次运行都产生一次「伪更新」
    old_meta_path = os.path.join(ROOT, OUT_META)
    if os.path.isfile(old_meta_path):
        try:
            old = json.load(open(old_meta_path, encoding="utf-8"))
            if (old.get("hash") == meta["hash"] and old.get("size") == meta["size"]
                    and old.get("contents") == meta["contents"]):
                meta["generated_at"] = old.get("generated_at", meta["generated_at"])
        except Exception:
            pass
    for key, d in SITE_DIRS.items():
        p = os.path.join(ROOT, d + "data/latest.json")
        updated = ""
        if os.path.isfile(p):
            try:
                updated = json.load(open(p, encoding="utf-8")).get("updated", "")
            except Exception:
                pass
        meta["sites"][key] = {"updated": updated,
                              "files": sum(1 for x in idx
                                           if x["path"].startswith(d + "data/") or
                                           (d == "" and x["path"].startswith("data/")))}
    payload = (json.dumps(meta, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    with open(os.path.join(ROOT, OUT_META), "wb") as f:
        f.write(payload)
    # 独立的框架版本指纹文件（参考 tc/version.json）：不参与 zip 与自身哈希计算，
    # 彻底避免「写指纹 → 指纹变化」的自引用循环，供 SW/bundle-client 静默比对。
    fw = {}
    fp = os.path.join(ROOT, "framework.json")
    if os.path.isfile(fp):
        try:
            fw = json.load(open(fp, encoding="utf-8"))
        except Exception:
            pass
    ver = {
        "bundle_hash": meta["hash"],
        "hash": fw.get("hash", ""),
        "version": fw.get("ver", now.strftime("%Y%m%dT%H%M%S")),
        "updatedAt": fw.get("ts", now.strftime("%Y-%m-%d %H:%M:%S")),
        "note": "四站整体框架长效缓存包：首次打开流式解压 site-bundle.zip 落盘，之后仅载入流式增量压缩包",
        "files": meta["files"],
        "size": size,
        "sites": meta["sites"],
    }
    vpayload = (json.dumps(ver, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    vp = os.path.join(ROOT, OUT_VER)
    if not (os.path.isfile(vp) and open(vp, "rb").read() == vpayload):
        with open(vp, "wb") as f:
            f.write(vpayload)
    print("[bundle] %s %d 文件 %.1f KB | 包哈希 %s | 内容索引 %d 项" %
          (OUT_ZIP, meta["files"], size / 1024, meta["hash"], len(idx)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
