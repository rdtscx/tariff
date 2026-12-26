#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V22/V23 四仓库并联镜像同步：把主仓数据压进各自加速仓库的 mirror 分支。

主仓与三个子站的 data/updates/manifest.json 指向「一天一份」的 gzip 更新包，
前端打开框架站点时会流式载入最新包并写入长效缓存。把这份包与清单同步到
四个加速仓库的 mirror 分支后，四个仓库即成为真实可用的并联数据线路：
  rdtscx/tariff-yidong     @mirror → data/          （主站 mobile）
  rdtscx/tariff-liantong   @mirror → lt/data/       （子站 unicom）
  rdtscx/tariff-dianxin    @mirror → dx/data/       （子站 telecom）
  rdtscx/tariff-guangdian  @mirror → gd/data/       （子站 gb）

目录结构与主仓一致，line-router.js 可直接用 <线路 base> + <页面相对路径> 取包。
mirror 分支为单提交孤儿分支（每次 amend + force-with-lease），不会像常规提交
那样把每轮 8MB 包永久累积进 Git 历史。

V23 关联逻辑修复
----------------
此前镜像只放「当天更新包 + manifest」，但竞速白名单里还有 latest / history /
hist_full / qindex / announce / hpacks manifest —— 这些在镜像上全是 404，
前端每次竞速都会向镜像发出必定失败的请求。现在：
  1) 同步 parallel-sources.json 声明的 mirror_files（小核心数据，带体积上限）
     与当天更新包，路径与主仓一致；
  2) 镜像 parallel.json 写入 files 台账（相对 /tariff/ 的路径 → 大小/指纹）
     与整体 fingerprint，主仓前端据此只对「白名单 ∩ 台账」竞速；
  3) 幂等判断改用整体 fingerprint：任一核心数据或包变化都会触发同步，
     不再只看当天包 rev；镜像 rev 落后主仓的静默失效不会再发生。

幂等：fingerprint 不变不产生任何提交。
令牌：GH_TOKEN 或 TARIFF_CROSS_TOKEN（需具备四个加速仓库的写权限）。

用法：
    python3 scripts/sync_parallel_mirrors.py --apply
    python3 scripts/sync_parallel_mirrors.py --check   # 只读 HTTP 校验四线路指纹
"""
import argparse
import base64
import datetime
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCES = os.path.join(ROOT, "parallel-sources.json")
TOKEN = os.environ.get("GH_TOKEN") or os.environ.get("TARIFF_CROSS_TOKEN") or ""


def read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def git(args, cwd=None, check=True):
    # GitHub git-over-HTTPS 只认 Basic（bearer 会返回 invalid credentials）；
    # x-access-token:<PAT> 的 base64 对 classic / fine-grained PAT 都通用。
    basic = base64.b64encode(("x-access-token:" + TOKEN).encode()).decode()
    cmd = ["git", "-c", "http.extraheader=AUTHORIZATION: basic " + basic] + list(args)
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=900)
    if check and r.returncode != 0:
        raise RuntimeError("git %s 失败: %s" % (" ".join(args[:3]), (r.stderr or r.stdout)[:300]))
    return r


def url_get(url, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": "tariff-parallel-mirror"})
    last = None
    for _ in range(2):          # raw/CDN 偶发抖动，重试一次再判失败
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:
            last = e
    raise last


def sha_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()[:16]


def expected(site_key, meta, cfg):
    """主仓该站当前应有的镜像状态：包 + 小核心数据 + files 台账 + 整体指纹。"""
    mpath = os.path.join(ROOT, meta["manifest"])
    m = read_json(mpath)
    if not isinstance(m, dict) or not m.get("packages"):
        return None
    p = m["packages"][0]
    pack_path = os.path.join(ROOT, meta["pack_dir"], os.path.basename(p["file"]))
    if not os.path.isfile(pack_path):
        return None

    limit = int(cfg.get("max_mirror_bytes") or 512 * 1024)
    paths = {}
    # ① 小核心数据：体积可控才镜像，避免把 history/hist_full/qindex 推到四个仓库
    for rel in meta.get("mirror_files") or []:
        src = os.path.join(ROOT, rel)
        if os.path.isfile(src) and os.path.getsize(src) <= limit:
            paths[rel] = src
    # ② 当天更新包（gz）：流式载入的主角，不受小文件体积上限约束
    pack_rel = os.path.join(meta["dir"], "data", "updates",
                            os.path.basename(p["file"])).replace(os.sep, "/")
    paths[pack_rel] = pack_path
    # ③ manifest 已在 mirror_files 中，确保与包同源
    files = {rel: {"bytes": os.path.getsize(src), "sha": sha_of(src)}
             for rel, src in paths.items()}

    mesh = read_json(os.path.join(ROOT, "peer-mesh.json")) or {}
    ledger_rev = str(mesh.get("ledger_rev") or "")
    mesh_rev = str(mesh.get("mesh_rev") or "")
    state = {
        "v": 24, "site": site_key, "repo": meta["repo"],
        "rev": str(p.get("rev") or ""), "pack": os.path.basename(p["file"]),
        "bytes": os.path.getsize(pack_path),
        "version": str(m.get("version") or ""),
        "ledger_rev": ledger_rev, "mesh_rev": mesh_rev,
        "at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "files": files,
    }
    base = dict(state)
    base.pop("at", None)          # 时间戳不参与指纹，内容不变即幂等
    state["fingerprint"] = hashlib.sha256(
        json.dumps(base, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()[:24]
    return state, m, pack_path, paths


def remote_state(line, probe, lines=None):
    """读镜像分支上的 parallel.json（只读，无需克隆）。

    V23 关联修复：raw.githubusercontent 对已存在文件有分钟级 CDN 缓存，
    同步刚推完就校验会读到「旧台账」→ 误判落后 → 重复派发/重复推送。
    优先走 GitHub Contents API 的权威内容（不受边缘缓存影响），令牌不可用
    或 API 抖动时再降级 raw，保证关联判定始终基于真值。
    """
    repo = line.get("repo") or ""
    if TOKEN and repo:
        try:
            api = ("https://api.github.com/repos/%s/contents/%s?ref=mirror&_t=%d"
                   % (repo, probe, int(time.time())))
            req = urllib.request.Request(api, headers={
                "Authorization": "Bearer " + TOKEN,
                "Accept": "application/vnd.github+json",
                "User-Agent": "tariff-parallel-mirror"})
            with urllib.request.urlopen(req, timeout=30) as r:
                d = json.loads(r.read().decode("utf-8", "replace"))
            return json.loads(base64.b64decode(d["content"]).decode("utf-8", "replace"))
        except Exception:
            pass
    try:
        raw_line = next((x for x in lines if x.get("kind") == "raw"
                         and x.get("repo") == repo), None)
        raw_base = (raw_line["base"].replace("@mirror/", "/mirror/")
                    if raw_line else
                    line["base"].replace("cdn.jsdelivr.net/gh/", "raw.githubusercontent.com/")
                                 .replace("@mirror/", "/mirror/"))
        raw = url_get(raw_base + probe + "?_t=" + str(int(time.time())))
        return json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return None


def sync_site(site_key, meta, cfg, lines, apply_mode):
    exp = expected(site_key, meta, cfg)
    if not exp:
        print("[parallel-mirror] %s 主仓清单/包不可读，跳过" % site_key)
        return False, "主仓清单不可读"
    state, manifest, pack_path, paths = exp
    line = next((x for x in lines if x.get("id") == meta["lines"][0]), None)
    if not line:
        return False, "线路配置缺失"
    cur = remote_state(line, line.get("probe") or "parallel.json", lines)
    # V24 防回退保护：若镜像上的数据版本新于本工作副本（本地尚未对齐最新运营提交），
    # 拒绝用旧包覆盖加速仓，避免全量抓取期间把线上新数据回退。
    def _vnum(x):
        return "".join(c for c in str(x or "") if c.isdigit())[:14]
    # V30 防回退解耦：数据包拒绝回退，但五仓哈希清单（stream-hashes.txt /
    # peer-mesh.json）属于关联元数据，必须同步到最新，否则加速仓持有过期清单
    # 会导致前端按旧 rev 重复下发/误判，五仓关联断链。
    ledger_only = False
    if cur and _vnum(cur.get("version")) > _vnum(manifest.get("version")):
        print("[parallel-mirror] %s 镜像数据新于主仓工作副本（镜像 %s > 本地 %s），仅同步清单不回退数据包"
              % (site_key, cur.get("version"), manifest.get("version")))
        if not apply_mode:
            return True, "本地主仓工作副本落后，跳过本轮镜像校验"
        ledger_only = True
    # V23：整体指纹一致才算同步完成；旧台账没有 fingerprint，必然触发一次升级推送
    if cur and cur.get("fingerprint") == state["fingerprint"]:
        print("[parallel-mirror] %s 镜像已是 %s/%s（%d 文件），跳过"
              % (site_key, state["pack"], state["rev"], len(state["files"])))
        return True, "一致"
    if cur is None and not apply_mode:
        # 只读校验时线路瞬时不可达不算「镜像落后」，避免 GitHub/CDN 抖动误报
        return True, "镜像探测不可达（本轮跳过校验）"
    if not apply_mode:
        return False, "镜像落后（当前 %s，期望 %s）" % (
            (cur or {}).get("fingerprint", "无台账"), state["fingerprint"])
    if not TOKEN:
        return False, "缺少 GH_TOKEN / TARIFF_CROSS_TOKEN"
    td = tempfile.mkdtemp(prefix="tariff-mirror-")
    try:
        repo_url = "https://github.com/%s.git" % meta["repo"]
        r = git(["clone", "--depth", "1", "--branch", "mirror", repo_url, td], check=False)
        if r.returncode != 0:
            shutil.rmtree(td, ignore_errors=True)
            os.makedirs(td)
            git(["clone", "--depth", "1", repo_url, td])
            git(["checkout", "--orphan", "mirror"], cwd=td)
            git(["rm", "-rf", "--cached", "."], cwd=td, check=False)
            for name in os.listdir(td):
                if name == ".git":
                    continue
                p = os.path.join(td, name)
                shutil.rmtree(p, ignore_errors=True) if os.path.isdir(p) else os.unlink(p)
        d = meta["dir"]
        if not ledger_only:
            upd = os.path.join(td, d, "data", "updates")
            os.makedirs(upd, exist_ok=True)
            with open(os.path.join(upd, "manifest.json"), "w", encoding="utf-8") as f:
                json.dump(manifest, f, ensure_ascii=False, separators=(",", ":"))
            shutil.copyfile(pack_path, os.path.join(upd, state["pack"]))
            # 清掉上一天的旧包，mirror 分支只留当天一份，避免仓库膨胀
            for fn in os.listdir(upd):
                if fn.startswith("day-") and fn.endswith(".json.gz") and fn != state["pack"]:
                    os.unlink(os.path.join(upd, fn))
            # V23：按台账把小核心数据写到与主仓一致的路径，供前端竞速直接取用
            for rel, src in paths.items():
                dst = os.path.join(td, rel.replace("/", os.sep))
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copyfile(src, dst)
            with open(os.path.join(td, d, "parallel.json"), "w", encoding="utf-8") as f:
                json.dump(state, f, ensure_ascii=False, separators=(",", ":"))
        # V24 五仓互联：同步全网哈希清单与互联汇总，并写本仓互认回执。
        # 四仓均持有完整 stream-hashes.txt / peer-mesh.json，既可作为独立清单线路，
        # 又通过 peer-status.json 向主仓回传自身包哈希与所见其余四仓状态，形成闭环沟通。
        ledger_src = os.path.join(ROOT, "stream-hashes.txt")
        mesh_src = os.path.join(ROOT, "peer-mesh.json")
        if os.path.isfile(ledger_src):
            shutil.copyfile(ledger_src, os.path.join(td, "stream-hashes.txt"))
        if os.path.isfile(mesh_src):
            shutil.copyfile(mesh_src, os.path.join(td, "peer-mesh.json"))
        if not ledger_only:
            mesh = read_json(mesh_src) or {}
            peers = {}
            for skey, smeta in (cfg.get("sites") or {}).items():
                if skey == site_key:
                    continue
                pinfo = (mesh.get("peers") or {}).get(smeta["repo"]) or {}
                peers[smeta["repo"]] = pinfo.get("hash") or ""
            status = {
                "v": 24, "repo": meta["repo"], "site": site_key,
                "pack": state["pack"], "hash": sha_of(pack_path)[:12],
                "rev": state["rev"], "fingerprint": state["fingerprint"],
                "seen_ledger": state.get("ledger_rev") or "",
                "seen_mesh": state.get("mesh_rev") or "",
                "peers": peers,
                "at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            with open(os.path.join(td, d, "peer-status.json"), "w", encoding="utf-8") as f:
                json.dump(status, f, ensure_ascii=False, separators=(",", ":"))
        git(["add", "-A"], cwd=td)
        if git(["diff", "--cached", "--quiet"], cwd=td, check=False).returncode == 0:
            print("[parallel-mirror] %s 清单已一致，零提交" % site_key)
            return True, "一致"
        msg = ("mirror-ledger: %s 五仓清单收敛" % site_key) if ledger_only else \
              ("mirror: %s %s/%s f%s" % (site_key, state["pack"], state["rev"],
                                          state["fingerprint"][:8]))
        # 单提交孤儿分支：amend 保持历史为 1 个提交，旧 blob 由 GitHub GC 回收
        git(["-c", "user.name=tariff-bot", "-c",
             "user.email=41898282+github-actions[bot]@users.noreply.github.com",
             "commit", "--amend", "-m", msg], cwd=td, check=False)
        if git(["rev-parse", "HEAD"], cwd=td, check=False).returncode != 0:
            git(["-c", "user.name=tariff-bot", "-c",
                 "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                 "commit", "-m", msg], cwd=td)
        r = git(["push", "--force-with-lease", "origin", "HEAD:mirror"], cwd=td, check=False)
        if r.returncode != 0:
            # 首次创建 mirror 分支时没有 remote-tracking 基线，lease 会拒绝；
            # 该分支为专用单提交镜像分支，只有本脚本写入，可安全强推一次。
            git(["push", "--force", "origin", "HEAD:mirror"], cwd=td)
        if ledger_only:
            print("[parallel-mirror] %s 已推送五仓最新清单（数据包保持镜像版本，不回退）"
                  % site_key)
        else:
            print("[parallel-mirror] %s 已推送 %s/%s（%d 字节，%d 文件，指纹 %s）"
                  % (site_key, state["pack"], state["rev"], state["bytes"],
                     len(state["files"]), state["fingerprint"]))
        return True, "已推送"
    except Exception as e:
        return False, str(e)[:200]
    finally:
        shutil.rmtree(td, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    cfg = read_json(SOURCES)
    if not isinstance(cfg, dict) or int(cfg.get("v") or 0) < 22:
        print("[parallel-mirror] parallel-sources.json 不可读")
        return 1
    lines, sites = cfg.get("lines") or [], cfg.get("sites") or {}
    results = []
    for key, meta in sites.items():
        try:
            ok, why = sync_site(key, meta, cfg, lines, a.apply)
        except Exception as e:
            ok, why = False, str(e)[:200]
        results.append((key, ok, why))
        print("[parallel-mirror]", key, "OK" if ok else "WARN", why)
    bad = [x for x in results if not x[1]]
    if a.check and bad:
        print("[parallel-mirror] 校验失败 %d/%d" % (len(bad), len(results)))
        return 1
    if bad:
        for key, _, why in bad:
            print("::warning::[parallel-mirror] %s 未同步：%s" % (key, why))
    print("[parallel-mirror]", "校验通过" if a.check else "同步完成",
          "| 成功", len(results) - len(bad), "/", len(results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
