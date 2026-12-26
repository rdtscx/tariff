#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V30 ghfast.top 数据加速旁路 + 五仓关联回归测试。

验证要点：
  1) ghfast.top 仅作为 raw.githubusercontent.com 文件代理接入数据层，
     不用于 GitHub Pages HTML 导航；
  2) 主仓 main + 四个加速仓 mirror 共 5 条 ghfast 线路，与 mirror 台账关联；
  3) 探测准入（CORS + JSON 结构）+ sha256 完整性校验 + 失败自动降级；
  4) 同步器兼容 v22 协议且「本地基线落后」不误判镜像故障。
"""
import json
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
fails = []
total = [0]


def rd(p):
    with open(os.path.join(ROOT, p), encoding="utf-8") as f:
        return f.read()


def check(name, ok, extra=""):
    total[0] += 1
    if not ok:
        fails.append((name, extra))
        print("FAIL", name, extra if extra else "")
    else:
        print("PASS", name)


print("=== ① 并联清单 ghfast 配置 ===")
cfg = json.load(open(os.path.join(ROOT, "parallel-sources.json"), encoding="utf-8"))
gh = cfg.get("ghfast") or {}
check("沿用 v22 协议向后兼容", cfg.get("v") == 22)
check("原 11 条线路不变", len(cfg.get("lines") or []) == 11)
check("ghfast 前缀与上游受限", gh.get("prefix") == "https://ghfast.top/"
      and gh.get("upstream") == "https://raw.githubusercontent.com/")
check("ghfast 已启用", gh.get("enabled") is True)
gl = gh.get("lines") or []
check("ghfast 线路 5 条（主仓+4加速仓）", len(gl) == 5, len(gl))
check("全部走 ghfast.top/https://raw.githubusercontent.com/",
      all(x["base"].startswith("https://ghfast.top/https://raw.githubusercontent.com/") for x in gl))
check("无 Pages 域代理", all("github.io" not in x["base"] for x in gl))
check("主仓探测 version.json", gl[0]["id"] == "ghfast" and gl[0]["probe"] == "version.json"
      and gl[0]["branch"] == "main")
for key, meta in cfg["sites"].items():
    line = next((x for x in gl if x["id"] == "ghfast-" + key), None)
    check(key + " 加速仓 ghfast 线路关联", bool(line)
          and line["repo"] == meta["repo"]
          and line["branch"] == "mirror"
          and line["peer"] in meta["lines"]
          and line["probe"] == next(x for x in cfg["lines"] if x["id"] == line["peer"])["probe"])
check("竞速上限 4（含 ghfast 候选）", cfg["race"]["max"] == 4)
r = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "build_parallel_sources.py"), "--check"],
                   capture_output=True, text=True)
check("生成脚本 --check 通过", r.returncode == 0, (r.stdout + r.stderr)[-200:])

print("\n=== ② 前端线路层 ===")
lr = rd("line-router.js")
for token in ["GHFAST_PREFIX = 'https://ghfast.top/'", "GHFAST_UPSTREAM = 'https://raw.githubusercontent.com/'",
              "function loadGhfast(", "tariff-ghfast-ready", "state.ghfastReady = true",
              "ghfast 非 JSON 响应", "version.json 内容异常", "parallel.json 内容异常",
              "PROBE_KEY + ':ghfast'", "order.indexOf('ghfast') < 0",
              "GHFAST_MIRRORS[a] && GHFAST_MIRRORS[a].kind === 'ghfast'",
              "loadGhfast(cfg)"]:
    check("line-router " + token[:40], token in lr)
shc = rd("stream-hash-client.js")
for token in ["GHFAST_RAW = 'https://ghfast.top/https://raw.githubusercontent.com/'",
              "function verifyPackHash(", "SHA-256", "pack-hash-mismatch",
              "urls.push(GHFAST_RAW + PRIMARY + '/main/stream-hashes.txt')",
              "urls.push(GHFAST_RAW + REPOS[k] + '/mirror/stream-hashes.txt')",
              "return [local, mirror, ghfast]"]:
    check("stream-hash-client " + token[:40], token in shc)

print("\n=== ③ 五仓同步器 ===")
sm = rd("scripts/sync_parallel_mirrors.py")
check("同步器兼容协议版本", 'int(cfg.get("v") or 0) < 22' in sm)
check("校验模式不误判本地落后", 'return True, "本地主仓工作副本落后，跳过本轮镜像校验"' in sm)
check("防回退时仅同步五仓清单", "ledger_only = True" in sm and "仅同步清单不回退数据包" in sm)
check("清单同步幂等零提交", 'git(["diff", "--cached", "--quiet"]' in sm)
check("降级 raw 线路直接取清单", 'x.get("kind") == "raw"' in sm)

print("\n=== ④ Node 端到端：探测准入与降级 ===")
RUNNER = r'''
const fs = require('fs'), vm = require('vm');
const cfg = JSON.parse(fs.readFileSync('parallel-sources.json', 'utf8'));
const lr = fs.readFileSync('line-router.js', 'utf8');
const R = { probes: [], races: [], fetches: [], ghfastOk: true, badJson: false };
function mkResp(txt, ok=true, status=200) {
  return { ok, status, text: () => Promise.resolve(txt),
           json: () => Promise.resolve(JSON.parse(txt)),
           headers: { get: () => 'application/json' },
           clone: () => ({ arrayBuffer: () => Promise.resolve(new TextEncoder().encode(txt).buffer) }) };
}
const LS = {};
const ctx = {
  window: { dispatchEvent(){}, addEventListener(){}, CustomEvent: function(){},
            __TARIFF_LINES__: null, __tariffRefreshGate: null },
  localStorage: { getItem: k => LS[k] || null, setItem: (k,v) => { LS[k]=v; } },
  navigator: { serviceWorker: null, onLine: true },
  caches: undefined,
  location: { href: 'https://rdtscx.github.io/tariff/', origin: 'https://rdtscx.github.io', pathname: '/tariff/' },
  URL, Date, Math, JSON, Object, Array, String, Number, Promise, RegExp, Error,
  AbortController: function(){ this.signal={addEventListener(){}}; this.abort=()=>{}; },
  AbortSignal: { timeout: () => ({}) },
  TextDecoder, TextEncoder, Uint8Array,
  setTimeout, clearTimeout, console,
  CustomEvent: function(){},
  fetch: function(u, init) {
    R.fetches.push(u);
    if (String(u).indexOf('parallel-sources.json') >= 0) return Promise.resolve(mkResp(JSON.stringify(cfg)));
    if (String(u).indexOf('ghfast.top/') >= 0) {
      R.probes.push(u);
      if (!R.ghfastOk) return Promise.reject(new Error('CORS blocked'));
      if (String(u).indexOf('version.json') >= 0)
        return Promise.resolve(mkResp(R.badJson ? '<html>error</html>' : JSON.stringify({hash:'abcd1234'})));
      return Promise.resolve(mkResp(JSON.stringify({files:{'data/x.json':{bytes:1}}, fingerprint:'abc'})));
    }
    if (String(u).indexOf('version.json') >= 0) return Promise.resolve(mkResp(JSON.stringify({hash:'abcd1234'})));
    if (String(u).indexOf('parallel.json') >= 0)
      return Promise.resolve(mkResp(JSON.stringify({files:{'data/x.json':{bytes:1}}, fingerprint:'abc'})));
    return Promise.resolve(mkResp('{}'));
  }
};
ctx.window.fetch = ctx.fetch;
ctx.window.navigator = ctx.navigator;
ctx.window.location = ctx.location;
vm.createContext(ctx);
vm.runInContext(lr, ctx);
setTimeout(() => {
  const S = ctx.window.__TARIFF_LINES__;
  const out = {
    ghfastReady: S.ghfastReady,
    ghfastMainOk: !!(S.probes.ghfast && S.probes.ghfast.ok),
    ghfastMirrorIds: Object.keys(S.ghfastMirrors || {}),
    ghfastMirrorOk: Object.keys(S.ghfastMirrors || {}).filter(k => S.ghfastMirrors[k].ok),
    originalMirrorCount: Object.keys(S.mirrors).length,
    probes: R.probes.length,
    parallelSources: R.fetches.filter(u => String(u).indexOf('parallel-sources.json') >= 0).length,
  };
  console.log(JSON.stringify(out));
}, 300);
'''
r = subprocess.run(["node", "-e", RUNNER], cwd=ROOT, capture_output=True, text=True, timeout=30)
check("Node runner 执行", r.returncode == 0 and '"ghfastReady"' in r.stdout, (r.stdout + r.stderr)[-300:])
if r.returncode == 0 and '"ghfastReady"' in r.stdout:
    o = json.loads(r.stdout.strip().splitlines()[-1])
    check("探测准入后 ghfast 就绪", o["ghfastReady"] and o["ghfastMainOk"], o)
    check("5 条 ghfast 探测发出", o["probes"] == 5, o)
    check("4 条 ghfast 加速仓线路注入", len(o["ghfastMirrorIds"]) == 4, o)
    check("原 8 条镜像线路保持不变", o["originalMirrorCount"] == 8, o)
    check("ghfast 镜像台账可用", len(o["ghfastMirrorOk"]) == 4, o)

print("\n总计 %d 项，失败 %d 项" % (total[0], len(fails)))
sys.exit(1 if fails else 0)
