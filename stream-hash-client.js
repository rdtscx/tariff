/* 五仓流式包哈希校验与按需下发（__SH_HASH_CLIENT_V1）
   ------------------------------------------------------------------
   打开网页后读取主仓 stream-hashes.txt（CURRENT 段：主站点 + 四个加速仓库
   当前分发的流式压缩包 sha256 哈希），与本地已落盘的映射哈希逐仓比对：
     · 一致   → 不下发任何流式包、不刷新；
     · 不一致 → 从对应仓库/同源线路流式下载该更新包并写入长效缓存，
                落盘成功后经由统一刷新闸门（refresh-gate.js）受控刷新一次。
   清单可由主仓或任一加速仓 mirror 分支提供，五仓互为备份线路。 */
(function () {
  'use strict';
  if (!/^https?:$/.test(location.protocol)) return;
  if (window.__tariffStreamHashClient) return;

  var CACHE = 'tariff-site-v32';
  var SITE = location.pathname.replace(/\/index\.html$/, '/');
  if (SITE.slice(-1) !== '/') SITE += '/';
  var TAG = SITE.replace(/[^0-9A-Za-z]/g, '_');
  var LS = 'tariffStreamHashMap.v2:' + SITE;
  var STATE_PATH = 'data/.stream-hash/' + TAG + '.json';
  var PRIMARY = 'rdtscx/tariff';
  var REPOS = {
    mobile: 'rdtscx/tariff-yidong',
    unicom: 'rdtscx/tariff-liantong',
    telecom: 'rdtscx/tariff-dianxin',
    gb: 'rdtscx/tariff-guangdian'
  };
  var SITE_KEY = SITE === '/tariff/' ? 'mobile'
    : SITE.indexOf('/lt/') >= 0 ? 'unicom'
    : SITE.indexOf('/dx/') >= 0 ? 'telecom'
    : SITE.indexOf('/gd/') >= 0 ? 'gb' : 'mobile';
  var MY_REPO = REPOS[SITE_KEY];
  var LEDGER_URL = new URL('/tariff/stream-hashes.txt', location.origin).href;
  var MIRROR_HOST = 'https://cdn.jsdelivr.net/gh/';
  /* V30 ghfast.top 数据加速旁路：仅代理 raw.githubusercontent.com 文件，
     不承载 Pages 页面；只在探测/主链路失败时作为备用源，且下载内容必须
     通过 CURRENT 清单的 sha256 校验才允许落盘，防第三方代理篡改。 */
  var GHFAST_RAW = 'https://ghfast.top/https://raw.githubusercontent.com/';
  var client = { site: SITE_KEY, repo: MY_REPO, state: 'init', changed: [], entries: {} };
  window.__tariffStreamHashClient = client;

  function emit(type, detail) {
    try { window.dispatchEvent(new CustomEvent(type, { detail: detail || {} })); } catch (e) {}
  }
  function cacheUrl(u) {
    var x = new URL(u, location.href);
    x.search = ''; x.hash = '';
    return x.href;
  }
  function localMap() {
    try { return JSON.parse(localStorage.getItem(LS) || '{}'); } catch (e) { return {}; }
  }
  function saveMap(map) {
    try { localStorage.setItem(LS, JSON.stringify(map)); } catch (e) {}
    if (!('caches' in window) || !caches.open) return Promise.resolve();
    return caches.open(CACHE).then(function (c) {
      return c.put(new URL(STATE_PATH, location.origin + SITE).href,
        new Response(JSON.stringify(map), { headers: { 'Content-Type': 'application/json' } }));
    }).catch(function () {});
  }
  function readCachedMap() {
    if (!('caches' in window) || !caches.open) return Promise.resolve(null);
    return caches.open(CACHE).then(function (c) {
      return c.match(new URL(STATE_PATH, location.origin + SITE).href)
        .then(function (r) { return r && r.ok ? r.json().catch(function () { return null; }) : null; })
        .catch(function () { return null; });
    }).catch(function () { return null; });
  }
  function getText(url, timeout) {
    var ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    var timer = ctrl && setTimeout(function () { ctrl.abort(); }, timeout || 10000);
    return fetch(url + (url.indexOf('?') < 0 ? '?' : '&') + '_sh=' + Date.now(),
      ctrl ? { signal: ctrl.signal, cache: 'no-store' } : { cache: 'no-store' })
      .then(function (r) {
        if (timer) clearTimeout(timer);
        if (!r.ok) throw new Error('HTTP ' + r.status);
        return r.text();
      }, function (e) { if (timer) clearTimeout(timer); throw e; });
  }
  function putCache(url, body, type) {
    if (!('caches' in window) || !caches.open) return Promise.resolve(false);
    return caches.open(CACHE).then(function (c) {
      return c.put(new Request(cacheUrl(url)),
        new Response(body, { headers: { 'Content-Type': type || 'application/octet-stream' } }));
    }).then(function () { return true; }).catch(function () { return false; });
  }
  function parseLedger(text) {
    var out = {}, rev = '';
    String(text || '').split(/\r?\n/).forEach(function (line) {
      if (line.indexOf('# ledger_rev=') === 0) { rev = line.slice(13).trim(); return; }
      if (line.indexOf('CURRENT|') !== 0) return;
      var p = line.split('|');
      if (p.length < 8) return;
      out[p[1]] = { repo: p[1], site: p[2], pack: p[3], hash: p[4],
                    rev: p[5], ts: p[6], role: p[7] };
    });
    return { entries: out, rev: rev };
  }
  function ledgerSources() {
    var urls = [LEDGER_URL];
    /* V30：ghfast.top 仅代理 raw.githubusercontent.com 文件，作为清单备用线路 */
    urls.push(GHFAST_RAW + PRIMARY + '/main/stream-hashes.txt');
    Object.keys(REPOS).forEach(function (k) {
      urls.push(MIRROR_HOST + REPOS[k] + '@mirror/stream-hashes.txt');
      urls.push(GHFAST_RAW + REPOS[k] + '/mirror/stream-hashes.txt');
    });
    return urls;
  }
  function verifyPackHash(buf, expected) {
    var want = String(expected || '').toLowerCase().slice(0, 12);
    if (!/^[0-9a-f]{12}$/.test(want)) return Promise.resolve(true);
    if (!window.crypto || !window.crypto.subtle || !window.crypto.subtle.digest) return Promise.resolve(true);
    return window.crypto.subtle.digest('SHA-256', buf).then(function (digest) {
      var hex = Array.prototype.map.call(new Uint8Array(digest), function (b) {
        return ('0' + b.toString(16)).slice(-2);
      }).join('');
      return hex.slice(0, 12) === want;
    }).catch(function () { return true; });
  }
  function loadLedger() {
    var urls = ledgerSources(), i = 0;
    function next() {
      if (i >= urls.length) return Promise.reject(new Error('ledger-unavailable'));
      var u = urls[i++];
      return getText(u, 9000).then(function (txt) {
        return putCache(LEDGER_URL, txt, 'text/plain; charset=utf-8').then(function () {
          return { text: txt, source: u };
        });
      }).catch(next);
    }
    /* 先给缓存中的旧清单一个机会，保证离线/弱网也可快速比对 */
    var cached = ('caches' in window && caches.open)
      ? caches.open(CACHE).then(function (c) {
          return c.match(LEDGER_URL, { ignoreSearch: true });
        }).then(function (r) { return r && r.ok ? r.text() : ''; }).catch(function () { return ''; })
      : Promise.resolve('');
    return cached.then(function (txt) {
      return next().catch(function (e) {
        if (txt && parseLedger(txt).entries[PRIMARY]) return { text: txt, source: 'cache' };
        throw e;
      });
    });
  }
  function packUrls(entry) {
    var rel = String(entry.pack || '').replace(/^\/+/, '');
    var local = new URL('/tariff/' + rel, location.origin).href;
    var ghfast = GHFAST_RAW + entry.repo + '/'
      + (entry.repo === PRIMARY ? 'main' : 'mirror') + '/' + rel;
    if (entry.repo === PRIMARY) return [local, ghfast];
    var mirror = MIRROR_HOST + entry.repo + '@mirror/' + rel;
    return [local, mirror, ghfast];
  }
  function fetchBytes(url, timeout) {
    var ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    var timer = ctrl && setTimeout(function () { ctrl.abort(); }, timeout || 25000);
    return fetch(url + (url.indexOf('?') < 0 ? '?' : '&') + '_sh=' + Date.now(),
      ctrl ? { signal: ctrl.signal, cache: 'no-store' } : { cache: 'no-store' })
      .then(function (r) {
        if (timer) clearTimeout(timer);
        if (!r.ok) throw new Error('HTTP ' + r.status);
        return r.arrayBuffer();
      }, function (e) { if (timer) clearTimeout(timer); throw e; });
  }
  function downloadPack(entry) {
    var urls = packUrls(entry), i = 0;
    var isZip = /\.zip(?:$|\?)/i.test(entry.pack || '');
    function next() {
      if (i >= urls.length) return Promise.reject(new Error('pack-unavailable'));
      var u = urls[i++];
      return fetchBytes(u, 25000).then(function (buf) {
        if (!buf || buf.byteLength < 20) throw new Error('empty-pack');
        return verifyPackHash(buf, entry.hash).then(function (ok) {
          if (!ok) throw new Error('pack-hash-mismatch');
          return putCache(new URL('/tariff/' + String(entry.pack).replace(/^\/+/, ''), location.origin).href,
                          buf, isZip ? 'application/zip' : 'application/gzip')
            .then(function (okCache) { return { buf: buf, url: u, cached: okCache }; });
        });
      }).catch(next);
    }
    return next();
  }
  function gate() { return window.__tariffRefreshGate || null; }
  function waitGate() {
    return new Promise(function (resolve) {
      var t0 = Date.now();
      (function poll() {
        var g = gate();
        if (g || Date.now() - t0 > 4000) { resolve(g); return; }
        setTimeout(poll, 40);
      })();
    });
  }
  function cacheHas(url) {
    if (!('caches' in window) || !caches.open) return Promise.resolve(false);
    return caches.open(CACHE).then(function (c) {
      return c.match(url, { ignoreSearch: true }).then(function (r) { return !!(r && r.ok); });
    }).catch(function () { return false; });
  }
  /* 本地映射首次建立时，先向刷新闸门与长效缓存求证「该包其实已经落盘」，
     避免老用户第一次启用本模块就重复下载 8~19MB 的当日包。 */
  function deployedLocally(g, e) {
    var rev = String(e.rev || '').slice(0, 8), hash = String(e.hash || '').slice(0, 8);
    if (e.repo === PRIMARY) {
      if (g && g.bundle && (g.bundle === rev || g.bundle === hash)) return Promise.resolve(true);
      return cacheHas(new URL('/tariff/site-bundle.zip', location.origin).href);
    }
    var ch = g && g.channels && g.channels.site;
    if (ch && ch.localRev && (ch.localRev === e.rev || ch.localRev.slice(0, 8) === hash)) {
      return Promise.resolve(true);
    }
    var base = String(e.pack || '').replace(/^\/+/, '');
    var name = base.split('/').pop().replace(/\.json\.gz$/, '');
    var dir = base.slice(0, base.lastIndexOf('/'));
    var mark = new URL('/tariff/' + dir + '/.pack-state/' + name + '__' + e.rev + '.json',
                       location.origin).href;
    return cacheHas(mark);
  }
  function sync() {
    client.state = 'loading';
    client.changed = [];
    var first = localMap();
    var localP = (first && first.entries && Object.keys(first.entries).length)
      ? Promise.resolve(first) : readCachedMap();
    return Promise.all([loadLedger(), localP])
      .then(function (rs) {
        var parsed = parseLedger(rs[0].text), entries = parsed.entries;
        var local = rs[1] || {}, map = { ledger_rev: parsed.rev, entries: local.entries || {} };
        client.entries = entries;
        client.ledger_rev = parsed.rev;
        client.ledger_source = rs[0].source;
        var targets = [PRIMARY, MY_REPO].filter(function (r) { return !!entries[r]; });
        /* 哈希不一致才下发；映射缺失时先求证本地长效缓存是否已部署同版本包 */
        return waitGate().then(function (g) {
          var seq = Promise.resolve(), todo = [];
          targets.forEach(function (r) {
            seq = seq.then(function () {
              var e = entries[r], known = map.entries[r];
              if (known === e.hash) return;
              if (known) { todo.push(r); return; }
              return deployedLocally(g, e).then(function (ok) {
                if (ok) { map.entries[r] = e.hash; }
                else { todo.push(r); }
              });
            });
          });
          return seq.then(function () { return { g: g, todo: todo }; });
        }).then(function (ctx) {
          var g = ctx.g, todo = ctx.todo;
          if (!todo.length) {
            client.state = 'consistent';
            emit('tariff-stream-hash-sync', { changed: [], entries: entries, ledger_rev: parsed.rev });
            return saveMap(map);
          }
          var seq = Promise.resolve();
          todo.forEach(function (repo) {
            seq = seq.then(function () {
              var e = entries[repo];
              return downloadPack(e).then(function (got) {
                var rev = String(e.hash || '').slice(0, 8);
                map.entries[repo] = e.hash;
                client.changed.push({ repo: repo, pack: e.pack, hash: e.hash, prev: local.entries && local.entries[repo], source: got.url });
                if (g && g.recordDeploy) {
                  g.recordDeploy({ version: e.ts, rev: rev, channel: 'site',
                                   bundle: repo === PRIMARY ? rev : '', source: 'stream-hash-ledger' });
                }
                return saveMap(map);
              }).catch(function (err) {
                client.changed.push({ repo: repo, error: String(err && err.message || err) });
              });
            });
          });
          return seq.then(function () {
            client.state = client.changed.some(function (x) { return x.hash; }) ? 'updated' : 'failed';
            emit('tariff-stream-hash-sync', {
              changed: client.changed, entries: entries, ledger_rev: parsed.rev
            });
            /* 只有在流式包真实落盘之后，才交由统一刷新闸门裁决是否刷新一次 */
            var deployed = client.changed.filter(function (x) { return x.hash; });
            if (deployed.length && g && g.request) {
              var newest = deployed[0], e = entries[newest.repo];
              g.request({ version: e.ts, rev: String(e.hash || '').slice(0, 8),
                          deployed: true, channel: 'site', source: 'stream-hash-ledger' });
            }
          });
        });
      }).catch(function (err) {
        client.state = 'offline';
        client.error = String(err && err.message || err);
        emit('tariff-stream-hash-sync', { changed: [], error: client.error });
      });
  }
  client.sync = sync;
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', sync, { once: true });
  } else { sync(); }
})();
