/* 资费监控 · 四站共用 Service Worker（长效框架包 + 增量流式压缩包）
   缓存策略（借鉴 tc 的长效缓存范式）：
   - 四站整体框架（主站 /lt /dx /gd 的 HTML、共享脚本、图标、manifest）
     由 site-bundle.zip 流式解压一次后常驻 tariff-site-v32，命中即返回，
     不在每次打开时后台回源；版本更新只由 version.json 的 bundle_hash 驱动；
   - 业务数据继续走原有增量机制：框架长效缓存后只载入流式压缩包内容
     （data/updates/*.json.gz、data/hpacks/*.json.gz 与解压落盘文件）；
   - 清单/版本类小文件（version.json、framework.json、parallel-sources.json）
     网络优先，离线回退缓存；条目长期保留，不因会话结束失效。 */
var VERSION = 'v32';
/* V23 框架回写标记：存量用户的导航页回写现由 deployBundle 流式部署统一承担 */
var V23_FRAMEWORK_REFRESH = 1;
var PREFIX = 'tariff-site-';
var CACHE = PREFIX + VERSION;
var OLD_PREFIXES = ['tariff-cache-', 'tariff-lt-cache-', 'tariff-dx-cache-', 'tariff-gd-cache-'];
var MAX_ENTRIES = 6000; // 四站共用一份缓存，放宽条目上限，避免互相挤掉

/* 主站根路径：子站 SW 的 ./ 是 /tariff/lt/，统一退到仓库根 /tariff/ */
var SW_ROOT = new URL('./', self.location).href.replace(/\/(lt|dx|gd)\/$/, '/');
var ROOT = SW_ROOT;
var BUNDLE_ZIP = new URL('site-bundle.zip', SW_ROOT).href;
var BUNDLE_VER = new URL('bundle-version.json', SW_ROOT).href;
var BUNDLE_STATE = new URL('tariff-bundle-state.json', SW_ROOT).href;
var NAV_NAMES = ['index.html', 'lt/index.html', 'dx/index.html', 'gd/index.html'];
importScripts(new URL('bundle-unzip.js', SW_ROOT).href);

function isVersionUrl(url) {
  try { return new URL(url).searchParams.has('_v'); } catch (e) { return false; }
}

function cacheKeys(url) {
  var u = new URL(url);
  u.hash = '';
  u.search = '';
  var keys = [u.href];
  if (u.pathname.slice(-1) === '/') keys.push(u.href + 'index.html');
  else if (/\/index\.html$/.test(u.pathname)) keys.push(u.href.slice(0, -10));
  return keys;
}

function htmlValid(response) {
  if (!response || !response.ok || response.status === 206) return Promise.resolve(false);
  var ct = (response.headers.get('content-type') || '').toLowerCase();
  if (ct && ct.indexOf('text/html') < 0) return Promise.resolve(true);
  return response.clone().text().then(function (t) {
    return t.length > 1000 && /<html[\s>]/i.test(t);
  }).catch(function () { return false; });
}

function saveNavigation(cache, url, response) {
  if (!response || !response.ok || response.status === 206) return Promise.resolve();
  return htmlValid(response).then(function (ok) {
    if (!ok) return;
    cacheKeys(url).forEach(function (key) {
      cache.put(key, response.clone()).catch(function () {});
    });
  }).catch(function () {});
}

/* 容量兜底：条目超限时删除最旧的一批（Cache 按写入顺序遍历，近似 LRU） */
function trimCache(cache) {
  return cache.keys().then(function (keys) {
    if (keys.length <= MAX_ENTRIES) return;
    var excess = keys.length - MAX_ENTRIES;
    /* 长效缓存：/data/ 下的条目（含长效包状态标记）一律不淘汰；
       先按写入顺序淘汰非数据条目，仍超限才按最旧顺序兜底。 */
    var isData = function (k) { try { return /\/data\//.test(new URL(k.url).pathname); } catch (e) { return false; } };
    var del = keys.filter(function (k) { return !isData(k); }).slice(0, excess);
    if (del.length < excess) {
      var seen = {};
      del.forEach(function (k) { seen[k.url] = 1; });
      keys.forEach(function (k) { if (del.length < excess && !seen[k.url]) { del.push(k); seen[k.url] = 1; } });
    }
    return Promise.all(del.map(function (k) { return cache.delete(k); }));
  });
}

function putResponse(cache, request, response) {
  if (!response || !response.ok || response.status === 206) return Promise.resolve();
  var nav = false;
  try { var u0 = new URL(request.url || request); nav = u0.pathname.slice(-1) === '/' || /\.html$/.test(u0.pathname); } catch (e) {}
  var guard = nav ? htmlValid(response) : Promise.resolve(true);
  return guard.then(function (ok) {
    if (!ok) return;
    /* 统一去掉查询串再入库：_v/_t/_d/_fresh 等变体共用一个条目 */
    var key = request;
    try { var u = new URL(request.url); u.search = ''; u.hash = ''; key = u.href; } catch (e) {}
    var toPut = response.clone();
    var isDataJson = /\/data\/.*\.json$/.test(String(key));
    /* 版本闸门：只在数据可判版本时启用，避免把更新后的缓存覆盖成旧版本 */
    var check = isDataJson ? toPut.clone().text().then(function (text) {
      var ver = dataVersionOf(String(key), text);
      return staleAgainstCache(cache, key, ver).then(function (isStale) {
        if (isStale) return null;
        if (!ver) return toPut;
        var hdrs = new Headers(toPut.headers);
        hdrs.set('X-Tariff-Data-Version', ver);
        return new Response(text, { status: toPut.status, statusText: toPut.statusText, headers: hdrs });
      });
    }) : Promise.resolve(toPut);
    return check.then(function (finalResp) {
      if (!finalResp) return;
      return cache.put(key, finalResp).then(function () { return trimCache(cache); });
    });
  });
}

function offlineResponse() {
  return new Response('<!doctype html><meta charset="utf-8"><title>暂时离线</title><body style="font:14px/1.6 system-ui;padding:32px;color:#334155"><h1 style="font-size:18px">暂时无法加载</h1><p>本页尚未缓存，请联网后再打开一次。</p></body>', {
    status: 503,
    headers: { 'Content-Type': 'text/html; charset=utf-8' }
  });
}

/* 回退用框架清单：ZIP 解压不可用或网络异常时逐文件预缓存，保证离线仍可打开 */
var FRAMEWORK = ['index.html', 'nav.html', 'manifest.json', 'logo.png', 'content-cache.js', 'prefetch.js', 'update-client.js', 'line-router.js', 'framework-guard.js',
  'bundle-unzip.js', 'bundle-client.js', 'parallel-sites.js',
  'html-setters-polyfill.js', 'template-for-polyfill.js', 'partial-stream.js',
  'lt/index.html', 'dx/index.html', 'gd/index.html'];
var FRAMEWORK_RE = /\/(index\.html|nav\.html|manifest\.json|logo\.png|[^/]+\.(js|css|webp|png|svg)|(lt|dx|gd)\/[^/]+)$/;
var DATA_PACK_RE = /\/data\/(updates|hpacks)\/[^/]+\.json\.gz$/;

function contentTypeOf(path) {
  if (/\.html$/.test(path)) return 'text/html; charset=utf-8';
  if (/\.js$/.test(path)) return 'application/javascript; charset=utf-8';
  if (/\.json$/.test(path)) return 'application/json; charset=utf-8';
  if (/\.png$/.test(path)) return 'image/png';
  if (/\.webp$/.test(path)) return 'image/webp';
  if (/\.css$/.test(path)) return 'text/css; charset=utf-8';
  return 'application/octet-stream';
}

/* ── 老版本更新掐断：缓存写入前的单调版本闸门 ──
   任何来源（主仓、四个加速镜像仓库、site-bundle.zip、历史小包）写回
   /data/*.json 时，若已有缓存条目的数据版本严格更新，则直接丢弃此次旧版本写入，
   防止慢速镜像/过期压缩包把本地已部署的新数据包回退成老版本并诱发刷新循环。 */
function normVer(v) {
  var s = String(v || '').replace(/[^0-9]/g, '');
  if (s.length === 8) s += '000000';
  return s.slice(0, 14);
}
function dataVersionOf(url, body) {
  var path = '';
  try { path = new URL(url).pathname; } catch (e) { return ''; }
  if (!/\/data\/.*\.json$/.test(path)) return '';
  var obj = null;
  try { obj = JSON.parse(typeof body === 'string' ? body : new TextDecoder('utf-8').decode(body)); } catch (e) { return ''; }
  if (!obj || typeof obj !== 'object') return '';
  var v = obj.version || obj.updated || obj.latest || obj.ts || '';
  /* 抓取状态/进度/预计时间以北京时间 generated_at 作为单调版本，
     避免 site-bundle.zip 里的旧快照覆盖本地已刷新的实时数据。 */
  if (!v && /\/data\/(fetch_eta|fetch_progress|fetch_status)\.json$/.test(path)) {
    v = obj.generated_at || '';
  }
  if (obj.sites && typeof obj.sites === 'object') {
    Object.keys(obj.sites).forEach(function (k) {
      var s = obj.sites[k];
      var f = (s && (s.fetch || s.updated)) || '';
      if (f && String(f) > String(v)) v = f;
    });
  }
  return normVer(v);
}
function staleAgainstCache(cache, url, ver) {
  if (!ver) return Promise.resolve(false);
  return cache.match(url, { ignoreSearch: true }).then(function (r) {
    if (!r || !r.ok) return false;
    var cv = normVer(r.headers.get('X-Tariff-Data-Version') || '');
    return !!cv && cv > ver;
  }).catch(function () { return false; });
}

/* 写入单个 ZIP 条目到长效缓存；HTML 回填构建期被归一化的版本占位符 */
function putBundleFile(cache, path, bytes, hash, fwHash) {
  var url = new URL(path, SW_ROOT).href;
  var body = bytes;
  if (/\.html$/.test(path)) {
    var s = new TextDecoder('utf-8').decode(bytes);
    s = s.replace(/__FRAMEWORK_HASH__/g, fwHash || '');
    s = s.replace(/__BUNDLE_HASH__/g, hash || '');
    s = s.replace(/data-bundle-hash="[0-9a-f]{8}"/g, 'data-bundle-hash="' + (hash || '') + '"');
    body = new TextEncoder().encode(s);
  }
  var headers = { 'Content-Type': contentTypeOf(path), 'X-Tariff-Bundle': String(hash || '') };
  var ver = /\/data\/.*\.json$/.test(url.pathname) ? dataVersionOf(url, body) : '';
  if (ver) headers['X-Tariff-Data-Version'] = ver;
  var write = function () {
    /* 导航页同时写别名（/tariff/ 与 /tariff/index.html 共用一份响应），
       四站切换时直接命中缓存出壳，不产生任何网络请求。 */
    var keys = NAV_NAMES.indexOf(path) >= 0 ? cacheKeys(url) : [url];
    return Promise.all(keys.map(function (key) {
      return cache.put(new Request(key), new Response(body, { headers: headers }))
        .then(function () { return trimCache(cache); }).catch(function () {});
    }));
  };
  return (ver ? staleAgainstCache(cache, url, ver).then(function (stale) {
    if (stale) return true;   /* 已掐断：本地存在更新版本，不覆盖 */
    return write();
  }) : write()).then(function () { return !ver; });
}

function fallbackFramework() {
  return caches.open(CACHE).then(function (cache) {
    return Promise.all(FRAMEWORK.map(function (name) {
      var u = new URL(name, SW_ROOT).href;
      return fetch(u, { cache: 'no-cache' }).then(function (r) {
        if (r && r.ok) return htmlValid(r).then(function (ok) {
          if (!ok) return;
          if (u.pathname.slice(-1) === '/' || /\.html$/.test(u.pathname))
            return saveNavigation(cache, u, r);
          return putResponse(cache, u, r);
        });
      }).catch(function () {});
    }));
  });
}

var DEPLOYING = null;
/* 借鉴 tc 的长效框架部署：先读 86B version.json 指纹，
   与本地 tariff-bundle-state.json 一致时零 zip 请求；
   不一致才流式解压 site-bundle.zip 逐条落盘，所有四站框架一次部署完毕。 */
function deployBundle(force) {
  if (DEPLOYING) return DEPLOYING;
  DEPLOYING = (async function () {
    var cache = await caches.open(CACHE);
    var local = await cache.match(BUNDLE_STATE).catch(function () { return null; });
    var localHash = '';
    if (local) { try { localHash = String((await local.json()).hash || '').toLowerCase().slice(0, 8); } catch (e) {} }

    var ver = null;
    try {
      var vr = await fetch(BUNDLE_VER + '?_sb=' + Date.now(), { cache: 'no-store' });
      if (vr && vr.ok) ver = await vr.json();
    } catch (e) {}
    var remoteHash = String((ver && ver.bundle_hash) || (ver && ver.hash) || '').toLowerCase().slice(0, 8);
    var fwHash = String((ver && ver.hash) || '').toLowerCase().slice(0, 8);
    /* 数据版本取 bundle-version.json 里本站的北京时间数据更新时间（单调时间序），
       绝不用 UTC 的 updatedAt/version，否则与北京时间数据包比较会恒定偏 8 小时。
       hash 仅做一致性判定，不参与大小比较。 */
    var siteKey = /\/(lt|dx|gd)\/sw\.js$/.test(self.location.pathname)
      ? { lt: 'unicom', dx: 'telecom', gd: 'gb' }[RegExp.$1] : 'mobile';
    var dataVer = normVer((ver && ver.sites && ver.sites[siteKey] && ver.sites[siteKey].updated) ||
      (ver && ver.sites && ver.sites.mobile && ver.sites.mobile.updated) || '');
    if (!force && remoteHash && localHash === remoteHash) {
      var prev = {};
      try { prev = await local.clone().json(); } catch (e) {}
      return { ok: true, hash: localHash, files: Number(prev.files || 0),
               version: normVer(prev.version || prev.data_version || dataVer),
               historyVersion: normVer(prev.history_version || ''),
               unchanged: true };
    }
    if (remoteHash && !/^[0-9a-f]{8}$/.test(remoteHash)) remoteHash = '';

    var resp = await fetch(BUNDLE_ZIP + '?_sb=' + Date.now(), { cache: 'no-store' });
    if (!resp || !resp.ok) throw new Error('site-bundle.zip HTTP ' + (resp && resp.status));
    var bytes = new Uint8Array(await resp.arrayBuffer());
    var n = 0, stale = 0;
    await self.__tariffUnzip.extract(bytes, async function (entry) {
      if (entry.path === '怎么用.txt') return;
      var kept = await putBundleFile(cache, entry.path, entry.bytes, remoteHash, fwHash);
      if (!kept) stale++;
      n++;
    });
    var histVer = '';
    try {
      var sitePrefix = /\/(lt|dx|gd)\/sw\.js$/.test(self.location.pathname) ? RegExp.$1 + '/' : '';
      var hm = await cache.match(new URL(sitePrefix + 'data/hpacks/manifest.json', SW_ROOT));
      if (hm && hm.ok) {
        var hj = await hm.json();
        histVer = normVer(hj.version || '');
      }
    } catch (e) {}
    await cache.put(new Request(BUNDLE_STATE), new Response(JSON.stringify({
      hash: remoteHash, framework_hash: fwHash, version: dataVer,
      history_version: histVer, files: n, stale_data_files: stale, deployed_at: Date.now()
    }), { headers: { 'Content-Type': 'application/json; charset=utf-8' } }));
    return { ok: true, hash: remoteHash, files: n, version: dataVer,
             historyVersion: histVer, stale: stale, unchanged: false };
  })().then(function (r) { DEPLOYING = null; return r; }, function (e) {
    DEPLOYING = null;
    return { ok: false, error: String((e && e.message) || e) };
  });
  return DEPLOYING;
}

self.addEventListener('install', function (event) {
  event.waitUntil(
    deployBundle(false).then(function (r) {
      if (!r || !r.ok) return fallbackFramework();
    }).then(function () { return self.skipWaiting(); })
  );
});

self.addEventListener('activate', function (event) {
  event.waitUntil(
    caches.keys().then(function (keys) {
      return Promise.all(keys.map(function (key) {
        // 清理旧版共享缓存与历史独立缓存；当前 CACHE 长期保留。
        for (var i = 0; i < OLD_PREFIXES.length; i++) {
          if (key.indexOf(OLD_PREFIXES[i]) === 0) return caches.delete(key);
        }
        if (key.indexOf(PREFIX) === 0 && key !== CACHE) return caches.delete(key);
      }));
    }).then(function () {
      return caches.open(CACHE).then(function (cache) {
        return cache.keys().then(function (keys) {
          return Promise.all(keys.map(function (req) {
            var u;
            try { u = new URL(req.url); } catch (e) { return; }
            /* 释放存量用户的压缩更新包本体：解压后的数据文件与包状态标记才是本地真值 */
            if (DATA_PACK_RE.test(u.pathname)) return cache.delete(req);
            if (!(u.pathname.slice(-1) === '/' || /\.html$/.test(u.pathname))) return;
            return cache.match(req).then(function (r) {
              return htmlValid(r).then(function (ok) { if (!ok) return cache.delete(req); });
            }).catch(function () {});
          }));
        });
      }).catch(function () {});
    }).then(function () { return deployBundle(false); })
      .then(function () { return self.clients.claim(); })
  );
});

/* 全站预取：并发下载，逐个入库；fresh=false 时只补缓存里缺失的文件。 */
function prefetchSite(cache, urls, fresh) {
  var queue = urls.slice();
  var failed = 0;
  function one(u) {
    return cache.match(u, { ignoreSearch: true }).then(function (cached) {
      if (cached && (!fresh || /\/data\/hist\//.test(u))) return;
      return fetch(u, { cache: 'no-cache' }).then(function (response) {
        if (response && response.ok) return putResponse(cache, u, response);
        if (response && response.status === 404) return;
      }).catch(function () { failed++; });
    });
  }
  function worker() {
    if (!queue.length) return Promise.resolve();
    var u = queue.shift();
    return one(u).then(worker);
  }
  var workers = [];
  for (var i = 0; i < 4; i++) workers.push(worker());
  return Promise.all(workers).then(function () { return failed; });
}

self.addEventListener('message', function (event) {
  var data = event.data;
  if (!data) return;

  if (data.type === 'deploy-bundle') {
    var bReply = event.ports && event.ports[0];
    event.waitUntil(deployBundle(!!data.force).then(function (r) {
      if (bReply) bReply.postMessage(r);
    }).catch(function (e) { if (bReply) bReply.postMessage({ ok: false, error: String(e) }); }));
    return;
  }

  if (data.type === 'prefetch-site' && Array.isArray(data.urls)) {
    var reply = event.ports && event.ports[0];
    var urls = data.urls.filter(function (u) {
      try { return new URL(u).origin === self.location.origin; } catch (e) { return false; }
    });
    event.waitUntil(
      caches.open(CACHE).then(function (cache) {
        return prefetchSite(cache, urls, !!data.fresh);
      }).then(function (failed) {
        if (reply) reply.postMessage({ ok: failed === 0, failed: failed, total: urls.length });
      }).catch(function () {
        if (reply) reply.postMessage({ ok: false });
      })
    );
    return;
  }

  if (data.type === 'cache-map') {
    var mapReply = event.ports && event.ports[0];
    event.waitUntil(
      caches.open(CACHE).then(function (cache) { return cache.keys(); })
        .then(function (keys) {
          var urls = keys.map(function (r) { return r.url; })
            .filter(function (u) { return /\/data\//.test(u) && /\.json(\.gz)?$/.test(u); });
          if (mapReply) mapReply.postMessage({ ok: true, urls: urls, count: urls.length });
        }).catch(function () { if (mapReply) mapReply.postMessage({ ok: false, urls: [] }); })
    );
    return;
  }

  if (data.type === 'apply-pack' && Array.isArray(data.files)) {
    var packReply = event.ports && event.ports[0];
    var files = data.files.filter(function (f) {
      if (!f || typeof f.url !== 'string' || typeof f.body !== 'string') return false;
      try {
        var u = new URL(f.url);
        return u.origin === self.location.origin && /\/data\//.test(u.pathname);
      } catch (e) { return false; }
    });
    event.waitUntil(
      caches.open(CACHE).then(function (cache) {
        return Promise.all(files.map(function (f) {
          var headers = { 'Content-Type': 'application/json; charset=utf-8' };
          if (f.hash) headers['X-Tariff-Pack-Hash'] = String(f.hash);
          var ver = dataVersionOf(f.url, f.body);
          if (ver) headers['X-Tariff-Data-Version'] = ver;
          return staleAgainstCache(cache, f.url, ver).then(function (stale) {
            if (stale) return false;   /* 掐断老版本覆盖 */
            return cache.put(new Request(f.url), new Response(f.body, { headers: headers }))
              .then(function () { return true; });
          });
        })).then(function (rs) {
          return { written: rs.filter(Boolean).length, stale: rs.length - rs.filter(Boolean).length };
        });
      }).then(function (r) {
        if (packReply) packReply.postMessage({ ok: true, count: r.written, stale: r.stale });
      }).catch(function () {
        if (packReply) packReply.postMessage({ ok: false });
      })
    );
    return;
  }

  /* 竞速胜出的数据/流式压缩包写回本地长效缓存（无论胜出线路是同源还是镜像），
     下次打开直接命中，不再重复下载 8~10MB 包；写入前用版本闸门掐断老版本。 */
  if (data.type === 'cache-put' && typeof data.url === 'string' &&
      (typeof data.body === 'string' || data.bytes instanceof Uint8Array)) {
    var cpReply = event.ports && event.ports[0];
    event.waitUntil(
      caches.open(CACHE).then(function (cache) {
        var u = new URL(data.url);
        u.search = ''; u.hash = '';
        if (u.origin !== self.location.origin || !/\/data\/.*\.json(\.gz)?$/.test(u.pathname)) return { stale: true };
        var body = data.bytes instanceof Uint8Array ? data.bytes : data.body;
        var hdrs = { 'Content-Type': String(data.contentType || 'application/json; charset=utf-8') };
        if (data.hash) hdrs['X-Tariff-Pack-Hash'] = String(data.hash);
        var ver = /\.json$/.test(u.pathname) ? dataVersionOf(u.href, body) : '';
        if (ver) hdrs['X-Tariff-Data-Version'] = ver;
        return staleAgainstCache(cache, u.href, ver).then(function (stale) {
          if (stale) return { stale: true };
          return cache.put(new Request(u.href), new Response(body, { headers: hdrs }))
            .then(function () { return trimCache(cache); })
            .then(function () { return { stale: false }; });
        });
      }).then(function (r) { if (cpReply) cpReply.postMessage({ ok: true, stale: !!(r && r.stale) }); },
        function () { if (cpReply) cpReply.postMessage({ ok: false }); })
    );
    return;
  }

  if (data.type !== 'cache-page' || typeof data.url !== 'string') return;
  var url;
  try { url = new URL(data.url); } catch (e) { return; }
  if (url.origin !== self.location.origin) return;
  /* 只补缓存里没有的导航页，绝不回源覆盖已部署的长效框架 */
  event.waitUntil(
    caches.open(CACHE).then(function (cache) {
      return Promise.all(cacheKeys(url.href).map(function (k) { return cache.match(k); }))
        .then(function (hits) {
          if (hits.some(Boolean)) return;
          return fetch(url.href, { cache: 'no-cache' }).then(function (response) {
            return saveNavigation(cache, url.href, response);
          }).catch(function () {});
        });
    })
  );
});

/* 框架/静态资源缓存优先、命中即返回：不再后台 SWR 回源，
   杜绝「每次打开都重拉一遍框架」的卡顿。 */
function cacheFirstShell(request, url, isNav) {
  /* 首次安装正在流式部署整体框架包时，先等它落盘（最多 5s），
     避免同一时刻既下 zip 又逐文件回源重拉框架造成双倍流量。 */
  var waitDeploy = DEPLOYING ? Promise.race([
    DEPLOYING, new Promise(function (r) { setTimeout(r, 5000); })
  ]) : Promise.resolve();
  return waitDeploy.then(function () { return caches.open(CACHE); }).then(function (cache) {
    var keys = isNav ? cacheKeys(url.href) : [request];
    function fromNet() {
      return fetch(request, { cache: 'no-cache' }).then(function (response) {
        if (isNav) return saveNavigation(cache, url.href, response).then(function () { return response; });
        if (response && response.ok) putResponse(cache, request, response);
        return response;
      });
    }
    var found = null;
    return keys.reduce(function (p, key) {
      return p.then(function () {
        if (found) return;
        return cache.match(key, { ignoreSearch: !isNav }).then(function (r) { if (r) found = r; });
      });
    }, Promise.resolve()).then(function () {
      if (!found) return fromNet();
      if (!isNav) return found;
      return htmlValid(found).then(function (ok) { return ok ? found : fromNet(); });
    });
  });
}

/* 兼容旧调用名：语义与 cacheFirstShell 一致 */
function cacheFirstNav(request, url) { return cacheFirstShell(request, url, true); }
function cacheFirstSWR(request, url) { return cacheFirstShell(request, url, false); }

/* 历史分片按时间戳命名，写入后内容不再变化：命中缓存直接返回 */
function cacheFirstImmutable(request) {
  return caches.open(CACHE).then(function (cache) {
    return cache.match(request, { ignoreSearch: true }).then(function (cached) {
      var isHist = false;
      try { isHist = /\/data\/hist\/[^/]+\.json$/.test(new URL(request.url).pathname); } catch (e) {}
      if (cached && isHist) {
        return cached.clone().text().then(function (t) {
          if (t && t.trim().length > 2) return cached;
          return fetch(request, { cache: 'no-cache' }).then(function (response) {
            if (response && response.ok) putResponse(cache, request, response);
            return response && response.ok ? response : cached;
          }).catch(function () { return cached; });
        }).catch(function () { return cached; });
      }
      if (cached) return cached;
      return fetch(request, { cache: 'no-cache' }).then(function (response) {
        if (response && response.ok) putResponse(cache, request, response);
        return response;
      });
    });
  });
}

/* 压缩更新包：命中缓存即本地部署（不回源）；未命中才网络下载且不入库 */
function packImmutable(request) {
  return caches.open(CACHE).then(function (cache) {
    return cache.match(request, { ignoreSearch: true }).then(function (cached) {
      if (cached) return cached;
      return fetch(request, { cache: 'no-cache' });
    });
  });
}

/* 全量历史包（主站 50MB+ 原文）走真正的 SWR：命中缓存立即返回，
   后台用 no-cache 条件请求校验（Pages 未变化只回 304，不产生正文流量）；
   未命中才等待网络。避免每次打开都把整包重新下一遍。 */
function staleWhileRevalidate(request, event) {
  return caches.open(CACHE).then(function (cache) {
    return cache.match(request, { ignoreSearch: true }).then(function (cached) {
      var net = fetch(request, { cache: 'no-cache' }).then(function (r) {
        if (r && r.ok) putResponse(cache, request, r.clone());
        return r;
      }).catch(function () { return null; });
      if (cached) {
        if (event && event.waitUntil) event.waitUntil(net.catch(function () {}));
        return cached;
      }
      return net.then(function (r) { return r || offlineResponse(); });
    });
  });
}

function networkFirst(request, url) {
  return caches.open(CACHE).then(function (cache) {
    return fetch(request, { cache: 'no-cache' }).then(function (response) {
      if (response && response.ok) putResponse(cache, request, response);
      return response;
    }).catch(function () {
      return cache.match(request, { ignoreSearch: true }).then(function (cached) {
        return cached || offlineResponse();
      });
    });
  });
}

self.addEventListener('fetch', function (event) {
  var request = event.request;
  if (request.method !== 'GET') return;

  var url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname === new URL('./sw.js', self.location).pathname) return;
  if (url.pathname === new URL('bundle-unzip.js', SW_ROOT).pathname) return;
  if (url.pathname === BUNDLE_STATE || url.pathname === BUNDLE_ZIP) return;

  /* 框架版本指纹与清单必须实时：本地/线上不一致时由守卫显式部署新框架包 */
  /* V24 五仓流式包哈希清单与互联汇总必须实时：打开网页后按 CURRENT 哈希比对下发更新包 */
  if (/\/stream-hashes\.txt$/.test(url.pathname) || /\/peer-mesh\.json$/.test(url.pathname)) {
    event.respondWith(networkFirst(request, url));
    return;
  }
  if (/\/(framework|site-bundle|version-days|parallel-sources)\.json$/.test(url.pathname)
      || /\/bundle-version\.json$/.test(url.pathname)
      || /\/version\.json$/.test(url.pathname)
      || url.searchParams.has('_fresh')) {
    event.respondWith(networkFirst(request, url));
    return;
  }

  if (/\/data\/(fetch_eta|fetch_status|fetch_progress)\.json$/.test(url.pathname)) {
    event.respondWith(networkFirst(request, url));
    return;
  }
  if (/\/data\/hist_full\.json$/.test(url.pathname)) {
    event.respondWith(staleWhileRevalidate(request, event));
    return;
  }
  if (/\/(hot-patch|bundle-version)\.json$/.test(url.pathname)) {
    event.respondWith(networkFirst(request, url));
    return;
  }
  if (/\/data\/hpacks\/manifest\.json$/.test(url.pathname)) {
    event.respondWith(networkFirst(request, url));
    return;
  }
  if (/\/data\/ppacks\/(manifest\.json|[^/]+\.json\.gz)$/.test(url.pathname)) {
    event.respondWith(networkFirst(request, url));
    return;
  }
  if (DATA_PACK_RE.test(url.pathname)) {
    event.respondWith(packImmutable(request));
    return;
  }
  if (/\/data\/hpacks\/[^/]+\.json$/.test(url.pathname)) {
    event.respondWith(cacheFirstImmutable(request));
    return;
  }
  if (/\/data\/hist\/[^/]+\.json$/.test(url.pathname)) {
    event.respondWith(cacheFirstImmutable(request));
    return;
  }
  if (/\/data\/[^/]+\.json$/.test(url.pathname) &&
      !/\/data\/(latest|fetch_status)\.json$/.test(url.pathname)) {
    event.respondWith(cacheFirstSWR(request, url));
    return;
  }

  var isNav = request.mode === 'navigate' || /\.html$/.test(url.pathname) || url.pathname.slice(-1) === '/';
  if (isNav && isVersionUrl(request.url)) {
    event.respondWith(networkFirst(request, url));
    return;
  }

  /* 四站整体框架与其余同源静态资源：长效缓存优先，命中零网络 */
  if (isNav || FRAMEWORK_RE.test(url.pathname)) {
    event.respondWith(cacheFirstShell(request, url, isNav));
    return;
  }
  event.respondWith(cacheFirstSWR(request, url));
});
