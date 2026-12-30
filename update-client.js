/* 流式更新包客户端（主站与三个子站共用）
   1) 读取 data/updates/manifest.json，按“最新包 → 较早包”顺序下载；
   2) 每个包用 DecompressionStream('gzip') 边下载边解压；
   3) 新包先写入缓存，旧包只补尚未写过的文件，因此先就绪的是最新数据；
   4) 全程静默写入缓存，不刷新页面，不打断用户当前浏览。
   若本地版本早于 manifest.cutoff，则回退到普通轻量预取，避免用残缺增量拼数据。
   浏览器不支持 DecompressionStream 时，按 manifest 的文件清单走普通 HTTP 数据加载。 */
(function () {
  var SITE = location.pathname.replace(/\/index\.html$/, '/');
  if (SITE.slice(-1) !== '/') SITE += '/';
  var PACK_KEY = 'tariffPack.v1:' + SITE;
  var BASE_KEY = 'tariffPackBase:' + SITE;
  /* v2：PACK_KEY 只代表“完整更新包已成功写入缓存”的版本。
     prefetch.js 的 tariffPrefetch.v1 只是首屏轻量预取版本，可能只抓了 latest/默认省，
     绝不能把它当成完整包基准，否则会把增量包永久跳过。 */
  var SCHEMA_KEY = 'tariffPackSchema.v2:' + SITE;
  var SCHEMA = '2';
  var BOOT_LOCAL = '';
  try { BOOT_LOCAL = localStorage.getItem(PACK_KEY) || ''; } catch (e) {}

  /* 「已落盘更新包」以 CacheStorage 为真值：一天只有一份包
     data/updates/day-YYYYMMDD.json.gz，成功后写
     data/updates/.pack-state/<id>__<rev>.json 标记（rev 为包内容哈希前 12 位）。
     localStorage 台账被清（手机浏览器常见）时，扫一遍本地缓存即可知道哪些天、
     哪一版包已经存在；历史天包 rev 恒定永不重下，当天包只在内容真的追加后
     才重下一次，不会把已缓存好的更新包再拉一遍。 */
  var PACK_STATES = null;
  /* 四站共用同一个 CacheStorage（tariff-site-v11），而按天包 id 都是
     day-YYYYMMDD。状态键必须带站点标签，否则跨站 rev 会互相覆盖，
     主站误以为没有本地包而重复下载。 */
  var SITE_TAG = SITE.replace(/[^0-9A-Za-z]/g, '_');
  function packIdKey(p) { return SITE_TAG + String((p && p.id) || p); }
  function packRev(p) { return String((p && p.rev) || '0').replace(/[^0-9a-zA-Z]/g, ''); }
  function packStateUrl(p) {
    return abs('data/updates/.pack-state/' + encodeURIComponent(packIdKey(p)) + '__' + packRev(p) + '.json');
  }
  function havePack(p) {
    return !!p && !!PACK_STATES && PACK_STATES[packIdKey(p)] === packRev(p);
  }
  function ensurePackStates() {
    if (PACK_STATES) return Promise.resolve(PACK_STATES);
    PACK_STATES = Object.create(null);
    if (!('caches' in window) || !caches.keys) return Promise.resolve(PACK_STATES);
    return caches.keys().then(function (ks) {
      return Promise.all(ks.filter(function (k) { return /^tariff-site-v/.test(k); })
        .map(function (k) { return caches.open(k).then(function (c) { return c.keys(); }).catch(function () { return []; }); }));
    }).then(function (arrs) {
      arrs.forEach(function (keys) {
        keys.forEach(function (r) {
          var m = /\/data\/updates\/\.pack-state\/(.+)__([0-9a-zA-Z]+)\.json$/.exec(r.url);
          if (m) {
            try { PACK_STATES[decodeURIComponent(m[1])] = m[2]; } catch (e) { PACK_STATES[m[1]] = m[2]; }
          }
        });
      });
      return PACK_STATES;
    }).catch(function () { return PACK_STATES; });
  }

  function norm(v) {
    var s = String(v || '').replace(/[^0-9]/g, '');
    if (s.length === 8) s += '000000';
    return s.slice(0, 14);
  }
  function abs(p) {
    try { return new URL(p, location.origin + SITE).href; } catch (e) { return p; }
  }
  function getJson(url) {
    return fetch(url, { cache: 'no-store' }).then(function (r) {
      return r && r.ok ? r.json() : null;
    }).catch(function () { return null; });
  }
  function readGzip(response, meta) {
    if (!window.DecompressionStream || !response.body) {
      return Promise.reject(new Error('DecompressionStream unavailable'));
    }
    /* 静态托管若给 .gz 自动加了 Content-Encoding: gzip，浏览器已解压，
       不能再套一层 DecompressionStream。 */
    if ((response.headers.get('content-encoding') || '').toLowerCase() === 'gzip') {
      return response.text();
    }
    /* 流式下载：在解压前串一个计数 TransformStream，边下边上报进度，
       解压也是流式的（pipeThrough），不等待整包下载完才开始处理。 */
    var total = Number(response.headers.get('content-length') || 0);
    var loaded = 0, src = response.body;
    try {
      var counter = new TransformStream({
        transform: function (chunk, ctrl) {
          loaded += chunk.length;
          try {
            window.dispatchEvent(new CustomEvent('tariff-pack-progress', {
              detail: { id: meta && meta.id, loaded: loaded, total: total }
            }));
          } catch (e) {}
          ctrl.enqueue(chunk);
        }
      });
      src = response.body.pipeThrough(counter);
    } catch (e) { src = response.body; }
    var stream = src.pipeThrough(new DecompressionStream('gzip'));
    /* 与《声明式部分更新》一文的 Streams API 用法一致：
       解压流再 pipeThrough(new TextDecoderStream())，逐块处理字符串，
       不等待整个包下载/解压完成才开工。 */
    if (window.TextDecoderStream) {
      var text = stream.pipeThrough(new TextDecoderStream());
      var tr = text.getReader(), out = '';
      function pumpText() {
        return tr.read().then(function (r) {
          if (r.done) return out;
          out += r.value;
          return pumpText();
        });
      }
      return pumpText();
    }
    var reader = stream.getReader();
    var chunks = [];
    function pump() {
      return reader.read().then(function (r) {
        if (r.done) {
          var size = 0, i;
          for (i = 0; i < chunks.length; i++) size += chunks[i].length;
          var buf = new Uint8Array(size), off = 0;
          for (i = 0; i < chunks.length; i++) { buf.set(chunks[i], off); off += chunks[i].length; }
          return new TextDecoder('utf-8').decode(buf);
        }
        chunks.push(r.value);
        return pump();
      });
    }
    return pump();
  }
  function applyFiles(files) {
    if (!('serviceWorker' in navigator)) return Promise.resolve(false);
    return navigator.serviceWorker.ready.then(function (reg) {
      var worker = reg.active || navigator.serviceWorker.controller;
      if (!worker) return false;
      return new Promise(function (resolve) {
        var ch = new MessageChannel(), done = false;
        /* 一个更新包可能一次写入 40~70 个 JSON 文件，移动端 15 秒偏紧，
           会把成功应用误判为失败，导致 PACK_KEY 永远不前进。 */
        var timer = setTimeout(function () { if (!done) { done = true; resolve(false); } }, 90000);
        ch.port1.onmessage = function (ev) {
          if (done) return;
          done = true; clearTimeout(timer);
          resolve(!!(ev.data && ev.data.ok));
        };
        worker.postMessage({ type: 'apply-pack', files: files }, [ch.port2]);
      });
    }).catch(function () { return false; });
  }
  /* 不支持 DecompressionStream 的浏览器：不碰 .json.gz，
     直接按 manifest 记录的文件清单走普通 HTTP 数据加载，再写入同一份 SW 缓存。
     这样不会白屏，也不会把“无法解压”当成更新失败；网络请求仍然只是增量文件。 */
  function normalApply(manifest, localN, bootstrap) {
    packBusy(true);
    var files = [], seen = Object.create(null);
    var packages = (manifest.packages || []).filter(function (p) {
      return p && p.id && p.to && !havePack(p);
    }).sort(function (a, b) {
      return norm(b.to).localeCompare(norm(a.to));
    });
    /* 引导模式：首次打开没有基准时只补最新一包，避免一次拉几十个大包 */
    if (bootstrap) packages = packages.slice(0, 1);
    packages.forEach(function (p) {
      (p.files || []).forEach(function (path) {
        if (typeof path !== 'string' || path.indexOf('data/') !== 0 || seen[path]) return;
        seen[path] = 1; files.push(path);
      });
    });
    if (!files.length) { packBusy(false); return Promise.resolve(false); }
    /* latest.json 负责页面顶部时间和版本判断，必须最先写入。 */
    if (!seen['data/latest.json']) files.unshift('data/latest.json');
    files.sort(function (a, b) {
      if (a === 'data/latest.json') return -1;
      if (b === 'data/latest.json') return 1;
      return 0;
    });
    var total = files.length, done = 0, failed = 0;

    function fetchJson(path) {
      var attempt = 0;
      function one() {
        var url = abs(path) + '?_fresh=1&_fallback=' + Date.now();
        return fetch(url, { cache: 'no-store' }).then(function (resp) {
          if (!resp || !resp.ok) throw new Error('HTTP ' + (resp && resp.status));
          return resp.json();
        }).catch(function (err) {
          attempt++;
          if (attempt >= 3) throw err;
          return new Promise(function (resolve) { setTimeout(resolve, 300 * attempt); }).then(one);
        });
      }
      return one();
    }

    function worker() {
      var path = files.shift();
      if (!path) return Promise.resolve();
      return fetchJson(path).then(function (json) {
        return applyFiles([{ url: abs(path), body: JSON.stringify(json) }]).then(function (ok) {
          if (ok) done++; else failed++;
          return worker();
        });
      }).catch(function () {
        failed++;
        return worker();
      });
    }

    var workers = [];
    /* 4 路并发：普通文件模式没有 gzip 的流式优势，串行下载 30~50 个文件会很慢。 */
    for (var i = 0; i < 4; i++) workers.push(worker());
    return Promise.all(workers).then(function () {
      if (failed || done !== total) return false;
      /* 写「天 id + rev」缓存标记：下次即便台账被清，也能从 CacheStorage
         认出已落盘的包，且历史天包与已缓存当天包都不会再被请求 */
      if (packages.length) {
        var marks = packages.map(function (p) {
          return { url: packStateUrl(p), body: JSON.stringify({ rev: packRev(p) }) };
        });
        applyFiles(marks).catch(function () {});
        packages.forEach(function (p) { PACK_STATES[packIdKey(p)] = packRev(p); });
      }
      try {
        localStorage.setItem(PACK_KEY, bootstrap ? String(packages[0].to) : String(manifest.version));
        localStorage.setItem(PACK_KEY + ':at', String(Date.now()));
        localStorage.setItem(SCHEMA_KEY, SCHEMA);
        sessionStorage.removeItem(BASE_KEY);
      } catch (e) {}
      if (window.__tariffRefreshGate && packages.length) {
        window.__tariffRefreshGate.recordDeploy({
          version: String(packages[0].to || manifest.version),
          rev: packRev(packages[0]), source: 'normal-apply'
        });
      }
      try {
        window.dispatchEvent(new CustomEvent('tariff-pack-complete', {
          detail: { version: manifest.version,
                    rev: packages.length ? packRev(packages[0]) : '',
                    count: done, total: total, fallback: true }
        }));
      } catch (e) {}
      return true;
    }).then(function () { packBusy(false); }, function () { packBusy(false); });
  }

  /* 同一时刻只允许一轮更新包检查：load / 10 分钟定时器 / 回前台 / 在线事件
     可能同时触发 run()，此前会让同一个 8~10MB 的包被并发下载多遍、重复落盘
     并多次触发主动刷新。互斥覆盖整条异步链（mainRun 返回完整 Promise）。 */
  var UPDATING = false;
  function run() {
    if (UPDATING || !navigator.onLine || !('serviceWorker' in navigator)) return;
    UPDATING = true;
    try { window.__tariffUpdateBusy = true; } catch (e) {}
    /* 每轮重新扫描 CacheStorage 的 .pack-state 标记（纯本地、无网络），
       保证「本地已有包」的真值始终与缓存一致；台账被清、标记被清理、
       或其它链路并发落盘都能立即感知，不再重复拉取本地已有的更新包。 */
    PACK_STATES = null;
    ensurePackStates().then(mainRun, mainRun).then(function () {
      UPDATING = false;
      try { window.__tariffUpdateBusy = false; } catch (e) {}
    }, function () {
      UPDATING = false;
      try { window.__tariffUpdateBusy = false; } catch (e) {}
    });
  }
  function mainRun() {
    var canStream = !!(window.DecompressionStream && window.ReadableStream && window.TextDecoder);
    var local = '';
    var savedBase = '';
    var packLocal = '';
    var schema = '';
    try {
      savedBase = sessionStorage.getItem(BASE_KEY) || '';
      packLocal = localStorage.getItem(PACK_KEY) || '';
      schema = localStorage.getItem(SCHEMA_KEY) || '';
      local = packLocal || savedBase || BOOT_LOCAL;
    } catch (e) { local = BOOT_LOCAL; }
    try { if (!savedBase && local) sessionStorage.setItem(BASE_KEY, local); } catch (e) {}
    /* 首次打开没有完整更新包基准：以前直接 return，导致 PACK_KEY 永远为空
       （只有包完整落盘才会写入），形成「没有基准就永不下载包 → 永远没有基准」
       的死结，四站全量抓取产生的新压缩更新包对全新用户完全不落盘。
       改为引导模式：只流式下载最新一包，成功后把 PACK_KEY 推进到该包版本，
       之后每轮就能正常走增量更新包链路并触发主动刷新。 */
    var bootstrap = !local;
    /* 返回完整异步链：run() 的互斥要一直保持到最后一个包落盘/失败收口，
       否则 load + visibilitychange 并发时仍会重复下载同一批包。 */
    return getJson(abs('data/updates/manifest.json') + '?_fresh=1&_t=' + Date.now()).then(function (manifest) {
      if (!manifest || !manifest.version || !Array.isArray(manifest.packages)) return;
      /* 统一刷新闸门：其它仓库/本地已落盘包与本清单一致或更新时直接掐断老版本更新 */
      var g = window.__tariffRefreshGate;
      if (g) {
        g.observe('updates-manifest', manifest.version);
        var allPacks = (manifest.packages || []).filter(function (p) { return p && p.id && p.to && p.file; });
        var pendingNow = allPacks.filter(function (p) { return !havePack(p); });
        /* 远端清单版本严格早于本地已部署包 → 直接掐断，绝不回退数据 */
        if (g.newer(g.local, manifest.version)) return;
        if (g.isConsistent(manifest.version) && !pendingNow.length) {
          try {
            window.dispatchEvent(new CustomEvent('tariff-data-refreshed', {
              detail: { version: manifest.version, consistent: true }
            }));
          } catch (e) {}
          return;
        }
      }

      /* v2 一次性自愈：旧客户端的 PACK_KEY 可能被轻量预取或半包推进到新版本，
         但实际只缓存了 latest/默认省。此时把基准退回最早的包起点，重放完整增量。 */
      if (packLocal && schema !== SCHEMA) {
        var earliest = '';
        manifest.packages.forEach(function (p) {
          if (p && p.from && (!earliest || norm(p.from) < norm(earliest))) earliest = p.from;
        });
        if (earliest) {
          local = earliest;
          try {
            localStorage.setItem(BASE_KEY, local);
            sessionStorage.setItem(BASE_KEY, local);
          } catch (e) {}
        }
      }

      var byNewest = function (a, b) { return norm(b.to).localeCompare(norm(a.to)); };
      var allPacks = (manifest.packages || []).filter(function (p) { return p && p.id && p.to && p.file; });
      var pending = allPacks.filter(function (p) { return !havePack(p); });
      var newestPack = allPacks.slice().sort(byNewest)[0];

      /* 台账被清但本地缓存已有最新天包：自愈台账，不重复下载已有更新包 */
      if (bootstrap && newestPack && havePack(newestPack)) {
        try {
          localStorage.setItem(PACK_KEY, String(manifest.version));
          localStorage.setItem(SCHEMA_KEY, SCHEMA);
        } catch (e) {}
        return;
      }
      var localN = norm(local), versionN = norm(manifest.version), cutoffN = norm(manifest.cutoff);
      /* 版本没前进且本地已拥有清单里每一天的这一版包 → 直接收口。
         当天包内容追加时 rev 会变，pending 非空，仍会只重下当天这一份。 */
      if (localN && versionN && localN >= versionN && !pending.length) {
        try {
          localStorage.setItem(SCHEMA_KEY, SCHEMA);
          sessionStorage.removeItem(BASE_KEY);
        } catch (e) {}
        return;
      }
      if (cutoffN && localN && localN < cutoffN) return;
      if (!canStream) return normalApply(manifest, localN, bootstrap);
      var packages = pending.slice().sort(byNewest);
      if (bootstrap) {
        /* 引导模式只下最新一天的包：其余历史天包由首屏预取/其它链路补齐，
           这里直接写本地状态标记，避免下一轮为 3 天内历史天包额外下载。 */
        var skipped = pending.filter(function (p) { return p !== packages[0]; });
        if (skipped.length) {
          var marks = skipped.map(function (p) {
            return { url: packStateUrl(p), body: JSON.stringify({ rev: packRev(p) }) };
          });
          applyFiles(marks).catch(function () {});
          skipped.forEach(function (p) { PACK_STATES[packIdKey(p)] = packRev(p); });
        }
        packages = packages.slice(0, 1);
      }
      if (!packages.length) return;
      var seen = Object.create(null);
      var applied = 0;
      var failed = 0;
      var lastApplied = { version: '', rev: '' };
      packBusy(true);
      var firstApplied = false;      /* 首个包成功 → 立即通知页面先展示 */
      var firstFailed = packages.length;  /* 从最新包起第一个失败的位置，用于安全推进版本 */
      function noteFailed(i) {
        failed++;
        if (i < firstFailed) firstFailed = i;
      }
      function next(i) {
        if (i >= packages.length) return Promise.resolve();
        var p = packages[i];
        /* 包级二次去重：真值以 CacheStorage 为准，本轮等待期间若已被
           其它链路落盘，立刻跳过，绝不把同一包再拉一遍。 */
        if (havePack(p)) return next(i + 1);
        /* 不按累计时间判定失败：慢网下更新包可能要下很久，
           掐断后会被当成失败并反复重试，缓存版本永远不前进。
           只有真实网络错误 / HTTP 失败才走 noteFailed 跳过该包。 */
        var opts = { cache: 'no-store' };
        return fetch(abs(p.file) + '?_t=' + Date.now(), opts).then(function (resp) {
          if (!resp || !resp.ok) { noteFailed(i); return next(i + 1); }
          return readGzip(resp, { id: p.id }).then(function (text) {
            var bundle = JSON.parse(text);
            var files = [], paths = [];
            Object.keys(bundle.files || {}).forEach(function (path) {
              if (seen[path]) return;
              paths.push(path);
              files.push({ url: abs(path), body: JSON.stringify(bundle.files[path]) });
            });
            /* 天 id + rev 标记随本包一起落盘成功，作为「本地已有」的真值 */
            files.push({ url: packStateUrl(p), body: JSON.stringify({ rev: packRev(p) }) });
            return applyFiles(files).then(function (ok) {
              if (ok) {
                PACK_STATES[packIdKey(p)] = packRev(p);
                paths.forEach(function(path){ seen[path] = 1; });
                applied++;
                /* 流式包已真实部署到本地框架：更新闸门缓存真值，
                   但只有在候选版本严格前进时才会被允许触发一次刷新。 */
                if (window.__tariffRefreshGate) {
                  window.__tariffRefreshGate.recordDeploy({
                    version: p.to, rev: packRev(p), source: 'update-pack'
                  });
                }
                lastApplied = { version: p.to, rev: packRev(p) };
                /* 先加载出来的数据先展示：首个包落盘立刻发事件，页面软重绘；
                   后续包仍按最新→最旧顺序补齐，不打断用户浏览。 */
                if (!firstApplied) {
                  firstApplied = true;
                  try {
                    window.dispatchEvent(new CustomEvent('tariff-pack-first', {
                      detail: { version: p.to, rev: packRev(p), files: paths.length, total: packages.length }
                    }));
                  } catch (e) {}
                }
                try {
                  window.dispatchEvent(new CustomEvent('tariff-pack-applied', {
                    detail: { version: p.to, rev: packRev(p), done: i + 1, total: packages.length }
                  }));
                } catch (e) {}
              } else {
                noteFailed(i);
              }
              return next(i + 1);
            }).catch(function () { noteFailed(i); return next(i + 1); });
          }).catch(function () { noteFailed(i); return next(i + 1); });
        }).catch(function () { noteFailed(i); return next(i + 1); });
      }
      return next(0).then(function () {
        /* 一个包都没成功（浏览器流式解压能力异常 / 包全损坏）→ 回落普通载入，
           正常加载最新内容，绝不白屏。 */
        if (!applied) return normalApply(manifest, localN, bootstrap);
        /* 只推进到「从最新包开始连续成功」的那一段版本。中间有一包失败时，
           下次运行会把它和更旧的包重新拉一遍，不会因单包损坏而永远卡在旧版本、
           每 10 分钟重复下载全部 26 个包。 */
        var full = firstFailed >= packages.length;
        var safeVersion = full
          ? (bootstrap ? String(packages[0].to) : String(manifest.version))
          : (firstFailed > 0 ? String(packages[firstFailed - 1].to) : '');
        if (!safeVersion) return;
        try {
          localStorage.setItem(PACK_KEY, safeVersion);
          localStorage.setItem(PACK_KEY + ':at', String(Date.now()));
          localStorage.setItem(SCHEMA_KEY, SCHEMA);
          if (full) sessionStorage.removeItem(BASE_KEY);
        } catch (e) {}
        try {
          window.dispatchEvent(new CustomEvent(full ? 'tariff-pack-complete' : 'tariff-pack-partial', {
            detail: { version: safeVersion, rev: lastApplied.rev,
                      count: applied, total: packages.length,
                      partial: !full, failed: failed }
          }));
        } catch (e) {}
      }).then(function () { packBusy(false); }, function () { packBusy(false); });
    }).catch(function () { packBusy(false); });
  }


  /* 更新包完整落盘后：整页刷新一次，刷新前保存现场，刷新后由页面脚本恢复。
     同一站点同一版本只执行一次，避免 SW/多包事件造成反复刷新。 */
  var RELOAD_KEY = 'tariffAutoReload.v1:' + SITE;
  /* 短窗口去重：更新包客户端与历史小包客户端共用一次整页刷新，
     4 秒内已有刷新就不再各刷一次（避免打断用户浏览与重复下载）。 */
  var RELOAD_AT_KEY = 'tariffAutoReloadAt.v1:' + SITE;
  function packBusy(v) { try { window.__tariffPackBusy = v; } catch (e) {} }
  /* 与 framework-guard 一致：流式落盘期间挂起整页刷新。
     否则「历史小包完全落盘」触发的刷新会掐断正在下载的更新包 gzip 流，
     造成同一个包重复下载、页面被连刷两次。 */
  function packsBusy() { return !!(window.__tariffPackBusy || window.__tariffHistBusy); }
  function waitIdle(cb, deadline) {
    if (!packsBusy() || Date.now() > deadline) { cb(); return; }
    setTimeout(function () { waitIdle(cb, deadline); }, 300);
  }
  /* 自动刷新统一交给 refresh-gate 仲裁：
     · 数据与其他仓库/本地已部署包一致或更老 → 掐断，不刷新；
     · 仅当更新的流式包已落盘且版本严格前进 → 受控刷新一次。 */
  function reloadOnce(version, rev, channel) {
    version = String(version || '');
    if (!version) return;
    var g = window.__tariffRefreshGate;
    if (g) {
      var r = g.request({ version: version, rev: String(rev || ''),
                          channel: channel || 'site',
                          deployed: true, source: 'update-pack' });
      if (!r.ok && (r.reason === 'consistent' || r.reason === 'already-refreshed')) {
        try {
          window.dispatchEvent(new CustomEvent('tariff-data-refreshed', {
            detail: { version: version, reason: r.reason }
          }));
        } catch (e) {}
      }
      return;
    }
    /* 闸门未加载：绝不自行整页刷新，只做软重绘 */
    try {
      window.dispatchEvent(new CustomEvent('tariff-data-refreshed', { detail: { version: version } }));
    } catch (e) {}
  }
  window.__tariffReloadOnce = reloadOnce;
  window.addEventListener('tariff-pack-complete', function (ev) {
    var d = (ev && ev.detail) || {};
    reloadOnce(d.version, d.rev);
  });

  /* 首屏优先：首访（本地还没有更新包基准）时把当日增量包下载推迟 1.5 秒，
     让 latest.json 与历史近期文件先占带宽；已有基准的增量更新立即执行。 */
  function startRun() {
    var hasBase = false;
    try { hasBase = !!sessionStorage.getItem(BASE_KEY); } catch (e) {}
    if (hasBase) run();
    else setTimeout(run, 1500);
  }
  if (document.readyState === 'complete') startRun();
  else window.addEventListener('load', startRun);

  /* 页面长时间停留时也要能发现新落盘的包：每 10 分钟静默检查一次，
     回到前台立即检查。已有版本会直接返回，不会重复下载或刷新。 */
  setInterval(function () {
    if (document.visibilityState === 'visible') run();
  }, 10 * 60 * 1000);
  document.addEventListener('visibilitychange', function () {
    if (document.visibilityState === 'visible') run();
  });

  /* ── 存量缓存页面热补丁：趋势图省份筛选 ──
     导航页由 SW 缓存优先返回，老用户当前会话里的内联 JS 可能仍是旧版
     （趋势图不随「全部省份/北京」切换变化）。本文件走 networkFirst，
     因此在这里覆盖全局 trendSeries 并包装 drawHistTrend，让旧框架在当前
     会话立即获得省份联动，无需整页刷新、不回源拉数据；新框架已内置同样
     逻辑（检测趋势序列源码含 state.h 即跳过），不会被重复包装。 */
  (function () {
    if (!window.trendSeries || !window.drawHistTrend || !window.trendAddDays) return;
    if (String(window.trendSeries).indexOf('state.h') >= 0) return;
    window.trendSeries = function () {
      var hist = (window.D && window.D.history) || [];
      var prov = (window.state && state.h) || "";
      var byDay = {}, last = "";
      hist.forEach(function (h) {
        var day = String(h.ts || "").slice(0, 10);
        if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) return;
        if (day > last) last = day;
        var o = byDay[day] || (byDay[day] = { add: 0, del: 0 });
        (h.changes || []).forEach(function (c) {
          if (prov && c.prov !== prov) return;
          o.add += (Number(c.added) || 0) + (Number(c.restored) || 0);
          o.del += Number(c.removed) || 0;
        });
      });
      if (!last) return [];
      var out = [];
      for (var i = window.TREND_DAYS - 1; i >= 0; i--) {
        var d = window.trendAddDays(last, -i), o = byDay[d] || { add: 0, del: 0 };
        out.push({ day: d, add: o.add, del: o.del });
      }
      return out;
    };
    var orig = window.drawHistTrend;
    window.drawHistTrend = function () {
      var r = orig.apply(this, arguments);
      var hp = (window.state && state.h) || "";
      if (!hp) return r;
      var el = document.querySelector('#histTrend .trend-ttl');
      if (el && el.textContent.indexOf(' · ') < 0) {
        el.textContent += ' · ' + ((window.NAME_MAP && NAME_MAP[hp]) || hp);
      }
      return r;
    };
    try { window.drawHistTrend(); } catch (e) {}
  })();
  /* 趋势图柱状图改版热补丁：老缓存导航页的内联框架仍是带面积渐变的折线图，
     这里覆盖 drawHistTrend 为纯色柱状图实现，当前会话立即生效、不回源拉数据；
     新框架已内置同代或更新实现（源码含 __TREND_Vn 标记）则跳过。
     此前只认 __TREND_V7，导致 v8/v9/v10 内置实现被这段 v7 热补丁反向覆盖：
     预计上架蓝柱、今天标记、点击当日明细二级页全部消失，且只显示绿红旧柱。 */
  (function () {
    if (!window.drawHistTrend || String(window.drawHistTrend).indexOf('__TREND_V') >= 0) return;
    var __barDraw = function(){
  /* __TREND_V7：无图例、日期只显示日、纯色柱状图 */
  var box = document.getElementById("histTrend");
  if(!box){ return; }
  var data = window.trendSeries();
  var hp = (window.state && window.state.h) || "";
  var scope = hp ? " · " + ((window.NAME_MAP && window.NAME_MAP[hp]) || hp) : "";
  /* 省份设置从本地恢复后，控件文本与图表保持同一口径 */
  try{
    var _hpEl = document.getElementById("hProv");
    if(_hpEl && typeof window.setPickText === "function"){
      window.setPickText(_hpEl, hp ? ((window.NAME_MAP && window.NAME_MAP[hp]) || hp) : "全部省份", "");
    }
  }catch(e){}
  var head = '<div class="trend-head"><span class="trend-ttl">近 15 天每日总上下线业务趋势' + scope + '</span></div>';
  if(!data.length){ box.innerHTML = head + '<div class="trend-empty">暂无趋势数据</div>'; return; }
  var c = window.trendColors();
  var narrow = (box.clientWidth || window.innerWidth) < 520;
  var W = narrow ? 500 : 700;
  var PL = narrow ? 34 : 40, PR = narrow ? 8 : 12, PT = narrow ? 18 : 22;
  /* NW：日期标签上方的数字带高度（上下位置增大）；DH：日期行高度 */
  var NW = narrow ? 56 : 60, DH = narrow ? 24 : 26;
  var ph = narrow ? 170 : 196, H = PT + ph + NW + DH;
  var base = PT + ph, pw = W - PL - PR, slot = pw / data.length;
  var fsAx = narrow ? 10.5 : 11.5, fsAy = narrow ? 10.5 : 11.5;
  /* 数字带 15 列等宽：按最长数值字符数自适应字号，避免相邻列数字重叠 */
  var maxLen = 1;
  data.forEach(function(o){
    maxLen = Math.max(maxLen, String(window.trendShort(o.add)).length, String(window.trendShort(o.del)).length);
  });
  var fsNum = narrow ? 12 : 13;
  var numLimit = slot * 0.94 / (maxLen * 0.60);
  if(fsNum > numLimit){ fsNum = Math.max(8.5, numLimit); }
  var max = 1;
  data.forEach(function(d){ max = Math.max(max, d.add, d.del); });
  var L = Math.log(1 + max) / Math.LN10;
  if(L <= 0){ L = 1; }
  function y(v){ return base - ph * (Math.log(1 + Math.max(0, v)) / Math.LN10) / L; }
  function cx(i){ return PL + slot * (i + 0.5); }
  /* 横向网格 + Y 轴实际刻度 */
  var grid = "";
  [0, 0.5, 1].forEach(function(f){
    var yy = base - ph * f, val = Math.round(Math.pow(10, L * f) - 1);
    grid += '<line x1="' + PL + '" y1="' + yy + '" x2="' + (W - PR) + '" y2="' + yy
      + '" stroke="' + c.grid + '" stroke-width="1"/>'
      + '<text class="ay" x="' + (PL - 6) + '" y="' + (yy + 4)
      + '" font-size="' + fsAy + '" font-weight="600" fill="' + c.muted
      + '" text-anchor="end">' + window.trendShort(val) + '</text>';
  });
  /* 每日两根纯色矩形柱：左=上架（绿）、右=下架（红）。无渐变、无圆角、无动画过渡 */
  var bw = Math.max(2, Math.min(narrow ? 9 : 12, slot * 0.30));
  var gap = Math.max(1, slot * 0.06);
  var bars = "";
  data.forEach(function(d, i){
    var xA = cx(i) - bw - gap / 2, xD = cx(i) + gap / 2;
    var yA = y(d.add), yD = y(d.del);
    if(d.add > 0){
      bars += '<rect class="tb-add" x="' + xA.toFixed(1) + '" y="' + yA.toFixed(1)
        + '" width="' + bw.toFixed(1) + '" height="' + (base - yA).toFixed(1)
        + '" fill="' + c.add + '"/>';
    }
    if(d.del > 0){
      bars += '<rect class="tb-del" x="' + xD.toFixed(1) + '" y="' + yD.toFixed(1)
        + '" width="' + bw.toFixed(1) + '" height="' + (base - yD).toFixed(1)
        + '" fill="' + c.del + '"/>';
    }
  });
  /* 日期上方数字带：上排当日上架（绿）、下排当日下架（红），与日期列一一对齐 */
  var nums = "";
  var yAdd = base + (narrow ? 19 : 21), yDel = base + (narrow ? 39 : 42);
  var yDay = base + NW + (narrow ? 15 : 17);
  data.forEach(function(o, i){
    var xx = cx(i).toFixed(1);
    nums += '<text class="tn-add" x="' + xx + '" y="' + yAdd + '" font-size="' + fsNum
      + '" font-weight="700" fill="' + c.add + '" text-anchor="middle">' + window.trendShort(o.add) + '</text>';
    nums += '<text class="tn-del" x="' + xx + '" y="' + yDel + '" font-size="' + fsNum
      + '" font-weight="700" fill="' + c.del + '" text-anchor="middle">' + window.trendShort(o.del) + '</text>';
    nums += '<text class="ax" x="' + xx + '" y="' + yDay + '" font-size="' + fsAx
      + '" font-weight="700" fill="' + c.muted + '" text-anchor="middle">' + o.day.slice(8) + '</text>';
  });
  box.innerHTML = head + '<svg viewBox="0 0 ' + W + ' ' + H
    + '" role="img" aria-label="近15天每日总上下线业务趋势柱状图">'
    + grid + bars + nums + '</svg>';
};
    window.drawHistTrend = __barDraw;
    try { window.drawHistTrend(); } catch (e) {}
  })();
  /* 用户设置本地持久化热补丁：缓存老框架没有 prefs 恢复逻辑，刷新后
     省份 / 归属 / 类型筛选会被重置为默认值。这里在脚本加载后立即把
     localStorage 里的设置恢复进 state 并重绘，且挂钩保存，直到用户清缓存。
     新框架内置同样逻辑（window.__tariffPrefs 已存在）则跳过。 */
  (function () {
    if (window.__tariffPrefs || !window.state) return;
    var KEY = 'tariffPrefs.v1:' + SITE;
    function read() { try { return JSON.parse(localStorage.getItem(KEY) || 'null'); } catch (e) { return null; } }
    function write() {
      try {
        var s = window.state;
        localStorage.setItem(KEY, JSON.stringify({
          prov: s.prov, op: s.op, h: s.h, anProv: s.anProv,
          q: { own: s.q.own, type: s.q.type, sort: s.q.sort, dir: s.q.dir },
          p: { own: s.p.own, type: s.p.type, sort: s.p.sort, dir: s.p.dir }
        }));
      } catch (e) {}
    }
    window.__tariffPrefs = { save: write, key: KEY };
    var raw = read();
    if (raw && typeof raw === 'object') {
      ['prov', 'op', 'h', 'anProv'].forEach(function (k) {
        if (typeof raw[k] === 'string') window.state[k] = raw[k];
      });
      ['q', 'p'].forEach(function (sc) {
        if (!raw[sc] || typeof raw[sc] !== 'object') return;
        ['own', 'type', 'sort', 'dir'].forEach(function (k) {
          if (typeof raw[sc][k] === 'string') window.state[sc][k] = raw[sc][k];
        });
      });
      try { if (window.renderHistory) window.renderHistory(); } catch (e) {}
    }
    document.addEventListener('click', function () { setTimeout(write, 80); }, true);
    window.addEventListener('pagehide', write);
    window.addEventListener('beforeunload', write);
    document.addEventListener('visibilitychange', function () {
      if (document.visibilityState === 'hidden') write();
    });
  })();
})();