/* V22 四仓库并联加速 · 长效缓存映射（主站与三个子站共用）
   ------------------------------------------------------------------
   用户要求：四个关联子仓库并联运行、并行至主站与三个子站；所有载入本地
   的缓存皆为长效缓存；打开框架站点时自动把长效缓存映射出来，并请求新数据
   压缩包流式载入站点并更新，加速展示速度。

   本模块只做「映射与观测」，不接管 fetch、不删除缓存、不改变数据真值：
     1) 打开框架站点即向 Service Worker 发 cache-map 消息，枚举 tarif-site-v*
        长效缓存里本站的 data/*.json 与 .pack-state 标记，构建内存映射；
     2) 映射写入 localStorage 长效台账（无 TTL，不因会话结束失效），并派发
        tariff-cache-map 事件，页面框架可据此直接渲染已缓存数据（秒开）；
     3) 读 parallel-sources.json 得到四仓库并联线路表，注入
        window.__TARIFF_PARALLEL__，供 line-router 竞速与排障使用；
     4) 新数据压缩包的流式载入、解压与并行写缓存仍由 update-client.js +
        line-router.js + SW apply-pack 负责（本模块不重复下载任何包）。

   所有能力均带 try/catch 与降级：SW 不可用、清单不可读、localStorage 被禁，
   都只让映射为空，绝不影响原有加载链路。 */
(function () {
  'use strict';
  var SITE = location.pathname.replace(/\/index\.html$/, '/');
  if (SITE.slice(-1) !== '/') SITE += '/';
  var MAP_KEY = 'tariffParallelMap.v1:' + SITE;
  var SOURCES = new URL('parallel-sources.json', location.origin + '/tariff/').href;
  var state = {
    site: SITE, map: null, sources: null, lines: null,
    ready: false, at: 0, error: ''
  };
  window.__TARIFF_PARALLEL__ = state;

  function emit(type, detail) {
    try { window.dispatchEvent(new CustomEvent(type, { detail: detail })); } catch (e) {}
  }
  function readLedger() {
    try { return JSON.parse(localStorage.getItem(MAP_KEY) || 'null'); } catch (e) { return null; }
  }
  function writeLedger(v) {
    try { localStorage.setItem(MAP_KEY, JSON.stringify(v)); } catch (e) {}
  }
  function rel(url) {
    try {
      var u = new URL(url);
      if (u.pathname.indexOf('/tariff/') !== 0) return '';
      var p = u.pathname.slice('/tariff/'.length);
      return /\/(data|lt\/data|dx\/data|gd\/data)\//.test('/' + p) || /^data\//.test(p) ? p : '';
    } catch (e) { return ''; }
  }

  /* ① 长效缓存映射：CacheStorage 是唯一真值，台账只是它的索引。 */
  function cacheMap() {
    if (!('serviceWorker' in navigator) || !navigator.serviceWorker.ready) return Promise.resolve(null);
    return navigator.serviceWorker.ready.then(function (reg) {
      var worker = reg.active || navigator.serviceWorker.controller;
      if (!worker) return null;
      return new Promise(function (resolve) {
        var ch = new MessageChannel(), done = false;
        var timer = setTimeout(function () { if (!done) { done = true; resolve(null); } }, 8000);
        ch.port1.onmessage = function (ev) {
          if (done) return;
          done = true; clearTimeout(timer);
          resolve(ev.data && ev.data.ok ? ev.data : null);
        };
        worker.postMessage({ type: 'cache-map' }, [ch.port2]);
      });
    }).catch(function () { return null; });
  }

  function buildMap(data) {
    var files = {}, packs = {}, count = 0;
    (data && data.urls || []).forEach(function (u) {
      var r = rel(u);
      if (!r || !/\.json(\.gz)?$/.test(r)) return;
      /* 包状态标记用绝对 URL 匹配（rel 没有前导斜杠），与 update-client.js
         ensurePackStates 的口径一致：CacheStorage 才是长效缓存的唯一真值。 */
      var m = /\/data\/updates\/\.pack-state\/(.+)__([0-9a-zA-Z]+)\.json$/.exec(u);
      if (m) { try { packs[decodeURIComponent(m[1])] = m[2]; } catch (e) { packs[m[1]] = m[2]; } return; }
      if (r.indexOf('data/updates/') >= 0 && /\.json\.gz$/.test(r)) return; // 包本体不进缓存
      files[r] = { url: u };
      count++;
    });
    return { v: 22, site: SITE, at: Date.now(), files: files, packs: packs, count: count,
             long_lived: true };
  }

  function mapNow() {
    var cached = readLedger();
    if (cached && cached.v === 22) { state.map = cached; emit('tariff-cache-map', cached); }
    return cacheMap().then(function (data) {
      var m = buildMap(data);
      if (m.count || Object.keys(m.packs).length || !cached) {
        state.map = m;
        writeLedger(m);            /* 长效台账：不设过期、不清理缓存条目 */
        emit('tariff-cache-map', m);
      }
      return m;
    });
  }

  /* ② 并联线路清单：同源小文件，SW 走网络优先 + 离线回退长效缓存。 */
  function sourcesNow() {
    /* 同页已有线路清单（line-router 先拿到）时直接复用，少发一次请求 */
    if (window.__TARIFF_PARALLEL_SOURCES) {
      return Promise.resolve(window.__TARIFF_PARALLEL_SOURCES);
    }
    return fetch(SOURCES + '?_t=' + Date.now(), { cache: 'no-store' }).then(function (r) {
      return r && r.ok ? r.json() : null;
    }).catch(function () { return null; }).then(function (j) {
      if (!j || j.v !== 22) return null;
      state.sources = j;
      state.lines = j.lines || [];
      state.bundle = j.bundle || null;
      if (state.map && state.bundle) {
        state.map.framework = state.bundle;
        emit('tariff-cache-map', state.map);
      }
      state.ready = true;
      state.at = Date.now();
      emit('tariff-parallel-ready', j);
      return j;
    });
  }

  window.addEventListener('tariff-lines-ready', function (ev) {
    state.probes = (ev && ev.detail) || null;
    emit('tariff-parallel-state', state);
  });
  window.addEventListener('tariff-line-switch', function (ev) {
    state.lastSwitch = (ev && ev.detail) || null;
  });
  /* 更新包完成（流式载入 + 并行写缓存）后立刻刷新长效缓存映射 */
  window.addEventListener('tariff-pack-complete', function () { mapNow(); });
  document.addEventListener('visibilitychange', function () {
    if (!document.hidden) mapNow();
  });

  mapNow();
  sourcesNow();
})();
