/* 数据线路择优与容灾（主站与三个子站共用）
   借鉴 ChinaMNOs 讯览台的 __ROUTES__ 容灾守卫 + fetchTimeout 连续超时升级：
     - 常态：数据请求走 GitHub Pages 同源线路（Service Worker 缓存优先，秒开/离线可用）；
     - 普通数据请求失败或 8s 超时：自动按 jsDelivr → raw.githubusercontent 顺序重试；
     - 变化历史 / 更新包等大文件不设超时，按累计时间判失败会误杀慢网下的加载；
     - 连续 3 次同源失败：10 分钟内优先走已探测最快的备用线路（择优选线），之后自动回主线；
     - 启动时并发探测三条线路的 version.json，记录延迟，供「择优选线」与排障使用。
   V22 四仓库并联：parallel-sources.json 声明四个站点加速仓库的 mirror 分支
   线路；对「打开站点就要载入 / 体积大」的白名单资源（更新包 gzip、latest、
   history、hist_full、qindex、announce、小包清单）并发竞速，首个可用响应
   立即返回、其余请求 abort 取消，胜出线路记为 parallelBest 供后续优先使用。
   竞速失败自动回落到原有顺序降级；非白名单请求完全沿用原链路，零额外流量。
   V23 关联修复：镜像 parallel.json 的 files 台账声明该仓库真实承载的文件，
   竞速只取「白名单 ∩ 台账」的交集，杜绝向镜像发必定 404 的请求；主仓三线路
   全失败时，镜像线路作为最后旁路纳入顺序降级，关联不再是单向装饰。
   HTML 导航线路仍由各页内联的跳线守卫管理：jsDelivr/raw 会把 .html 以
   text/plain 返回，不能作为整页导航线路，故这里只做「数据/更新包」级线路容灾。
   所有备用线路均实测返回 access-control-allow-origin: *，跨域 fetch 可用。
   V30 ghfast.top 数据加速旁路：ghfast.top 是 gh-proxy 系 GitHub 文件代理
   （https://ghfast.top/<原始 GitHub URL>），只支持 raw.githubusercontent.com /
   github.com 等 GitHub 文件，**不支持 rdtscx.github.io Pages 页面**，因此只
   接入「数据/更新包/清单」层（主仓 main + 四个加速仓 mirror 共 5 条），绝不
   用于 HTML 导航；且仅在探测确认 CORS 与 JSON 结构有效后才参与竞速/降级，
   优先级低于 Pages/jsDelivr/raw，故障自动剔除，不改动原有主链路。 */
(function () {
  'use strict';
  if (window.__TARIFF_LINES__) return;

  var GH_ORIGIN = 'https://rdtscx.github.io';
  var BASE = '/tariff/';
  var GHFAST_PREFIX = 'https://ghfast.top/';
  var GHFAST_UPSTREAM = 'https://raw.githubusercontent.com/';
  var LINES = {
    github: { base: '', name: 'GitHub Pages' },
    cdn: { base: 'https://cdn.jsdelivr.net/gh/rdtscx/tariff@main/', name: 'jsDelivr' },
    raw: { base: 'https://raw.githubusercontent.com/rdtscx/tariff/main/', name: 'raw.githubusercontent' }
  };
  var GHFAST_CFG = null;
  var TIMEOUT = 8000;
  /* 变化历史类大文件「不按累计时间判定失败」：
     之前的 60/45/30s 超时一到就掐断请求并切备用线路，备用线路返回未压缩
     的十几 MB，同样超时后报「数据线路全部不可用」→ loadHistory 抛错 →
     时间线显示加载失败。慢网/移动端下宁可让页面长时间加载，也不误判失败；
     只有真实网络错误或 5xx 才触发换线。其余小文件保留 8s 以便快速换线。 */
  function timeoutOf(rel) {
    if (/\/history\.json$/.test(rel)) return 0;
    if (/\/history_recent\.json$/.test(rel)) return 0;
    if (/\/qindex\.json$/.test(rel)) return 0;
    /* 增量更新包同理：包内含历史摘要，按时间掐断会让缓存永远不前进 */
    if (/\.json\.gz$/.test(rel)) return 0;
    return TIMEOUT;
  }
  var MIRRORS = Object.create(null);   /* V22：id -> {base, probe, paths, site} */
  var GHFAST_MIRRORS = Object.create(null); /* V30：ghfast.top 代理的四仓镜像旁路 */
  var RACE_CFG = { max: 3, probe_ms: 4000, whitelist: [
    /\.json\.gz$/, /(^|\/)latest\.json$/, /(^|\/)history\.json$/,
    /(^|\/)hist_full\.json$/, /(^|\/)qindex\.json$/, /(^|\/)announce\.json$/,
    /(^|\/)hpacks\/manifest\.json$/
  ] };
  var state = {
    line: 'github', failures: 0, degradedUntil: 0, switched: 0,
    probes: {}, lastError: '', best: 'github', startedAt: Date.now(),
    mirrors: MIRRORS, ghfastMirrors: GHFAST_MIRRORS,
    mirrorReady: false, mirrorBest: '', parallelBest: '',
    ghfastReady: false, ghfastBest: '',
    races: 0, raceWins: 0
  };
  window.__TARIFF_LINES__ = state;

  var nativeFetch = window.fetch ? window.fetch.bind(window) : null;
  if (!nativeFetch) return;

  function urlOf(input) {
    try {
      var raw = (typeof input === 'string') ? input : (input && input.url);
      return raw ? new URL(raw, location.href) : null;
    } catch (e) { return null; }
  }

  /* 只接管本站 data/ 下的 JSON 与 .json.gz（更新包）。
     HTML、脚本、图片、API 一律不接管，避免影响导航与框架缓存策略。 */
  function dataPath(u) {
    if (!u || u.origin !== GH_ORIGIN) return null;
    if (u.pathname.indexOf(BASE) !== 0) return null;
    var rel = u.pathname.slice(BASE.length);
    if (rel.indexOf('data/') === -1 && !/\/data\//.test(rel)) return null;
    if (!/\.json(\.gz)?$/.test(rel)) return null;
    return rel;
  }

  function lineOf(id) { return LINES[id] || MIRRORS[id] || GHFAST_MIRRORS[id] || null; }
  function altUrl(line, rel) {
    var l = lineOf(line);
    return l ? l.base + rel : '';
  }

  /* ── V22 并联竞速：只对白名单资源启用，且线路必须声明覆盖该路径 ── */
  function raceable(rel) {
    for (var i = 0; i < RACE_CFG.whitelist.length; i++) {
      if (RACE_CFG.whitelist[i].test(rel)) return true;
    }
    return false;
  }
  /* V23 关联：镜像 parallel.json 的 files 台账才是「该仓库真实有什么」的权威。
     无台账（旧镜像/降级）时只放行 V22 实际同步过的最小能力集，避免必 404 竞速。 */
  function mirrorHas(m, rel) {
    if (m.files && typeof m.files === 'object')
      return Object.prototype.hasOwnProperty.call(m.files, rel);
    return /\.json\.gz$/.test(rel) || /(^|\/)updates\/manifest\.json$/.test(rel);
  }
  function matchMirrors(rel) {
    var out = [];
    Object.keys(MIRRORS).concat(Object.keys(GHFAST_MIRRORS)).forEach(function (id) {
      var m = MIRRORS[id] || GHFAST_MIRRORS[id];
      if (m.ok === false) return;                 // 探测失败线路直接排除
      if (!mirrorHas(m, rel)) return;            // 台账未声明的文件绝不发往镜像
      var paths = m.paths || [];
      for (var i = 0; i < paths.length; i++) {
        if (!paths[i] || rel.indexOf(paths[i]) === 0) { out.push(id); return; }
      }
    });
    out.sort(function (a, b) {
      /* V30：ghfast.top 为第三方公益代理，优先级低于 Pages/jsDelivr/raw 镜像 */
      var ga = (GHFAST_MIRRORS[a] && GHFAST_MIRRORS[a].kind === 'ghfast') ? 1 : 0;
      var gb = (GHFAST_MIRRORS[b] && GHFAST_MIRRORS[b].kind === 'ghfast') ? 1 : 0;
      if (ga !== gb) return ga - gb;
      var pa = state.probes[a], pb = state.probes[b];
      return (pa && pa.ms || 99999) - (pb && pb.ms || 99999);
    });
    if (state.parallelBest && out.indexOf(state.parallelBest) >= 0) {
      out.splice(out.indexOf(state.parallelBest), 1);
      out.unshift(state.parallelBest);
    }
    /* unshift 后重新截断，保证候选数恒为 max-1（与 github 拼成 max 路竞速） */
    return out.slice(0, Math.max(0, RACE_CFG.max - 1));
  }
  /* 竞速/降级胜出的数据 JSON 写入同源长效缓存：无论胜出的是 GitHub Pages
     还是四个加速仓库的镜像线路，本地都建立同一份 CacheStorage 真值，
     下次打开直接命中；.json.gz 更新包本体不入库（同文件名 rev 会变化，
     忽略查询串的包缓存会锁死旧内容），由 pack-state 标记保证不重复下载。 */
  /* 识别线路胜出响应里的数据版本，供统一刷新闸门做跨仓库一致性核验；
     历史小包清单走 history 通道，其余站点数据走 site 通道。 */
  function versionFromJson(u, text) {
    var p = u.pathname;
    try {
      var j = JSON.parse(text);
      if (/\/data\/hpacks\/manifest\.json$/.test(p)) {
        return { channel: 'history', version: String(j.version || '') };
      }
      if (/\/data\/updates\/manifest\.json$/.test(p)) {
        return { channel: 'site', version: String(j.version || '') };
      }
      if (/\/data\/latest\.json$/.test(p)) {
        return { channel: 'site', version: String(j.updated || '') };
      }
      if (/\/data\/fetch_status\.json$/.test(p) && j.sites) {
        var v = '';
        Object.keys(j.sites).forEach(function (k) {
          var f = (j.sites[k] && j.sites[k].fetch) || '';
          if (f && f > v) v = f;
        });
        return { channel: 'site', version: v };
      }
    } catch (e) {}
    return null;
  }
  function cacheResponse(u, resp, lineId) {
    try {
      if (!resp || !resp.ok || !u || !('serviceWorker' in navigator)) return;
      if (!/\/data\/.*\.json$/.test(u.pathname)) return;
      var ct = (resp.headers && resp.headers.get('content-type')) || 'application/json; charset=utf-8';
      var key = new URL(u.href);
      key.search = ''; key.hash = '';
      resp.clone().arrayBuffer().then(function (buf) {
        var g = window.__tariffRefreshGate;
        if (g && buf.byteLength <= 512 * 1024) {
          try {
            var info = versionFromJson(key, new TextDecoder('utf-8').decode(buf));
            if (info && info.version) {
              var obs = g.observe((lineId || 'line') + ':' + key.pathname, info.version, '', info.channel);
              if (obs.stale) {
                /* 掐断此次老版本更新：与本地已部署包一致/更老，绝不回写旧数据 */
                try {
                  window.dispatchEvent(new CustomEvent('tariff-stale-update-cut', {
                    detail: { line: lineId || '', path: key.pathname, version: info.version,
                              channel: info.channel, local: obs.local }
                  }));
                } catch (e) {}
                return;
              }
            }
          } catch (e) {}
        }
        return navigator.serviceWorker.ready.then(function (reg) {
          var w = reg.active || navigator.serviceWorker.controller;
          if (w) w.postMessage({ type: 'cache-put', url: key.href,
                                 bytes: new Uint8Array(buf), contentType: ct });
        });
      }).catch(function () {});
    } catch (e) {}
  }

  /* 首个可用响应胜出，其余请求立即 abort；全部失败返回 null 由原降级链接管 */
  function raceFetch(u, rel, init, ids) {
    var ms = timeoutOf(rel), caller = init && init.signal;
    var ctrls = [], timers = [];
    function abortAll(except) {
      ctrls.forEach(function (c, i) {
        if (i === except) return;
        try { c.abort(); } catch (e) {}
      });
      timers.forEach(function (t) { if (t) clearTimeout(t); });
    }
    var reqs = ids.map(function (id, idx) {
      var c = new AbortController();
      ctrls.push(c);
      var opt = Object.assign({}, init || {}, { signal: c.signal });
      var target = id === 'github' ? u.href : altUrl(id, rel);
      if (!target) return Promise.reject(new Error('无线路地址'));
      var t = ms > 0 ? setTimeout(function () { try { c.abort(); } catch (e) {} }, ms) : null;
      timers.push(t);
      if (caller) {
        try { caller.addEventListener('abort', function () { try { c.abort(); } catch (e) {} }, { once: true }); } catch (e) {}
      }
      return nativeFetch(target, opt).then(function (resp) {
        if (t) clearTimeout(t);
        if (!resp) throw new Error('空响应');
        /* 4xx 是资源本身不存在，换线重试没有意义：视为该线路失败 */
        if (resp.status >= 400 && resp.status < 500) throw new Error('HTTP ' + resp.status);
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        return { id: id, resp: resp, idx: idx };
      }, function (err) { if (t) clearTimeout(t); throw err; });
    });
    state.races++;
    return new Promise(function (resolve) {
      var left = reqs.length, errs = 0;
      reqs.forEach(function (p) {
        p.then(function (win) {
          if (left === 0) return;
          left = 0;
          abortAll(win.idx);
          state.raceWins++;
          cacheResponse(u, win.resp, win.id);
          state.parallelBest = win.id === 'github' ? '' : win.id;
          if (win.id !== 'github') {
            state.line = win.id; state.switched++;
          }
          try { window.dispatchEvent(new CustomEvent('tariff-parallel-race', {
            detail: { line: win.id, url: rel, candidates: ids.length } })); } catch (e) {}
          resolve(win.resp);
        }, function () {
          errs++;
          if (left > 0 && --left === 0) resolve(null);
        });
      });
      if (!reqs.length) resolve(null);
    });
  }

  function timed(url, init, ms) {
    var opt = Object.assign({}, init || {});
    /* ms <= 0 表示不限时：不设超时 signal，请求可以一直等到自然完成 */
    if (!ms || ms <= 0) return nativeFetch(url, init || opt);
    /* 调用方自带的 signal 优先，不覆盖（避免掐断页面自己的取消逻辑） */
    if (opt.signal) return nativeFetch(url, opt);
    if (window.AbortSignal && AbortSignal.timeout) {
      opt.signal = AbortSignal.timeout(ms);
      return nativeFetch(url, opt);
    }
    var c = new AbortController();
    var t = setTimeout(function () { try { c.abort(); } catch (e) {} }, ms);
    opt.signal = c.signal;
    return nativeFetch(url, opt).then(function (r) { clearTimeout(t); return r; },
      function (e) { clearTimeout(t); throw e; });
  }

  function noteFailure(line, err) {
    state.lastError = String((err && err.message) || err || '');
    if (line === 'github') {
      state.failures++;
      if (state.failures >= 3) {
        state.degradedUntil = Date.now() + 10 * 60 * 1000;
        try { window.dispatchEvent(new CustomEvent('tariff-line-degraded', { detail: { best: state.best } })); } catch (e) {}
      }
    }
  }

  /* 原有「顺序降级」链路，完全保留：竞速失败或不在白名单时走这里 */
  function sequential(u, rel, init) {
    var prefer = Date.now() < state.degradedUntil ? state.best : 'github';
    var order = prefer === 'github' ? ['github', 'cdn', 'raw']
      : [prefer, 'github', prefer === 'cdn' ? 'raw' : 'cdn'];
    /* V30：ghfast.top 主仓数据旁路排在 Pages/jsDelivr/raw 之后，
       只有前面线路全部失败时才使用第三方代理，避免默认流量外泄。 */
    if (state.ghfastReady && state.probes.ghfast && state.probes.ghfast.ok
        && order.indexOf('ghfast') < 0) order.push('ghfast');
    /* V23：主仓三条线路全失败时，用「台账确实拥有该文件」的镜像线路兜底，
       让四个加速仓库真正成为关联旁路（Pages 构建排队/失败时尤其有用）。 */
    if (state.mirrorReady) {
      matchMirrors(rel).forEach(function (id) {
        if (order.indexOf(id) < 0) order.push(id);
      });
    }
    var i = 0;
    function attempt() {
      if (i >= order.length) return Promise.reject(new Error('数据线路全部不可用: ' + state.lastError));
      var line = order[i++];
      var target = line === 'github' ? u.href : altUrl(line, rel);
      return timed(target, init, timeoutOf(rel)).then(function (resp) {
        if (!resp) throw new Error('空响应');
        /* 明确 4xx 是资源本身不存在（如历史分片缺失），换线重试没有意义 */
        if (resp.status >= 400 && resp.status < 500) return resp;
        if (!resp.ok) throw new Error('HTTP ' + resp.status);
        if (line !== 'github') {
          cacheResponse(u, resp, line);
          state.line = line; state.switched++;
          try { window.dispatchEvent(new CustomEvent('tariff-line-switch', { detail: { line: line, url: rel } })); } catch (e) {}
        } else if (Date.now() >= state.degradedUntil) {
          state.failures = 0; state.line = 'github';
        }
        return resp;
      }).catch(function (err) {
        noteFailure(line, err);
        return attempt();
      });
    }
    return attempt();
  }

  /* 实时性清单/状态不走缓存命中，始终回源或竞速 */
  /* 实时性清单/状态不走缓存命中，始终回源或竞速；
     fetch_eta / fetch_progress 每轮抓取启动后都会更新，必须始终取最新值，
     否则会命中 site-bundle.zip 部署进 CacheStorage 的上一轮旧数据。 */
  var REALTIME_DATA = /(^|\/)(fetch_eta|fetch_progress|fetch_status|latest|manifest|version-days|framework)\.json$/;
  /* 长效缓存优先：二次打开时已落盘的数据直接从本地 CacheStorage 返回，
     不再对已缓存内容发起跨域并联竞速，做到「打开一次后只载入流式增量包」。 */
  function cacheHit(u, rel) {
    if (REALTIME_DATA.test(rel) || /\.json\.gz$/.test(rel) || !('caches' in window) || !caches.open)
      return Promise.resolve(null);
    return caches.open('tariff-site-v32').then(function (c) {
      return c.match(u.href, { ignoreSearch: true });
    }).catch(function () { return null; });
  }
  /* V38：大文件不参与并联竞速。
     更新包（.json.gz）与全量包（hist_full / history / history_recent）在
     10MB 级，两条线路同时下发时 body 往往在 abort 之前就已收完，等于把
     同一个大文件完整下载两遍、首屏带宽白白翻倍。这类资源改为同源优先、
     失败后才按原顺序降级，竞速只保留给 latest / manifest / announce 等小文件。 */
  var HEAVY_DATA = /(\.json\.gz$|\/hist_full\.json$|\/history\.json$|\/history_recent\.json$)/;
  function heavyData(rel) { return HEAVY_DATA.test(rel); }
  function fetchRemote(u, rel, init) {
    /* V22：白名单资源且镜像线路就绪 → 主仓 + 最快镜像并联竞速 */
    if (raceable(rel) && !heavyData(rel) && state.mirrorReady) {
      var mirrors = matchMirrors(rel);
      if (mirrors.length) {
        var ids = ['github'].concat(mirrors).slice(0, RACE_CFG.max);
        return raceFetch(u, rel, init, ids).then(function (resp) {
          return resp || sequential(u, rel, init);
        });
      }
    }
    return sequential(u, rel, init);
  }
  window.fetch = function (input, init) {
    var u = urlOf(input);
    var rel = dataPath(u);
    if (!rel) return nativeFetch(input, init);
    return cacheHit(u, rel).then(function (hit) {
      return hit || fetchRemote(u, rel, init);
    });
  };

  /* 探测结果会话级缓存 10 分钟：避免每次打开站点都并发发出 11 条
     _probe 外部请求与数据加载抢占连接；线路变更由 parallel-sources.json
     的在线读取与 10 分钟后的重新探测感知。 */
  var PROBE_KEY = 'tariffLineProbe.v1';
  /* 用 localStorage 而非 sessionStorage：浏览器新开标签页不会继承
     sessionStorage，会导致每开一个站点就重探测 10 条线路、与数据争带宽。 */
  function readProbe() {
    try {
      var o = JSON.parse(localStorage.getItem(PROBE_KEY) || 'null');
      return (o && Array.isArray(o.probes) && Date.now() - o.at < 10 * 60 * 1000) ? o.probes : null;
    } catch (e) { return null; }
  }
  function saveProbes(rs) {
    try { localStorage.setItem(PROBE_KEY, JSON.stringify({ at: Date.now(), probes: rs })); } catch (e) {}
  }

  /* 启动探测：三条线路同时拉 version.json，取首个成功且最快的一条作为降级首选。
     探测本身不阻断页面（异步），失败只记录，不影响主线。 */
  function probe(line) {
    var url = altUrl(line, 'version.json');
    if (line === 'github') url = new URL('version.json', location.origin + BASE).href;
    var t0 = Date.now();
    return timed(url + (url.indexOf('?') < 0 ? '?' : '&') + '_probe=' + t0,
      { cache: 'no-store' }, 4000).then(function (r) {
        if (!r || !r.ok) throw new Error('HTTP ' + (r && r.status));
        return { line: line, ms: Date.now() - t0, ok: true };
      }).catch(function (e) {
        return { line: line, ms: Date.now() - t0, ok: false, err: String((e && e.message) || e) };
      });
  }
  function applyProbes(rs) {
    rs.forEach(function (r) { state.probes[r.line] = r; });
    var ok = rs.filter(function (r) { return r.ok; }).sort(function (a, b) { return a.ms - b.ms; });
    if (ok.length && ok[0].line !== 'github') state.best = ok[0].line;
    window.__TARIFF_LINES_READY__ = true;
    try { window.dispatchEvent(new CustomEvent('tariff-lines-ready', { detail: state.probes })); } catch (e) {}
  }
  var cachedProbes = readProbe();
  if (cachedProbes) applyProbes(cachedProbes);
  else Promise.all(['github', 'cdn', 'raw'].map(probe)).then(function (rs) {
    saveProbes(rs);
    applyProbes(rs);
  });

  /* V22：读并联线路清单 → 注入四条镜像线路 → 并发轻量探测择优。
     清单不可读 / 探测全失败时 mirrorReady 仍为 true 但所有线路 ok=false，
     matchMirrors 自然返回空数组，全部请求回落原顺序降级链，能力不退步。 */
  function loadMirrors() {
    var url = new URL('parallel-sources.json', location.origin + BASE).href;
    return nativeFetch(url + '?_t=' + Date.now(), { cache: 'no-store' }).then(function (r) {
      return r && r.ok ? r.json() : null;
    }).catch(function () { return null; }).then(function (cfg) {
      if (!cfg || cfg.v !== 22 || !Array.isArray(cfg.lines)) return;
      /* 供 parallel-sites.js 复用，避免同一份小清单被同页请求两次 */
      window.__TARIFF_PARALLEL_SOURCES = cfg;
      var race = cfg.race || {};
      if (race.max) RACE_CFG.max = Math.max(2, Math.min(4, Number(race.max) || 3));
      if (race.probe_ms) RACE_CFG.probe_ms = Number(race.probe_ms) || 4000;
      if (Array.isArray(race.whitelist)) {
        try { RACE_CFG.whitelist = race.whitelist.map(function (s) { return new RegExp(s); }); } catch (e) {}
      }
      cfg.lines.forEach(function (l) {
        if (l && l.branch === 'mirror' && l.base && l.id) {
          MIRRORS[l.id] = { base: l.base, probe: l.probe, paths: l.paths || [],
                            site: l.site, ok: null };
        }
      });
      state.mirrorReady = true;
      loadGhfast(cfg);
      var ids = Object.keys(MIRRORS);
      var mpKey = PROBE_KEY + ':mirrors';
      var mp = null;
      try {
        var raw = localStorage.getItem(mpKey);
        var o = raw ? JSON.parse(raw) : null;
        if (o && o.states && Date.now() - o.at < 10 * 60 * 1000) mp = o.states;
      } catch (e) {}
      if (mp) {
        ids.forEach(function (id) {
          var s = mp[id];
          if (!s) return;
          MIRRORS[id].ok = s.ok;
          MIRRORS[id].files = s.files || null;
          MIRRORS[id].fingerprint = s.fingerprint || '';
          state.probes[id] = s.probe;
        });
        var okCached = ids.map(function (id) { return state.probes[id]; })
          .filter(function (r) { return r && r.ok; })
          .sort(function (a, b) { return (a.ms || 99999) - (b.ms || 99999); });
        state.mirrorBest = okCached.length ? okCached[0].line : '';
        try { window.dispatchEvent(new CustomEvent('tariff-mirrors-ready', {
          detail: { lines: ids, best: state.mirrorBest } })); } catch (e) {}
        return;
      }
      Promise.all(ids.map(function (id) {
        var m = MIRRORS[id];
        var target = m.base + (m.probe || 'parallel.json');
        var t0 = Date.now();
        return timed(target + (target.indexOf('?') < 0 ? '?' : '&') + '_probe=' + t0,
          { cache: 'no-store' }, RACE_CFG.probe_ms).then(function (r) {
            if (!r || !r.ok) throw new Error('HTTP ' + (r && r.status));
            return r.text();
          }).then(function (txt) {
            var j = {};
            try { j = JSON.parse(txt || '{}'); } catch (e) {}
            /* V23：files 台账 = 该镜像真实承载的文件（相对 /tariff/ 的路径） */
            m.ok = true;
            m.files = (j.files && typeof j.files === 'object') ? j.files : null;
            m.fingerprint = String(j.fingerprint || '');
            state.probes[id] = { line: id, ms: Date.now() - t0, ok: true, mirror: true,
                                 files: m.files ? Object.keys(m.files).length : 0 };
            return state.probes[id];
          }).catch(function (e) {
            m.ok = false; m.files = null;
            state.probes[id] = { line: id, ms: Date.now() - t0, ok: false, mirror: true,
                                 err: String((e && e.message) || e) };
            return state.probes[id];
          });
      })).then(function (rs) {
        var states = {};
        ids.forEach(function (id) {
          states[id] = { ok: MIRRORS[id].ok, files: MIRRORS[id].files || null,
                         fingerprint: MIRRORS[id].fingerprint || '', probe: state.probes[id] };
        });
        try { localStorage.setItem(mpKey, JSON.stringify({ at: Date.now(), states: states })); } catch (e) {}
        var ok = rs.filter(function (r) { return r.ok; }).sort(function (a, b) { return a.ms - b.ms; });
        state.mirrorBest = ok.length ? ok[0].line : '';
        try { window.dispatchEvent(new CustomEvent('tariff-mirrors-ready', {
          detail: { lines: ids, best: state.mirrorBest } })); } catch (e) {}
      });
    });
  }
  /* V30：ghfast.top 数据加速旁路。仅在清单声明、代理前缀合法、且探测确认
     CORS 与 JSON 结构有效后启用；探测结果缓存 10 分钟，失败自动剔除。 */
  function loadGhfast(cfg) {
    var g = cfg.ghfast;
    if (!g || !g.enabled || g.prefix !== GHFAST_PREFIX || g.upstream !== GHFAST_UPSTREAM
        || !Array.isArray(g.lines)) return;
    GHFAST_CFG = g;
    var gfLines = g.lines.filter(function (l) {
      return l && l.id && l.base && l.base.indexOf(GHFAST_PREFIX + GHFAST_UPSTREAM) === 0;
    });
    var key = PROBE_KEY + ':ghfast';
    var cached = null;
    try {
      var o = JSON.parse(localStorage.getItem(key) || 'null');
      if (o && o.states && Date.now() - o.at < 10 * 60 * 1000) cached = o.states;
    } catch (e) {}
    function applyStates(states) {
      gfLines.forEach(function (l) {
        var s = states[l.id] || { ok: false, files: null, fingerprint: '', ms: 99999 };
        if (l.site === '*') {
          LINES[l.id] = { base: l.base, name: 'ghfast.top', kind: 'ghfast' };
        } else {
          GHFAST_MIRRORS[l.id] = {
            base: l.base, probe: l.probe, paths: l.paths || [], site: l.site,
            kind: 'ghfast', ok: !!s.ok, files: s.files || null,
            fingerprint: s.fingerprint || ''
          };
        }
        state.probes[l.id] = s.probe || { line: l.id, ms: s.ms || 99999,
          ok: !!s.ok, ghfast: true, mirror: l.site !== '*' };
      });
      state.ghfastReady = true;
      var ok = Object.keys(state.probes).filter(function (id) {
        return state.probes[id] && state.probes[id].ghfast && state.probes[id].ok;
      }).map(function (id) { return state.probes[id]; })
        .sort(function (a, b) { return (a.ms || 99999) - (b.ms || 99999); });
      state.ghfastBest = ok.length ? ok[0].line : '';
      try { window.dispatchEvent(new CustomEvent('tariff-ghfast-ready', {
        detail: { lines: gfLines.map(function (l) { return l.id; }), best: state.ghfastBest }
      })); } catch (e) {}
    }
    if (cached) { applyStates(cached); return; }
    Promise.all(gfLines.map(function (l) {
      var target = l.base + (l.probe || 'version.json');
      var t0 = Date.now();
      return timed(target + (target.indexOf('?') < 0 ? '?' : '&') + '_gf=' + t0,
        { cache: 'no-store' }, Number(g.probe_ms) || 3500
      ).then(function (r) {
        if (!r || !r.ok) throw new Error('HTTP ' + (r && r.status));
        return r.text();
      }).then(function (txt) {
        var j = {};
        try { j = JSON.parse(txt || '{}'); } catch (e) { throw new Error('ghfast 非 JSON 响应'); }
        if (l.site === '*') {
          if (!j || (!j.hash && !j.bundle_hash)) throw new Error('version.json 内容异常');
        } else if (!j || (!j.files && !j.fingerprint)) {
          throw new Error('parallel.json 内容异常');
        }
        var ms = Date.now() - t0;
        return { id: l.id, ok: true, files: j.files || null,
                 fingerprint: String(j.fingerprint || ''), ms: ms,
                 probe: { line: l.id, ms: ms, ok: true, ghfast: true,
                          mirror: l.site !== '*',
                          files: j.files ? Object.keys(j.files).length : 0 } };
      }).catch(function (e) {
        var ms = Date.now() - t0;
        return { id: l.id, ok: false, files: null, fingerprint: '', ms: ms,
                 probe: { line: l.id, ms: ms, ok: false, ghfast: true,
                          mirror: l.site !== '*',
                          err: String((e && e.message) || e) } };
      });
    })).then(function (rs) {
      var states = {};
      rs.forEach(function (r) { states[r.id] = r; });
      try { localStorage.setItem(key, JSON.stringify({ at: Date.now(), states: states })); } catch (e) {}
      applyStates(states);
    });
  }
  loadMirrors();
})();
