/* 轻量预取 + 增量热更新（主站与三个子站共用）
   1) 首屏只预取框架数据、公告、历史摘要、全网和默认省份，不再拉 31 省全量与全部历史分片；
   2) 其他省份/历史分片在用户点开时加载，由 SW 写入同一份长期缓存，第二次打开直接命中；
   3) 版本变化时只对上述轻量集合做条件校验，变化的文件才下载正文（GitHub Pages 支持 304）。
   缓存统一由 Service Worker 写入 tariff-site-v*，与页面、子站共用同一份 CacheStorage。 */
(function () {
  var META_KEY = 'tariffPrefetch.v1:';

  function sitePath() {
    return location.pathname.replace(/\/index\.html$/, '/');
  }

  function isSubSite() {
    return /\/(lt|dx|gd)\/$/.test(sitePath());
  }

  function dataBase() {
    return window.DATA_BASE || './data/';
  }

  function abs(name) {
    try { return new URL(dataBase() + name, location.href).href; } catch (e) { return dataBase() + name; }
  }

  function unique(list) {
    var seen = {}, out = [];
    list.forEach(function (u) { if (u && !seen[u]) { seen[u] = 1; out.push(u); } });
    return out;
  }

  function fetchLatest() {
    var u = abs('latest.json') + '?_fresh=1&_t=' + Date.now();
    return fetch(u, { cache: 'no-store' }).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; });
  }

  function buildList(latest) {
    /* 只预取“打开就会看到”的轻量集合：框架数据、公告、历史摘要、全网、默认省份。
       31 省全量与 400+ 历史分片不再首屏预取，改为用户点开时按需加载并由 SW 长期缓存。
       这样首屏从上百 MB 降到个位数 MB，同时保留“看过一次后秒开”。 */
    var list = [abs('latest.json'), abs('announce.json'), abs('history_recent.json'), abs('quanguo.json')];
    var def = latest && latest.default;
    if (typeof def === 'string' && /^[a-z0-9_-]+$/.test(def)) list.push(abs(def + '.json'));
    return Promise.resolve(unique(list));
  }

  function send(urls, fresh, version) {
    if (!('serviceWorker' in navigator)) return Promise.resolve(false);
    return navigator.serviceWorker.ready.then(function (reg) {
      var worker = reg.active || navigator.serviceWorker.controller;
      if (!worker) return false;
      return new Promise(function (resolve) {
        var ch = new MessageChannel();
        var done = false;
        var timer = setTimeout(function () { if (!done) { done = true; resolve(false); } }, 30 * 60 * 1000);
        ch.port1.onmessage = function (ev) {
          if (done) return;
          done = true; clearTimeout(timer);
          resolve(!!(ev.data && ev.data.ok));
        };
        worker.postMessage({ type: 'prefetch-site', urls: urls, fresh: fresh, version: version }, [ch.port2]);
      });
    }).catch(function () { return false; });
  }

  var running = false;
  function run() {
    if (running || !navigator.onLine) return;
    var conn = navigator.connection || {};
    if (conn.saveData) return; /* 用户开启省流量模式时不后台预取 */
    running = true;
    fetchLatest().then(function (latest) {
      if (!latest) return;
      var key = META_KEY + sitePath();
      var seen = '';
      var at = 0;
      /* 台账改会话级：不再长期占用 localStorage，关闭标签页即释放。
         版本比对/条件校验逻辑不变，未变化的文件服务端仍只回 304。 */
      try { seen = sessionStorage.getItem(key) || ''; at = +(sessionStorage.getItem(key + ':at') || 0); } catch (e) {}
      /* 版本变化必须校验；即使版本号没变，超过 24 小时也做一次条件校验，
         防止个别脚本只改数据、没改 latest.updated 时长期读旧缓存。 */
      var fresh = seen !== String(latest.updated || '') || !at || (Date.now() - at > 24 * 3600 * 1000);
      return buildList(latest).then(function (urls) {
      return send(urls, fresh, latest.updated).then(function (ok) {
        if (ok) {
          try {
            sessionStorage.setItem(key, String(latest.updated || ''));
            sessionStorage.setItem(key + ':at', String(Date.now()));
          } catch (e) {}
        }
      });
      });
    }).catch(function () {}).then(function () { running = false; });
  }

  function start() {
    /* 不再申请 navigator.storage.persist 持久化储存：长效缓存由既有
       SW CacheStorage 负责，本预取器只在会话内做轻量条件校验。 */
    var started = false;
    function go() { if (started) return; started = true; run(); }
    /* 先在长效框架包部署完成后再补核心数据，避免首屏抢带宽；
       事件未到时短兜底，绝不让轻量预取拖慢主链路。 */
    window.addEventListener('tariff-bundle-updated', function () { setTimeout(go, 400); });
    window.addEventListener('tariff-bundle-ready', function () { setTimeout(go, 400); });
    setTimeout(go, isSubSite() ? 3000 : 6000);
    /* 断网恢复后允许重试（go 只会执行一次，这里直接再跑一轮失败的预取） */
    window.addEventListener('online', function () { setTimeout(run, 3000); });
  }

  if (document.readyState === 'complete') start();
  else window.addEventListener('load', start);
})();
