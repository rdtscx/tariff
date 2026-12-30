/* 数据层：版本变化检测 + 精准 DOM 修补
   纯静态站点拿不到 WebSocket 服务端，等价做法是轻量轮询小清单：
   版本一变就只补「本地缓存里没有」的小包，落盘后按 ts 精准插入对应条目，
   不整页刷新、不重绘列表、不打断滚动与展开状态。

   轮询对象是 data/hpacks/manifest.json（几 KB），命中浏览器/SW 缓存，
   网络开销可忽略；页面隐藏时不轮询。 */
(function () {
  'use strict';
  var SITE = location.pathname.replace(/\/index\.html$/, '/');
  var MANIFEST = new URL('data/hpacks/manifest.json', location.origin + SITE).href;
  var POLL_MS = 60000;
  var last = '', busy = false, timer = null, seen = false;

  function pull() {
    if (busy || document.hidden) return;
    busy = true;
    fetch(MANIFEST + (MANIFEST.indexOf('?') < 0 ? '?' : '&') + '_live=' + Date.now(), { cache: 'no-store' })
      .then(function (r) { return r && r.ok ? r.json() : null; })
      .then(function (m) {
        var v = m ? String(m.version || '') : '';
        if (!v) return null;
        if (!seen) { seen = true; last = v; return null; }
        if (v === last) return null;
        var prev = last; last = v;
        try {
          window.dispatchEvent(new CustomEvent('tariff-live-change', {
            detail: { version: v, prev: prev }
          }));
        } catch (e) {}
        /* 只让补包通道去下「缺的那几包」，再由落盘回调精准插入列表 */
        try {
          window.dispatchEvent(new CustomEvent('tariff-hist-gap', { detail: { version: v } }));
        } catch (e) {}
        return null;
      })
      .catch(function () {})
      .then(function () {
        busy = false;
        clearTimeout(timer);
        timer = setTimeout(pull, POLL_MS);
      });
  }
  window.__tariffLive = { pull: pull, get version() { return last; } };
  if (document.readyState === 'complete') setTimeout(pull, 6000);
  else window.addEventListener('load', function () { setTimeout(pull, 6000); });
  document.addEventListener('visibilitychange', function () {
    if (!document.hidden) { clearTimeout(timer); setTimeout(pull, 800); }
  });
})();
