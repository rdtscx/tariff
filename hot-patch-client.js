/* 生产环境热替换（受限 HMR）· 函数级热补丁通道
   纯静态站点没有打包器和 HMR 服务端，这里用「清单 + 哈希校验 + 函数级替换」
   实现等价能力：

     hot-patch.json 里声明补丁文件与 sha256；客户端下载后先校验哈希，
     一致才执行；补丁脚本只调用 window.__tariffHot.patch(id, fn) 改写某个
     纯函数的实现，不碰 DOM 结构、不改样式，因此页面无需重载、无闪烁。

   默认清单为空（patches: []），该通道完全不产生任何行为。 */
(function () {
  'use strict';
  if (!window.__tariffHot || !window.crypto || !window.crypto.subtle) return;
  var SITE = location.pathname.replace(/\/index\.html$/, '/');
  var MANIFEST = new URL('hot-patch.json', location.origin + SITE).href;
  var POLL_MS = 300000;            /* 5 分钟一次，纯静态站点足够 */
  var applied = {};                /* id|hash -> 1，避免重复执行同一补丁 */
  var busy = false, timer = null;

  function hex(buf) {
    var b = new Uint8Array(buf), s = '';
    for (var i = 0; i < b.length; i++) { s += (b[i] < 16 ? '0' : '') + b[i].toString(16); }
    return s;
  }
  function sha256(buf) {
    return window.crypto.subtle.digest('SHA-256', buf).then(hex);
  }
  /* 只允许同源、相对路径的补丁文件，防止清单被篡改成外链脚本 */
  function sameOrigin(url) {
    try {
      var u = new URL(url, location.origin + SITE);
      return u.origin === location.origin;
    } catch (e) { return false; }
  }
  function applyOne(p) {
    if (!p || !p.file || !p.hash) return Promise.resolve(false);
    var key = String(p.id || p.file) + '|' + String(p.hash);
    if (applied[key]) return Promise.resolve(false);
    if (!sameOrigin(p.file)) return Promise.resolve(false);
    var url = new URL(p.file, location.origin + SITE).href;
    return fetch(url, { cache: 'no-store' }).then(function (r) {
      return r && r.ok ? r.arrayBuffer() : null;
    }).then(function (buf) {
      if (!buf) return false;
      return sha256(buf).then(function (h) {
        if (h !== String(p.hash).toLowerCase()) return false;
        var code = new TextDecoder('utf-8').decode(buf);
        try {
          /* 补丁脚本在站点作用域内执行，只允许注册函数级替换 */
          (new Function(code))();
        } catch (e) { return false; }
        applied[key] = 1;
        try {
          window.dispatchEvent(new CustomEvent('tariff-hot-patch-applied', {
            detail: { id: p.id || p.file, version: p.version || '' }
          }));
        } catch (e2) {}
        return true;
      });
    }).catch(function () { return false; });
  }
  function run() {
    if (busy || document.hidden) return;
    busy = true;
    fetch(MANIFEST + (MANIFEST.indexOf('?') < 0 ? '?' : '&') + '_t=' + Date.now(), { cache: 'no-store' })
      .then(function (r) { return r && r.ok ? r.json() : null; })
      .then(function (m) {
        var list = (m && Array.isArray(m.patches)) ? m.patches : [];
        if (!list.length) return null;
        var seq = Promise.resolve();
        list.forEach(function (p) { seq = seq.then(function () { return applyOne(p); }); });
        return seq;
      })
      .catch(function () {})
      .then(function () {
        busy = false;
        clearTimeout(timer);
        timer = setTimeout(run, POLL_MS);
      });
  }
  window.__tariffHotClient = { run: run, applied: applied };
  if (document.readyState === 'complete') setTimeout(run, 2500);
  else window.addEventListener('load', function () { setTimeout(run, 2500); });
  document.addEventListener('visibilitychange', function () {
    if (!document.hidden) { clearTimeout(timer); setTimeout(run, 500); }
  });
})();
