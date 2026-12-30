/* 声明式部分更新（Declarative Partial Updates）· 流式更新通道
   参考 Chrome for Developers《声明式部分更新》(2026-05-19)：
     https://developer.chrome.google.cn/blog/declarative-partial-updates?hl=zh-CN

   本站把该文的两组新 API 用在「小型压缩包落盘后流式更新站点」这条链路上：

   1) 无序流式传输：<template for="..."> + <?marker name="..."> 处理指令。
      页面在历史区放了名为 tariff-hist-stream 的 marker；每落盘一个小包，
      就把 <template for="tariff-hist-stream">…<?marker …></template> 作为 HTML
      流追加进文档，由 <template for> 声明式地替换/续接占位内容，无需 JS 直接
      定位 DOM 中的每个片段，也不需要等所有包就绪。
   2) 新版静态 / 流式 HTML 插入 API：setHTMLUnsafe / streamHTMLUnsafe /
      streamAppendHTMLUnsafe。解压后的内容以 Streams API 分块写入：
        readable.pipeThrough(new TextDecoderStream()).pipeTo(el.streamHTMLUnsafe())
      浏览器边收边解析，不必等全部 HTML 到齐；这正是文章所说的
      「无需等到所有新内容都可供平台使用」。

   能力分级（渐进增强，Chrome 148+ 开启实验特性即为原生路径）：
     原生 streamHTMLUnsafe → 官方 html-setters-polyfill → 最简 insertAdjacentHTML 兜底
     原生 <template for>    → 官方 template-for-polyfill（MutationObserver 补扫）
   两个官方 polyfill 由 Chrome 团队发布（Apache-2.0），本地托管，无外部 CDN 依赖。
*/
(function () {
  'use strict';
  var PATCH_NAME = 'tariff-hist-stream';
  var caps = {
    stream: typeof Element !== 'undefined' && typeof Element.prototype.streamHTMLUnsafe === 'function',
    /* 以能力探测结果为准：只暴露 htmlFor 属性、但 <template for> 未启用时不能算原生可用 */
    templateFor: !!window.__dpuNative,
    htmlSettersPolyfill: typeof Element !== 'undefined' && typeof Element.prototype.streamAppendHTMLUnsafe === 'function',
    templateForPolyfill: !window.__dpuNative,
    textDecoderStream: !!window.TextDecoderStream,
    decompressionStream: !!window.DecompressionStream,
    writableStream: !!window.WritableStream
  };
  window.__tariffPartialCaps = caps;
  var state = { patches: 0, updates: 0, chunks: 0, last: '', error: '' };
  window.__tariffPartialState = state;

  function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }

  /* 文章示例：response.body.pipeThrough(new TextDecoderStream())。
     TextDecoderStream 缺失时用等价 TransformStream 补齐，保证字符串流形态一致。 */
  function decode(byteStream) {
    if (caps.textDecoderStream) return byteStream.pipeThrough(new TextDecoderStream());
    if (!window.TransformStream) return null;
    var dec = new TextDecoder('utf-8');
    return byteStream.pipeThrough(new TransformStream({
      transform: function (chunk, ctrl) { ctrl.enqueue(dec.decode(chunk, { stream: true })); },
      flush: function (ctrl) { var t = dec.decode(); if (t) ctrl.enqueue(t); }
    }));
  }

  /* 字符串分块流：pull 按需生产，天然带背压，不等全部内容就绪。 */
  function stringStream(chunks) {
    var i = 0;
    if (!window.ReadableStream) return null;
    return new ReadableStream({
      pull: function (ctrl) {
        if (i >= chunks.length) { ctrl.close(); return; }
        ctrl.enqueue(chunks[i++]);
      }
    });
  }

  function writableFor(el, mode) {
    var name = mode === 'append' ? 'streamAppendHTMLUnsafe'
      : mode === 'prepend' ? 'streamPrependHTMLUnsafe' : 'streamHTMLUnsafe';
    if (el && typeof el[name] === 'function') {
      try { return el[name](); } catch (e) {}
    }
    return null;
  }

  /* 最老浏览器兜底：没有 WritableStream/polyfill 时，逐块收集后一次插入。
     只用于极端兼容，不影响渐进增强的主路径。 */
  function fallbackInto(el, readable, mode) {
    if (!readable || !readable.getReader) return Promise.resolve(false);
    var reader = readable.getReader(), buf = '';
    function pump() {
      return reader.read().then(function (r) {
        if (r.done) {
          if (mode === 'append') el.insertAdjacentHTML('beforeend', buf);
          else if (mode === 'prepend') el.insertAdjacentHTML('afterbegin', buf);
          else el.innerHTML = buf;
          return true;
        }
        buf += r.value;
        return pump();
      });
    }
    return pump();
  }

  /* 与文章一致的流式插入：readable(Uint8Array|string) → TextDecoderStream →
     el.streamHTMLUnsafe() 返回的 WritableStream。 */
  function streamInto(el, readable, mode) {
    if (!el || !readable) return Promise.resolve(false);
    var w = writableFor(el, mode);
    if (w && readable.pipeTo) {
      return readable.pipeTo(w).then(function () { return true; }, function (e) {
        state.error = String(e && e.message || e); return false;
      });
    }
    return fallbackInto(el, readable, mode).catch(function () { return false; });
  }

  /* 无序流式传输：把 <template for> 片段作为 HTML 流追加进文档。
     模板内再放一条 <?marker name> 处理指令，实现文章里的「多次更新」。 */
  function patch(html, name) {
    name = name || PATCH_NAME;
    var target = document.body;
    if (!target) return Promise.resolve(false);
    var chunks = [
      '<template for="' + name + '">',
      String(html || ''),
      '<?marker name="' + name + '">',
      '</template>'
    ];
    var s = stringStream(chunks);
    if (!s) return Promise.resolve(false);
    return streamInto(target, s, 'append').then(function (ok) {
      if (ok) {
        state.patches++;
        state.last = String(html || '').replace(/<[^>]*>/g, '').slice(0, 80);
        try {
          window.dispatchEvent(new CustomEvent('tariff-partial-patch', {
            detail: { name: name, patches: state.patches, native: caps.templateFor }
          }));
        } catch (e) {}
      }
      return ok;
    });
  }

  function patchStatus(text) {
    /* 状态条只保留最新一条：状态每包都会刷新，不清旧节点会让 DOM 无限堆积 */
    try {
      var olds = document.querySelectorAll('.hs-line');
      for (var i = 0; i < olds.length; i++) { olds[i].parentNode.removeChild(olds[i]); }
    } catch (e) {}
    return patch('<span class="hs-line">' + String(text || '') + '</span>');
  }

  /* 小压缩包完全落盘后：从本地框架已落盘的小包合并出完整历史，
     再以 streamHTMLUnsafe 逐块写入 #tlBox —— 落盘后流式更新站点，
     无需整页刷新，也无需等全部 HTML 片段生成完毕。 */
  var updating = null;
  /* 小包落盘后（或页面启动时）：从本地框架已落盘的小包合并出完整历史，
     再以 streamHTMLUnsafe 逐块写入 #tlBox —— 落盘后流式更新站点，
     无需整页刷新，也无需等全部 HTML 片段生成完毕。
     不再要求 mode==='packs'：缓存缺任一包时 load() 会叠加完整基线返回
     'full'/'packs'，此时同样必须把最新记录应用到页面，否则用户看到
     「抓取状态已有变化历史，主站变化历史却没加载出来」。 */
  function updateFromPacks() {
    if (updating) return updating;
    var h = window.__tariffHistory, adopt = window.__tariffHistAdopt;
    if (!h || !adopt) return Promise.resolve(false);
    updating = h.load().then(function (entries) {
      if (!entries || !entries.length) return false;
      var box = document.getElementById('tlBox');
      if (!box) return false;
      /* 与页面当前展示对比，完全一致就不重复写入（声明式更新通道天然幂等） */
      var curN = 0, curMax = '';
      try {
        var dh = window.D && window.D.history;
        if (dh && dh.length) { curN = dh.length; curMax = String(dh[0].ts || ''); }
      } catch (e) {}
      var newMax = String(entries[entries.length - 1].ts || '');
      /* 'noop' = 缓存内容与页面展示一致，无需写入也不必整页刷新 */
      if (state.updates > 0 && curN === entries.length && curMax === newMax) return 'noop';
      /* 精准 DOM 修补优先：逐天小包落盘时只动真正变化的条目，
         不整块重绘、不闪烁；列表尚未渲染（首屏还没出过列表）时
         才回落到整块声明式流式写入。 */
      if (box.querySelector('.ti') && typeof window.__tariffHistPatch === 'function') {
        var pr = null;
        try { pr = window.__tariffHistPatch(entries); } catch (e) { pr = null; }
        if (pr) {
          state.updates++;
          state.chunks = 0;
          try {
            window.dispatchEvent(new CustomEvent('tariff-partial-update', {
              detail: { entries: entries.length, chunks: 0, native: false,
                        mode: 'patch', added: pr.added, changed: pr.changed, total: pr.total }
            }));
          } catch (e) {}
          try {
            window.dispatchEvent(new CustomEvent('tariff-cache-deploy', {
              detail: { entries: entries.length, chunks: 0, source: 'patch' }
            }));
          } catch (e) {}
          return true;
        }
      }
      var r;
      try { r = adopt(entries); } catch (e) { state.error = String(e && e.message || e); return false; }
      if (!r || !r.chunks || !r.chunks.length) return false;
      var hint = document.getElementById('hHint');
      if (hint && r.hint) hint.textContent = r.hint;
      var s = stringStream(r.chunks);
      if (!s) return false;
      return streamInto(box, s, 'set').then(function (ok) {
        if (!ok) return false;
        state.updates++;
        state.chunks = r.chunks.length;
        try {
          window.dispatchEvent(new CustomEvent('tariff-partial-update', {
            detail: { entries: entries.length, chunks: r.chunks.length,
                      native: caps.stream, mode: h.state.mode }
          }));
        } catch (e) {}
        try {
          window.dispatchEvent(new CustomEvent('tariff-cache-deploy', {
            detail: { entries: entries.length, chunks: r.chunks.length, source: 'cache' }
          }));
        } catch (e) {}
        return true;
      });
    }).catch(function (e) {
      state.error = String(e && e.message || e); return false;
    }).then(function (v) { updating = null; return v; });
    return updating;
  }

  /* 缓存部署：页面启动后主动读取本地框架已落盘的小包渲染历史区，
     不依赖网络、不等待新包。用户刷新/大退/重进浏览器时，本地缓存立刻
     作为站点部署来源，随后后台只补「本地没有」的更新包并流式更新。 */
  function deployFromCache() {
    if (!window.__tariffHistory || !window.__tariffHistAdopt) return;
    try { updateFromPacks(); } catch (e) {}
  }
  if (document.readyState === 'complete') setTimeout(deployFromCache, 800);
  else window.addEventListener('load', function () { setTimeout(deployFromCache, 800); });

  window.__tariffPartial = {
    caps: caps, state: state, decode: decode, stringStream: stringStream,
    streamInto: streamInto, patch: patch, patchStatus: patchStatus,
    updateFromPacks: updateFromPacks
  };

  /* 两条压缩更新包落盘链路共用同一条声明式状态条：
     · 变化历史小包（history-pack-client）逐个落盘
     · 站点数据更新包（update-client）逐个落盘 */
  /* 单包落盘即应用：按天倒序逐个落盘的每一包，解压后立刻把新增记录
     精准插入列表，不必等全部包就绪——用户先看到最近的，再往上补齐更早的天。 */
  window.addEventListener('tariff-hist-pack-day', function (ev) {
    var d = (ev && ev.detail) || {};
    if (!d.entries || !window.__tariffHistPatch) { return; }
    try {
      var pr = window.__tariffHistPatch(d.entries);
      if (pr && pr.added) {
        state.updates++;
        try {
          window.dispatchEvent(new CustomEvent('tariff-partial-update', {
            detail: { day: d.day, entries: d.entries.length, added: pr.added, total: pr.total, mode: 'patch-day' }
          }));
        } catch (e) {}
      }
    } catch (e) { state.error = String(e && e.message || e); }
  });
  window.addEventListener('tariff-hist-pack-applied', function (ev) {
    var d = (ev && ev.detail) || {};
    patchStatus('历史小包 ' + (d.done || 0) + '/' + (d.total || 0) + ' · ' + (d.day || ''));
  });
  window.addEventListener('tariff-pack-applied', function (ev) {
    var d = (ev && ev.detail) || {};
    patchStatus('站点更新包 ' + (d.done || 0) + '/' + (d.total || 0));
  });
  window.addEventListener('tariff-hist-pack-complete', function (ev) {
    var d = (ev && ev.detail) || {};
    patchStatus('全部落盘 ' + (d.count || 0) + ' 包 · 声明式部分更新');
    /* 与 refreshPage 竞争：本通道成功即由 history-pack-client 跳过整页刷新。
       把 Promise 挂出来，refreshPage 等它出结果再决定是否回落整页刷新，
       避免同一份小包被流式渲染两次。
       竞态加固：若「启动时的缓存部署」正在进行，不能直接复用它 —— 那次读的是
       本包落盘前的缓存，会让刚落盘的最新历史漏掉。等它结束后再基于最新缓存
       重新合并一次，保证 complete 一定对应最新的本地框架内容。 */
    var again = function () {
      try { return updateFromPacks(); } catch (e) { return Promise.resolve(false); }
    };
    try {
      window.__tariffPartialPending = (updating || Promise.resolve()).then(again);
    } catch (e) {
      window.__tariffPartialPending = Promise.resolve(false);
    }
  });
})();
