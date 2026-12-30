/* 热补丁：hist-signature
   通道自检补丁。实现与站点自带的 histSig 完全等价（四类计数拼签名），
   目的是让「清单 → 哈希校验 → 函数级替换」这条链路在生产环境真实跑通：
   页面不刷新、不闪烁，替换后渲染结果与替换前一致。
   后续要修某个纯函数的实现时，按同样格式新增 hotpatch/*.js 即可。 */
(function () {
  if (!window.__tariffHot) { return; }
  window.__tariffHot.patch('histSig', function (h) {
    return ((h && h.changes) || []).map(function (c) {
      return (c.added || 0) + '-' + (c.modified || 0) + '-' + (c.removed || 0) + '-' + (c.restored || 0);
    }).join('|');
  });
})();
