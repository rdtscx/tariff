# -*- coding: utf-8 -*-
"""__TREND_V40_ACTUAL 回归：四站柱状图按实际条目数线性高度展示。

用户口径：主站点与三个子站的每日上下线趋势柱状图，柱高必须与实际柱状图
数值成正比（线性刻度，而非 V16 的对数压缩）；计数仍与去重后的真实历史
明细严格同源（V38 去重 / V39 全量抓取口径不变）。
"""
import json, os, subprocess, tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGES = ["index.html", "lt/index.html", "dx/index.html", "gd/index.html"]
FAIL, TOTAL = [], 0


def check(name, cond, extra=""):
    global TOTAL
    TOTAL += 1
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if not cond else ""))
    if not cond:
        FAIL.append(name)


def rd(p):
    return open(os.path.join(ROOT, p), encoding="utf-8").read()


DRIVER = r'''
%s
const PH = 190;
const CASES = [1, 3, 8, 17, 79, 600, 1782, 1981, 46258];
const out = CASES.map(function(m){
  var S = trendActualScale(m);
  return { m:m, max:S.max, step:S.step, ticks:S.ticks,
           vals: [0, 1, 5, 10, 100, Math.max(1, m)].filter(function(v){ return v <= m; })
             .map(function(v){ var h = PH * S.frac(v); return [v, h, PH + 34 - h]; }) };
});
console.log(JSON.stringify({ PH:PH, cases:out }));
'''.replace("%s", "__FUNC__")


def run_js(page_src):
    a = page_src.index("function trendActualScale(v){")
    b = page_src.index("/* ── 真实统计缓存", a)
    fn = page_src[a:b]
    js = DRIVER.replace("__FUNC__", fn)
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as f:
        f.write(js)
        path = f.name
    try:
        r = subprocess.run(["node", path], capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            raise RuntimeError("node 执行失败: " + r.stderr[-400:])
        return json.loads(r.stdout)
    finally:
        os.unlink(path)


print("=== 1) 四站静态口径一致性 ===")
for p in PAGES:
    s = rd(p)
    check(p + " 有 V40 实际高度标记", "__TREND_V40_ACTUAL" in s)
    check(p + " 定义 trendActualScale 而非对数刻度",
          "function trendActualScale(v)" in s and "trendLogScale" not in s
          and "logScale.frac" not in s and "对数刻度" not in s)
    check(p + " 柱高由线性刻度 y(v) 计算",
          "var scale = trendActualScale(max);" in s
          and "function y(v){ return BASE - PH * scale.frac(v); }" in s
          and "height=\"' + (BASE - y(v)).toFixed(1)" in s)
    check(p + " 网格与提示改为实际高度",
          "scale.ticks.forEach(function(tv, k)" in s
          and "实际高度 · 点击日期查看当日业务明细" in s
          and "实际高度线性刻度" in s)
    check(p + " 计数与去重后明细同源保留",
          "function trendAddCount" in s and "function trendDelCount" in s
          and "return histDedupEvents(out);" in s
          and "e.ts + \"|\" + e.prov + \"|\" + e.kind + \"|\" + e.name" in s)

print("\n=== 2) Node 实跑页面刻度函数：柱高严格线性 ===")
for p in PAGES:
    res = run_js(rd(p))
    ph = res["PH"]
    for c in res["cases"]:
        m, top, step, ticks = c["m"], c["max"], c["step"], c["ticks"]
        check("%s max=%s 上限覆盖且为步长整数倍" % (p, m),
              top >= m and abs(top / step - round(top / step)) < 1e-9, (top, step))
        check("%s max=%s 纵轴从 0 起等距" % (p, m),
              ticks[0] == 0 and abs(ticks[-1] - top) < 1e-9
              and all(abs((ticks[i + 1] - ticks[i]) - step) < 1e-9 for i in range(len(ticks) - 1)),
              ticks)
        for v, h, yy in c["vals"]:
            check("%s max=%s 条目=%s 柱高=PH×v/top" % (p, m, v),
                  abs(h - ph * v / top) < 1e-9 and 0 <= h <= ph + 1e-9, (h, ph * v / top))
            check("%s max=%s 条目=%s 顶 y 与柱高互补" % (p, m, v),
                  abs((yy + h) - (ph + 34)) < 1e-9)
    big = [c for c in res["cases"] if c["m"] == 1782][0]
    hmap = dict((v, h) for v, h, _ in big["vals"])
    check("%s 高度比 = 条目数比（10 条 = 5 条 ×2）" % p,
          abs(hmap[10] / hmap[5] - 2.0) < 1e-12)
    check("%s 高度比 = 条目数比（100 条 = 10 条 ×10）" % p,
          abs(hmap[100] / hmap[10] - 10.0) < 1e-12)

print("\n=== 3) 预览源码同步 ===")
js = rd("chart-preview/chart.js")
check("预览使用 actualScale 线性刻度", "function actualScale(v)" in js and "logScale" not in js)
check("预览网格从 0 起实际高度", "SCALE.ticks.forEach" in js and "实际高度线性刻度" in js)

print("\n总计 %d 项，失败 %d 项" % (TOTAL, len(FAIL)))
if FAIL:
    print("失败项:", FAIL)
    raise SystemExit(1)
print("v40 四站实际柱状图高度回归全部通过")
