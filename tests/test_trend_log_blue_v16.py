# -*- coding: utf-8 -*-
"""__TREND_V16_LOG + __TREND_V40_ACTUAL 回归：未来日期蓝色预计上架柱 + 实际高度线性刻度 + 超1000 深绿/深红。"""
import math, os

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


print("=== 1) 四站柱状图：未来蓝色 / 实际高度 / 超千深绿深红 ===")
for p in PAGES:
    s = rd(p)
    check(p + " __TREND_V16_LOG + __TREND_V40_ACTUAL 标记", "__TREND_V16_LOG" in s and "__TREND_V40_ACTUAL" in s)
    check(p + " 实际高度线性刻度函数与映射", "function trendActualScale(v)" in s
          and "function y(v){ return BASE - PH * scale.frac(v); }" in s)
    check(p + " 线性刻度均匀网格且无对数残留", "scale.ticks.forEach(function(tv, k)" in s
          and "trendShort(tv)" in s and "trendLogScale" not in s)
    check(p + " 标题提示实际高度", "实际高度 · 点击日期查看当日业务明细" in s)
    check(p + " 未来日期以北京时间今天为界且只含预计上架",
          "if(seen[d] || d <= t0 || !(trendPreCount(d, prov) > 0)){ return; }" in s
          and "out.push({ day:d, add:0, pre:trendPreCount(d, prov), del:0, future:true });" in s)
    check(p + " 预计上架蓝色标签取 .p-pre 同色系",
          'document.querySelector(".p-pre")' in s and "preTxt:" in s and "pre: dark ?" in s)
    check(p + " 未来只画蓝色预计上架单柱",
          "var pairs = o.future" in s and '[up, cc - bw * 0.62, bw * 1.24, c.pre, c.preTxt, "预计上架", ".94"]' in s)
    check(p + " 未来分组浅蓝底 + 蓝色标题",
          'class="t-futbg"' in s and '" style="fill:' in s
          and "c.preTxt" in s and "预计上架 · " in s)
    check(p + " 超1000条目按数据改深绿/深红",
          "var BIG = 1000" in s and "up > BIG ? c.addHi : c.add" in s
          and "o.del > BIG ? c.delHi : c.del" in s
          and "addHi: dark ?" in s and "delHi: dark ?" in s)
    check(p + " 数值颜色与柱色同源", "tcol = p[4]" in s and 'fill="' + "' + tcol" in s)
    check(p + " aria-label 说明新口径", "实际高度线性刻度" in s and "未来日期蓝色预计上架" in s)

print("\n=== 2) 预览源码同步 ===")
js = rd("chart-preview/chart.js")
check("预览实际高度线性刻度", "function actualScale(v)" in js)
check("预览未来蓝柱", "C.pre, C.preTxt, '预计上架'" in js)
check("预览超千深绿深红", "const BIG = 1000" in js and "C.addHi" in js and "C.delHi" in js)
check("预览分组标题预计上架", "预计上架 · ${FUTURE.length} 天" in js)

print("\n=== 3) 实际高度线性刻度几何复刻 ===")
def actual_scale(v):
    m = max(1, float(v))
    raw = m / 4
    p = 10 ** math.floor(math.log(raw) / math.log(10))
    step = 1 * p
    if raw > 1 * p: step = 2 * p
    if raw > 2 * p: step = 5 * p
    if raw > 5 * p: step = 10 * p
    if step < 1: step = 1
    top = max(step, math.ceil(m / step - 1e-9) * step)
    ticks, t = [], 0
    while t <= top + step * 0.001:
        ticks.append(round(t))
        t += step
    return top, ticks, lambda n: max(0, min(1, max(0, float(n)) / top))

for mx, want_top, want_ticks in [(8, 8, [0, 2, 4, 6, 8]),
                                 (600, 600, [0, 200, 400, 600]),
                                 (1782, 2000, [0, 500, 1000, 1500, 2000])]:
    top, ticks, frac = actual_scale(mx)
    check("max=%s 上限=%s" % (mx, want_top), top == want_top, top)
    check("max=%s 网格=%s" % (mx, want_ticks), ticks == want_ticks, ticks)
    check("max=%s 最高柱不超顶" % mx, 0 < frac(mx) <= 1)
check("柱高与实际条数严格成正比", abs(actual_scale(1782)[2](8) / actual_scale(1782)[2](1782) - 8 / 1782) < 1e-12)
check("单调性", all(actual_scale(1782)[2](a) < actual_scale(1782)[2](b) for a, b in ((0, 1), (1, 8), (8, 77), (77, 1782))))

print("\n总计 %d 项，失败 %d 项" % (TOTAL, len(FAIL)))
if FAIL:
    print("失败项:", FAIL)
    raise SystemExit(1)
print("v40 未来蓝柱 / 实际高度 / 超千深绿深红回归全部通过")
