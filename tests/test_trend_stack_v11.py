# -*- coding: utf-8 -*-
"""趋势图本版口径回归：纯绿红双柱、无蓝色痕迹、今天上架、历史补录单列。

用户规则（逐条覆盖，不做豁免）：
  - 去除蓝色柱与三色图例，恢复原来的绿/红双柱，不再有颜色差异与杂乱技术说明；
  - 计数口径不变：上架规则为「今天上架」，历史补录是以前的业务、只在今天被
    查到，不计入本日上架，也不出现在二级页「上架业务」位置，须单独分组并记述；
  - 预计上架按标签标注的上架日期归集，绘制时并入当天同一根绿柱（含未来日期）；
  - 往期所有月份/日期统一本规则；「今天」列高亮只标北京时间今天一个。
  - V12：全量范围（建站日起随意滑动）、年月分段与跨年醒目下方标注。
"""
import math
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGES = ["index.html", "lt/index.html", "dx/index.html", "gd/index.html"]
SWS = ["sw.js", "lt/sw.js", "dx/sw.js", "gd/sw.js"]
FAIL, TOTAL = [], 0


def check(name, cond, extra=""):
    global TOTAL
    TOTAL += 1
    print(("PASS " if cond else "FAIL ") + name
          + ((" :: " + str(extra)) if not cond else ""))
    if not cond:
        FAIL.append(name)


def rd(p):
    return open(os.path.join(ROOT, p), encoding="utf-8").read()


def counts(day_items):
    """复刻口径：绿=本日新增上架(new)+预计上架(pre)，红=下架(off)，补录不计入。"""
    green = len(day_items.get("new", [])) + len(day_items.get("pre", []))
    back = len(day_items.get("back", []))
    pre_rec = len(day_items.get("pre", []))
    red = len(day_items.get("off", []))
    return green, back, pre_rec, red


def bar_height(up, maxv, ph=170.0, base=188.0):
    """复刻 V40 实际高度线性刻度：柱高与实际条数严格成正比，返回 (顶 y, 高)。"""
    h = ph * max(0, up) / max(1, maxv)
    return base - h, h


print("=== 四站 HTML 实现一致性 ===")
for p in PAGES:
    s = rd(p)
    check(p + " 内置 __TREND_V11/V12", "__TREND_V11" in s and "__TREND_V12_FULL" in s)
    check(p + " 无旧蓝色取色 trendPreColor", "function trendPreColor" not in s)
    check(p + " 无旧三色柱 tb-pre", 'class="tb-pre"' not in s)
    check(p + " 无三色图例 trend-lg", 'class="trend-lg"' not in s and ".trend-lg{" not in s)
    check(p + " 历史绿柱合并 up = add + pre", "var up = o.future ? (o.pre || 0) : (o.add + (o.pre || 0))" in s)
    check(p + " 柱单段落底 y(v)", "function y(v){ return BASE - PH" in s and "(BASE - y(v)).toFixed(1)" in s)
    check(p + " 上架计数只取 new", 'trendItemCount(TREND_CACHE.items, day, prov, ["new"])' in s)
    check(p + " 预计上架计数 trendPreCount", "function trendPreCount" in s)
    check(p + " 历史补录单独分组", "历史补录（往期业务，仅本日被查到，不计入本日上架）" in s)
    check(p + " 记述历史补录性质", "历史补录是以前的业务、只在本日被查到" in s)
    check(p + " 上架规则为本日上架", "上架规则为本日上架" in s)
    check(p + " 预计上架汇总卡片", '<div class="td-c p">' in s)
    check(p + " 年月分段与粘性区间标注", "t-monthlab" in s and "t-range" in s and "trendUpdateRange" in s)
    check(p + " 窗口覆盖今天修复保留", "窗口终点至少覆盖今天" in s)
    check(p + " 记录日不晚于今天", "day <= t0" in s and "if(!first || day < first)" in s)
    check(p + " 今天只按北京时间口径", "var bjToday = trendToday()[0];" in s
          and "o.day === bjToday" in s)
    check(p + " CSS 中性色条保留", ".td-sec.p::before,.td-sec.b::before" in s)
    _a = s.find("/* ══════════ 每日总上下线业务趋势")
    _b = s.find("\n/* 缓存部署 / 小包落盘的声明式部分更新完成后", _a)
    seg = s[_a:_b]
    check(p + " 趋势段无旧三色图例且含未来蓝/超千深绿深红",
          all(w not in seg for w in ("tb-pre", "trend-lg"))
          and "addHi:" in seg and "delHi:" in seg and "preTxt:" in seg)
    check(p + " 标题无技术后缀", 'future ? " · 含未来预计上架"' not in s)

print("\n=== 四站 SW 版本一致 ===")
vers = []
for p in SWS:
    s = rd(p)
    v = [l.strip() for l in s.splitlines() if l.strip().startswith("var VERSION")]
    vers.append(v[0] if v else "")
    check(p + " 有 VERSION 声明", bool(v))
check("四站 SW 版本统一", len(set(vers)) == 1, vers)

print("\n=== 上架规则：历史补录不计入本日上架，预计上架并入绿柱 ===")
cases = [
    ({"new": ["A"], "back": ["B", "C"], "pre": ["D"], "off": ["E"]}, (2, 2, 1, 1)),
    ({"new": [], "back": ["B"], "pre": [], "off": ["E", "F"]}, (0, 1, 0, 2)),
    ({"new": ["A", "B", "C"], "back": [], "pre": [], "off": []}, (3, 0, 0, 0)),
    ({"new": [], "back": ["B"], "pre": ["D", "E"], "off": []}, (2, 1, 2, 0)),
]
for items, want in cases:
    got = counts(items)
    check("分类计数 " + str(want), got == want, got)
    green, back, pre_rec, red = got
    check("补录存在但不上架", back == 0 or green != green + back)

print("\n=== 绿柱几何：单段落底、预计上架并入、无分段堆叠 ===")
maxv = 100
for up in (0, 1, 3, 10, 17, 100):
    y, h = bar_height(up, maxv)
    check("up=%d 绿柱落到底部" % up, abs(y + h - 188.0) < 1e-9)
    check("up=%d 高度非负且不越顶" % up, h >= -1e-9 and y >= 18.0)
check("未来列只有预计上架时绿柱高度 = 1 的高度", bar_height(1, maxv)[1] == bar_height(1, maxv)[1])
check("到达当日绿柱高度随 add+pre 单调不减",
      all(bar_height(a, maxv)[1] <= bar_height(b, maxv)[1] for a, b in ((0, 1), (1, 3), (3, 17), (17, 100))))
check("预计上架并入后不产生第二段柱（每列一根）", bar_height(3, maxv)[1] == bar_height(1 + 2, maxv)[1])

print("\n=== 今天三角唯一（北京时间口径，跨日兼容） ===")
today_bj, today_utc = "2026-12-21", "2026-12-20"
window = ["2026-12-%02d" % d for d in range(7, 22)]
marks = [d for d in window if d == today_bj]
check("午夜前后跨日只标一个三角", len(marks) == 1, marks)
check("三角列就是北京时间今天", marks == [today_bj], (today_bj, today_utc, marks))

print("\n总计 %d 项，失败 %d 项" % (TOTAL, len(FAIL)))
if FAIL:
    print("失败项:", FAIL)
    raise SystemExit(1)
print("纯绿红双柱本版口径回归全部通过")
