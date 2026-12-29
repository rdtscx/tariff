#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""定时任务归类清单 + 四站「北京时间 0/2/4/6/8/10/12/14/16/18/20/22 十二回」节拍校验。

背景：2026-12-21 起四站抓取统一为每日 12 回，从北京时间 0 时开始，
严格按 0/2/4/6/8/10/12/14/16/18/20/22 整点执行。GitHub Actions cron 用 UTC，8 小时
时区偏移整除 4 小时，因此 UTC 每 4 小时整点 = 北京 8/12/16/20/0/4，
与要求的集合完全一致；UTC 2 小时槽边界（epoch % 7200 == 0）即北京
0/2/4/.../22 整点，闸门据此判定。

用法:
  python3 scripts/check_schedule.py            # 打印归类清单 + 校验结果
  python3 scripts/check_schedule.py --strict   # 不一致时非零退出（CI 用）
  python3 scripts/check_schedule.py --markdown # 仅输出 Markdown 归类表
"""
import argparse
import glob
import json
import os
import re
import sys

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF_DIR = os.path.join(ROOT, ".github", "workflows")
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from gen_prov_workflows import expected as prov_expected  # noqa: E402

# 分省分散抓取：四运营商 × 32 板块（全网+31省）+ 广电深圳 = 129 个独立定时任务
PROV_FILES = sorted(prov_expected())

# 四站抓取主链路：必须严格 12 回
FETCH_WORKFLOWS = ("mobile-build.yml", "unicom-build.yml",
                   "telecom-build.yml", "gb-build.yml")
EXPECTED_CRON = "0 */2 * * *"

# 归类：类别 → (说明, 文件名列表/匹配)
CATEGORIES = [
    ("A 四站整站兜底节拍 + V33 全站点跨仓编排", "每日 12 回，北京 0/2/4/.../22 整点；整点由启动脚本按 lane 全量派发分省任务（繁重 boost），仅派发失败才全量兜底",
     list(FETCH_WORKFLOWS)),
    ("A2 分省分散抓取", "129 个独立任务；四站点加速仓库各自执行，繁重板块由四站启动脚本整点 boost 派发，加速仓 cron 为冗余，主仓库仅保留手动兜底",
     PROV_FILES),
    ("A3 分省产物汇聚提交", "每 8 分钟探测，唯一串行消费者；等齐一轮并行任务后一次总结提交并派发省份包同步",
     ["prov-commit-worker.yml"]),
    ("B 自续心跳与兜底", "无独立 cron；只在节拍窗口内补触发，不产生额外抓取轮次",
     ["mobile-heartbeat.yml", "ops-heartbeat.yml", "build-watchdog.yml"]),
    ("B2 自动恢复与自愈守护", "每 10/20/30 分钟巡检；关键文件损坏/工作流停摆/产物滞留/全量包漏压/当前字段被旧快照覆盖自行恢复，不产生抓取轮次",
     ["auto-recover.yml", "hist-full-watchdog.yml", "current-field-guard.yml"]),
    ("C 派生同步", "跟随抓取产物 / 事件触发，不决定抓取开始时间",
     ["fetch-status.yml", "fetch-eta.yml", "history-pack-sync.yml", "bundle-sync.yml",
      "zip-sync.yml", "announce-sync.yml", "dingtalk-summary.yml",
      "line-sync.yml", "new-online-sync.yml", "prov-pack-sync.yml",
      "parallel-mirror-sync.yml", "stream-mesh-sync.yml", "henan-change-verify.yml",
      "refetch-verify.yml"]),
    ("D 监控报告与手动工具", "一次性/手动，不属于抓取节拍",
     ["log-report.yml", "deploy-lines.yml", "backfill-removed-details.yml",
      "backfill_removed.yml", "verify-backfill.yml"]),
]

BEIJING_SLOTS = tuple(range(0, 24, 2))


def load_on(path):
    with open(path, encoding="utf-8") as f:
        d = yaml.safe_load(f) or {}
    # PyYAML 1.1 把裸 on: 解析成布尔 True
    return d.get("on", d.get(True)) or {}


def crons(path):
    on = load_on(path)
    sch = on.get("schedule") or []
    if isinstance(sch, dict):
        sch = [sch]
    return [str(x.get("cron", "")).strip() for x in sch if isinstance(x, dict)]


def triggers(path):
    on = load_on(path)
    keys = []
    for k in on:
        keys.append("on" if k is True else str(k))
    return keys


def utc_hours(cron):
    """返回 cron 的小时集合；仅支持 */N 与显式列表。"""
    p = cron.split()
    if len(p) < 5:
        return set()
    h = p[1]
    if h.startswith("*/"):
        step = int(h[2:])
        return set(range(0, 24, step))
    if h == "*":
        return set(range(24))
    return {int(x) for x in h.split(",") if x.isdigit()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--strict", action="store_true")
    ap.add_argument("--markdown", action="store_true")
    args = ap.parse_args()

    files = sorted(f for f in os.listdir(WF_DIR) if f.endswith(".yml"))
    classified = {f: cat for cat, _, fs in CATEGORIES for f in fs if f in files}
    rows, errors = [], []

    for f in files:
        cs = crons(os.path.join(WF_DIR, f))
        tg = triggers(os.path.join(WF_DIR, f))
        cat = classified.get(f, "未归类")
        rows.append((f, cat, ", ".join(cs) or "-", ", ".join(t for t in tg if t != "schedule") or "-"))
        if f not in classified:
            errors.append("%s 未归入任何类别" % f)

    # 四站 cron 与节拍校验
    for f in FETCH_WORKFLOWS:
        p = os.path.join(WF_DIR, f)
        if not os.path.exists(p):
            errors.append("缺四站抓取工作流 %s" % f)
            continue
        cs = crons(p)
        if cs != [EXPECTED_CRON]:
            errors.append("%s cron 应为 %s，实为 %s" % (f, EXPECTED_CRON, cs))
        hours = utc_hours(cs[0]) if cs else set()
        bj = sorted((h + 8) % 24 for h in hours)
        if tuple(bj) != BEIJING_SLOTS:
            errors.append("%s UTC 小时 %s 换算北京为 %s，与 %s 不符"
                          % (f, sorted(hours), bj, list(BEIJING_SLOTS)))
        src = open(p, encoding="utf-8").read()
        for token, why in (("7200", "2 小时槽边界"), ("5400", "90 分钟节拍窗口"),
                           ("7200" if f != "mobile-build.yml" else "节拍校验通过",
                            "2 小时新鲜度阈值" if f != "mobile-build.yml" else "节拍闸门")):
            if token not in src:
                errors.append("%s 缺 %s（%s）" % (f, token, why))

    # 分省分散抓取：129 个任务齐全、错峰、节拍窗口与产物上传齐备。
    # 四仓库加速模式下定时任务由四个站点仓库各自承担，主仓库只留手动兜底，
    # 避免同一板块被主仓库与站点仓库重复抓取。
    four_repo = os.path.isfile(os.path.join(ROOT, ".github", "autorecover", "prov-sources.json"))
    prov_minutes = []
    for f in PROV_FILES:
        p = os.path.join(WF_DIR, f)
        if not os.path.exists(p):
            errors.append("缺分省抓取工作流 %s" % f)
            continue
        cs = crons(p)
        if four_repo:
            if cs:
                errors.append("%s 四仓库加速模式下主仓库不应自动定时启动，实为 %s" % (f, cs))
            if "workflow_dispatch" not in triggers(p):
                errors.append("%s 缺 workflow_dispatch 手动兜底" % f)
        else:
            if len(cs) != 1 or not re.match(r"^(\d|[12]\d|3[0-2]) \*/2 \* \* \*$", cs[0]):
                errors.append("%s cron 应为「<0~32> */2 * * *」，实为 %s" % (f, cs))
                continue
            prov_minutes.append(int(cs[0].split()[0]))
        src = open(p, encoding="utf-8").read()
        for token, why in (("7200", "2 小时槽边界"), ("5400", "90 分钟节拍窗口"),
                           ("prov_art.tar.gz", "本板块产物打包"),
                           ("actions/upload-artifact@v4", "产物上传")):
            if token not in src:
                errors.append("%s 缺 %s（%s）" % (f, token, why))
        if "merge_prov_commit.py" in src:
            errors.append("%s 不应直接提交（写入仓库只允许汇聚提交器）" % f)
    if prov_minutes and set(prov_minutes) != set(range(0, 33)):
        errors.append("分省 cron 错峰分钟应覆盖 0~32，实为 %s" % sorted(set(prov_minutes)))

    # V32 繁重板块自动分工：四站启动脚本必须接入分工派发器，分工表与台账一致
    plan_path = os.path.join(ROOT, ".github", "autorecover", "heavy-scopes.json")
    if not os.path.isfile(plan_path):
        errors.append("缺 V32 繁重分工表 heavy-scopes.json")
    else:
        with open(plan_path, encoding="utf-8") as f:
            hplan = json.load(f)
        if hplan.get("version") != "v32":
            errors.append("繁重分工表版本应为 v32")
        for f in FETCH_WORKFLOWS:
            src = open(os.path.join(WF_DIR, f), encoding="utf-8").read()
            site = f.split("-")[0]
            if "heavy_dispatch.py --site %s" % site not in src:
                errors.append("%s 未接入 V33 全站点分工派发器" % f)
            if "PROV_OK=$(curl" in src:
                errors.append("%s 仍用主仓 PROV_OK 误判跨仓分省链路（会退回不写历史的整站兜底）" % f)
            if "secrets.TARIFF_CROSS_TOKEN" not in src or "-eq 2" not in src:
                errors.append("%s 缺跨仓令牌或失败兜底退出码" % f)
        # V33 变化历史同步守门：抓取状态与历史汇聚产物必须绑定
        fs = open(os.path.join(WF_DIR, "fetch-status.yml"), encoding="utf-8").read()
        for token in ("--check-pending", "hist_pending",
                      "变化历史同步守门", "WF=prov-commit-worker.yml"):
            if token not in fs:
                errors.append("fetch-status.yml 缺 V33 历史同步守门要素：%s" % token)
        idx = open(os.path.join(ROOT, "index.html"), encoding="utf-8").read()
        if "ST.last.hist_pending" not in idx or '|hist:"' not in idx:
            errors.append("index.html 缺 V33 变化历史同步提示与刷新签名")
        for site in ("mobile", "unicom", "telecom", "gb"):
            s = (hplan.get("sites") or {}).get(site) or {}
            heavy = s.get("heavy") or []
            flat = [sc for row in (s.get("lanes") or []) for sc in row]
            if sorted(flat) != sorted(x.get("scope") for x in heavy):
                errors.append("V32 分工表 %s lanes 与 heavy 清单不一致" % site)
            for x in heavy:
                if x.get("boost") is not True:
                    errors.append("V32 分工表 %s-%s 缺 boost=true" % (site, x.get("scope")))
                wf = os.path.join(WF_DIR, "prov-%s-%s.yml" % (site, x.get("scope")))
                if os.path.isfile(wf):
                    txt = open(wf, encoding="utf-8").read()
                    if "github.event.inputs.boost" not in txt:
                        errors.append("%s 缺 boost 加速参数" % os.path.basename(wf))

    # 汇聚提交器：唯一串行写入者，节拍与串行组必须固定
    wp = os.path.join(WF_DIR, "prov-commit-worker.yml")
    if not os.path.isfile(wp):
        errors.append("缺汇聚提交器 prov-commit-worker.yml")
    else:
        wcs = crons(wp)
        if wcs != ["*/8 * * * *"]:
            errors.append("prov-commit-worker.yml cron 应为 */8 * * * *，实为 %s" % wcs)
        wsrc = open(wp, encoding="utf-8").read()
        for token, why in (("tariff-prov-commit", "全局串行并发组"),
                           ("prov_commit_worker.py", "串行汇聚脚本"),
                           ("actions: write", "删除 artifact 权限"),
                           ("prov-pack-sync.yml", "派生省份包同步"),
                           ("refetch-verify.yml", "V35 恢复全局五项标签二次抓取核验")):
            if token not in wsrc:
                errors.append("prov-commit-worker.yml 缺 %s（%s）" % (token, why))

    # V35 全局二次抓取核验恢复：与河南界限并存，派生同步前完成核验
    rv = os.path.join(WF_DIR, "refetch-verify.yml")
    if not os.path.isfile(rv):
        errors.append("缺全局二次抓取核验 refetch-verify.yml")
    else:
        rsrc = open(rv, encoding="utf-8").read()
        for token, why in (("workflow_dispatch", "手动兜底触发"),
                           ("Province Commit Worker", "汇聚后自动触发"),
                           ("framework-bundle", "与派生打包串行分组"),
                           ("REFETCH_TARGETED", "定向抓变动业务模式"),
                           ("verify_change_refetch.py", "五项标签二次抓取核验脚本"),
                           ('REFETCH_DEADLINE: "2700"', "覆盖移动多轮积压的核验预算"),
                           ("-X theirs", "rebase 冲突保留本地已核验产物")):
            if token not in rsrc:
                errors.append("refetch-verify.yml 缺 %s（%s）" % (token, why))
        vs = os.path.join(ROOT, "scripts", "verify_change_refetch.py")
        if not os.path.isfile(vs):
            errors.append("缺五项标签核验脚本 scripts/verify_change_refetch.py")
        else:
            vtxt = open(vs, encoding="utf-8").read()
            for token, why in (("TARGETED_REFEXCHERS", "四站定向二次抓取器"),
                               ("apply_corrections", "误判修正"),
                               ("henan_guard", "河南界限裁决窗口保护")):
                if token not in vtxt:
                    errors.append("verify_change_refetch.py 缺 %s（%s）" % (token, why))

    # V36 变化历史「当前全量字段」防旧值覆盖守门
    hf = os.path.join(ROOT, "scripts", "build_history_full.py")
    if not os.path.isfile(hf):
        errors.append("缺 scripts/build_history_full.py")
    else:
        hsrc = open(hf, encoding="utf-8").read()
        snap_block = hsrc.split("SNAP_KEYS = ", 1)[-1].split("\n", 1)[0]
        if "modified_before" in snap_block:
            errors.append("build_history_full.py SNAP_KEYS 混入 modified_before（变动前旧值会覆盖当前字段）")
        if "n in cur or n not in names" not in hsrc:
            errors.append("build_history_full.py 缺在架数据优先守卫")
    if not os.path.isfile(os.path.join(ROOT, "tests", "test_hist_cur_v36.py")):
        errors.append("缺 V36 当前字段修复回归测试")

    # V37 主站与三子站「旧快照覆盖在架当前字段」全链路防复发守门
    fx = os.path.join(ROOT, "scripts", "fix_current_fields.py")
    if not os.path.isfile(fx):
        errors.append("缺自动修正脚本 scripts/fix_current_fields.py")
    else:
        fsrc = open(fx, encoding="utf-8").read()
        for token, why in (("live_current", "在架字段提取"),
                           ("FRONTEND_PATCHES", "前端优先级补丁"),
                           ("--apply", "幂等自愈入口")):
            if token not in fsrc:
                errors.append("fix_current_fields.py 缺 %s（%s）" % (token, why))
    if not os.path.isfile(os.path.join(WF_DIR, "current-field-guard.yml")):
        errors.append("缺当前字段自动修正工作流 current-field-guard.yml")
    hsrc_now = open(hf, encoding="utf-8").read()
    if "item_fields" not in hsrc_now or "live_fields_from_items" not in hsrc_now:
        errors.append("build_history_full.py 未识别三子站 title/detail 在架结构")
    for page in ("index.html", "lt/index.html", "dx/index.html", "gd/index.html"):
        ptxt = open(os.path.join(ROOT, page), encoding="utf-8").read()
        if "__V37_CURRENT_FIRST" not in ptxt:
            errors.append("%s 缺 V37 当前字段优先补丁" % page)
    if not os.path.isfile(os.path.join(ROOT, "tests", "test_current_fields_v37.py")):
        errors.append("缺 V37 当前字段防复发回归测试")

    # V38 全历史去重守门：同日严格去重 + 跨日仅字段修改允许重合
    bed = os.path.join(ROOT, "pipelines", "business_event_dedup.py")
    if not os.path.isfile(bed) or "def dedup_history_events_v38(" not in open(bed, encoding="utf-8").read():
        errors.append("business_event_dedup.py 缺 V38 去重口径")
    dhs = open(os.path.join(ROOT, "scripts", "dedup_history_business.py"), encoding="utf-8").read()
    if "dedup_history_events_v38" not in dhs:
        errors.append("dedup_history_business.py 未接入 V38 去重")
    for page in ("index.html", "lt/index.html", "dx/index.html", "gd/index.html"):
        if "__V38_HIST_DEDUP" not in open(os.path.join(ROOT, page), encoding="utf-8").read():
            errors.append("%s 缺 V38 全历史去重补丁" % page)
    if not os.path.isfile(os.path.join(ROOT, "tests", "test_history_dedup_v38.py")):
        errors.append("缺 V38 全历史去重回归测试")

    # V39 强制全量抓取守门：每次都用全量收敛抓取，禁止噪声护栏抹除真实增删，
    # 且四站启动脚本节拍必须保持 "0 */2 * * *"
    pc = os.path.join(ROOT, "pipelines", "pipeline_common.py")
    pctxt = open(pc, encoding="utf-8").read() if os.path.isfile(pc) else ""
    if "FULL_FETCH = os.getenv" not in pctxt or "if FULL_FETCH:\n        return False" not in pctxt:
        errors.append("pipeline_common.py 缺 V39 强制全量开关")
    ft = open(os.path.join(ROOT, "pipelines", "mobile", "fetcher.py"), encoding="utf-8").read()
    if not re.search(r'FETCH_ROUNDS\s*=\s*max\(2,', ft) or not re.search(r'CONVERGE_IDLE\s*=\s*max\(2,', ft):
        errors.append("移动抓取器未启用 V39 多轮收敛全量")
    for name in ("mobile-build.yml", "unicom-build.yml", "telecom-build.yml", "gb-build.yml"):
        wtxt = open(os.path.join(WF_DIR, name), encoding="utf-8").read()
        if "__V39_FULL_FETCH" not in wtxt or '- cron: "0 */2 * * *"' not in wtxt:
            errors.append("%s 缺 V39 全量标记或节拍被改动" % name)
    prov_files = [p for p in glob.glob(os.path.join(WF_DIR, "prov-*.yml"))
                  if os.path.basename(p) not in ("prov-commit-worker.yml", "prov-pack-sync.yml")]
    for pf in prov_files:
        if "__V39_FULL_FETCH" not in open(pf, encoding="utf-8").read():
            errors.append("%s 缺 V39 全量标记" % os.path.basename(pf))
    if not os.path.isfile(os.path.join(ROOT, "tests", "test_full_fetch_v39.py")):
        errors.append("缺 V39 强制全量抓取回归测试")

    # V40 实际柱状图高度守门：四站线性刻度，柱高与实际条目数成正比
    for page in ("index.html", "lt/index.html", "dx/index.html", "gd/index.html"):
        ptxt = open(os.path.join(ROOT, page), encoding="utf-8").read()
        if "__TREND_V40_ACTUAL" not in ptxt or "function trendActualScale(v)" not in ptxt:
            errors.append("%s 缺 V40 实际柱状图高度刻度" % page)
        if "trendLogScale" in ptxt:
            errors.append("%s 仍残留对数刻度" % page)
    if not os.path.isfile(os.path.join(ROOT, "tests", "test_trend_actual_height_v40.py")):
        errors.append("缺 V40 实际柱状图高度回归测试")

    if args.markdown:
        print("| 工作流 | 类别 | cron(UTC) | 其它触发 |")
        print("|---|---|---|---|")
        for r in rows:
            print("| `%s` | %s | `%s` | %s |" % r)
        return 0

    print("[定时任务归类清单]  共 %d 个工作流" % len(files))
    for cat, desc, fs in CATEGORIES:
        print("  %s：%s" % (cat, desc))
        for f in fs:
            if f in files:
                c = ", ".join(crons(os.path.join(WF_DIR, f))) or "无 schedule"
                print("    - %-32s %s" % (f, c))
    print("\n[十二回节拍换算]")
    print("  UTC 0/2/.../22 → 北京 8/10/.../6 = 要求集合 0/2/.../22")
    print("  北京时间每日从 0 时开始（UTC 前一日 16:00），一天 12 回")
    print("  epoch % 7200 == 0 即北京 0/2/4/.../22 整点")

    if errors:
        print("\n发现 %d 处不一致：" % len(errors))
        for e in errors:
            print("  - " + e)
        return 1 if args.strict else 0
    print("\n四站抓取 cron 与节拍闸门一致，归类完整")
    return 0


if __name__ == "__main__":
    sys.exit(main())
