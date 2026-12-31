#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""V39 强制全量抓取防回退回归测试。

背景：2026-12-28 实测证实单轮抓取 + 30% 噪声护栏会让官网在售业务
「官网有、平台搜不到」：
  - 移动北京 3 轮 UA 轮换并集比线上单轮多 18 条真实业务；
  - 电信北京官网实时 499 条中 27 条新增因变化率 54.7% > 30% 被整批抹除。
本测试确保四站每次都走全量收敛抓取，且启动节拍保持 0 */2 * * *。
"""
import glob
import importlib
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "pipelines"))

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("PASS", name)
    else:
        FAIL += 1
        print("FAIL", name, detail)


def rd(rel):
    with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
        return f.read()


def main():
    import pipeline_common as pc
    importlib.reload(pc)
    check("默认开启全量抓取", pc.FULL_FETCH is True)
    big = {"added": 27, "removed": 510, "modified": 45,
           "added_names": ["a%d" % i for i in range(27)],
           "removed_names": ["r%d" % i for i in range(510)],
           "modified_names": ["m%d" % i for i in range(45)]}
    check("全量模式不把真实增删判为噪声", not pc.is_sampling_noise(big, 982))
    kept = pc.mark_noise(big, 982)
    check("全量模式保留真实新增明细", len(kept["added_names"]) == 27)
    check("全量模式保留真实下架明细", len(kept["removed_names"]) == 510)
    check("全量模式保留字段修改", len(kept["modified_names"]) == 45)
    check("has_real_change 认真实增删", pc.has_real_change({"added": 27, "removed": 510}))

    # 显式关闭全量时可回退旧护栏（诊断/对照用）
    old = os.environ.get("FULL_FETCH")
    os.environ["FULL_FETCH"] = "0"
    try:
        importlib.reload(pc)
        check("FULL_FETCH=0 可回退噪声护栏", pc.is_sampling_noise(big, 982))
    finally:
        if old is None:
            os.environ.pop("FULL_FETCH", None)
        else:
            os.environ["FULL_FETCH"] = old
        importlib.reload(pc)

    # 移动多轮收敛默认参数：静态解析源码，避免守卫环境缺少 pycryptodome
    # 导致 import fetcher 失败（抓取器等运行时依赖只在抓取任务中安装）。
    ft = rd("pipelines/mobile/fetcher.py")
    def default_num(var):
        m = re.search(r'^%s\s*=\s*max\((\d+),\s*int\(os\.getenv\("%s"\)\s*or\s*"(\d+)"\)\)'
                      % (var, var), ft, re.M)
        return int(m.group(2)) if m else 0
    check("移动默认 FETCH_ROUNDS>=2", default_num("FETCH_ROUNDS") >= 2,
          default_num("FETCH_ROUNDS"))
    check("移动默认 CONVERGE_IDLE>=2", default_num("CONVERGE_IDLE") >= 2,
          default_num("CONVERGE_IDLE"))
    check("移动默认 QW_ROUNDS>=2", default_num("QW_ROUNDS") >= 2,
          default_num("QW_ROUNDS"))

    # 四站启动脚本 + 129 分省任务全部注入全量标记，且节拍不变
    wf = os.path.join(ROOT, ".github", "workflows")
    mains = ["mobile-build.yml", "unicom-build.yml", "telecom-build.yml", "gb-build.yml"]
    for name in mains:
        txt = rd(".github/workflows/" + name)
        check("%s 强制全量标记" % name, "__V39_FULL_FETCH" in txt and 'FULL_FETCH: "1"' in txt)
        check("%s 启动节拍保持每日 4 回" % name, '- cron: "0 0,4,12,16 * * *"' in txt)
    provs = [p for p in sorted(glob.glob(os.path.join(wf, "prov-*.yml")))
             if os.path.basename(p) not in ("prov-commit-worker.yml", "prov-pack-sync.yml")]
    missing = [os.path.basename(p) for p in provs
               if "__V39_FULL_FETCH" not in open(p, encoding="utf-8").read()]
    check("全部分省任务强制全量（%d 个）" % len(provs), len(provs) >= 128 and not missing,
          missing[:5])

    # 守卫与调度门禁接入
    guard = rd(".github/workflows/current-field-guard.yml")
    check("守卫工作流纳入 V39 全量自检", "test_full_fetch_v39.py" in guard)
    sched = rd("scripts/check_schedule.py")
    check("调度门禁纳入 V39", "V39 强制全量抓取守门" in sched)
    check("V39 回归测试存在", os.path.isfile(os.path.join(ROOT, "tests", "test_full_fetch_v39.py")))

    print("=== V39 PASS %d FAIL %d ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
