#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""离线模拟三站「新鲜度闸门」在 force / 节拍窗口 / 数据年龄组合下的真实行为。

回归背景（2026-12-20 四站全量拉取实测）：
  force=true 派发广电后，gate 打印「数据仍新鲜（<2 小时），本轮跳过」并输出
  skip=1，但各步骤靠分散的 `|| github.event.inputs.force == 'true'` 兜底照常
  抓取提交 —— 日志与实际行为相反；一旦某个步骤漏写兜底，force 轮次就会
  「半跑」（抓取执行但提交/缓存步骤被跳过），产生残缺轮次。
修复：force 在 gate 开头提前 exit 0，任何情况下都不输出 skip=1。
"""
import os
import re
import subprocess
import sys
import tempfile
import time
import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, ".github", "workflows")
GATE_FILES = ["unicom-build.yml", "telecom-build.yml", "gb-build.yml"]
FAIL = []
TOTAL = [0]


def check(name, cond, extra=""):
    TOTAL[0] += 1
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if not cond else ""))
    if not cond:
        FAIL.append(name)


def gate_run(path):
    """从 workflow 里抽出闸门步骤的 run 文本。"""
    try:
        import yaml
        d = yaml.safe_load(open(path, encoding="utf-8"))
        for st in (d["jobs"]["build"]["steps"] or []):
            if "新鲜度闸门" in str(st.get("name") or ""):
                return st.get("run") or ""
    except ImportError:
        txt = open(path, encoding="utf-8").read()
        m = re.search(r"id: gate\s*\n\s*run: \|\n((?:          .*\n)+)", txt)
        return m.group(1) if m else ""
    return ""


def _recent_slot_ts(now0):
    """最近一个已过的 UTC 目标槽（0/4/12/16）时间戳。"""
    dt = datetime.datetime.fromtimestamp(now0, datetime.timezone.utc)
    cand = [dt.replace(hour=h, minute=0, second=0, microsecond=0) for h in (0, 4, 12, 16)]
    past = [c for c in cand if c.timestamp() <= now0]
    return int(max(past).timestamp()) if past else int(cand[0].timestamp())


def simulate(run, force, age, slot_off, dispatch_rc=0):
    """把 gate 脚本里的外部依赖替换成可控输入，真实执行 bash 并返回 skip 值。"""
    s = run.replace("${{ github.event.inputs.force }}", "true" if force else "false")
    s = s.replace("${{ secrets.TARIFF_CROSS_TOKEN }}", "stub-token")
    s = re.sub(r'          U=\$\(curl .*?\|\| true\)\n', '          U="fake"\n', s, flags=re.S)
    s = re.sub(r'^\s*AGE=99999\s*$', '          AGE=%d' % age, s, flags=re.M)
    s = re.sub(r'^\s*if \[ -n "\$U" \]; then AGE=.*$', '', s, flags=re.M)
    now = _recent_slot_ts(int(time.time())) + slot_off
    with tempfile.TemporaryDirectory() as td:
        out = os.path.join(td, "out")
        sh = os.path.join(td, "gate.sh")
        # V33 起闸门通过跨仓分工派发器判定分省链路；离线模拟时提供可控桩，
        # 避免真实调用跨仓 API，专注校验 force/节拍/新鲜度与派发失败组合。
        os.makedirs(os.path.join(td, "scripts"), exist_ok=True)
        with open(os.path.join(td, "scripts", "heavy_dispatch.py"), "w", encoding="utf-8") as f:
            f.write("import sys\nsys.exit(%d)\n" % dispatch_rc)
        open(sh, "w", encoding="utf-8").write(s + "\n")
        env = dict(os.environ, GITHUB_OUTPUT=out, GITHUB_REPOSITORY="rdtscx/tariff", NOW=str(now))
        p = subprocess.run(["bash", "-e", sh], cwd=td, env=env, capture_output=True, text=True)
        val = ""
        if os.path.exists(out):
            m = re.search(r"skip=(\S+)", open(out, encoding="utf-8").read())
            val = m.group(1) if m else ""
        return p.returncode, val, p.stdout


def main():
    for fn in GATE_FILES:
        path = os.path.join(WF, fn)
        txt = open(path, encoding="utf-8").read()
        run = gate_run(path)
        print("\n=== %s ===" % fn)
        check(fn + " gate 脚本可抽取", bool(run))
        check(fn + " force 提前退出",
              'inputs.force }}" = "true"' in run and "exit 0" in run)
        check(fn + " 窗口判定按目标槽列表且不内联 force",
              'for h in 0 4 12 16' in run and 'in_slot=1' in run)
        check(fn + " 新鲜度阈值 9 小时", "[ \"$AGE\" -lt 32400 ]" in run)
        # 所有依赖 gate 的步骤都必须以 skip != '1' 为条件
        conds = re.findall(r"^\s*if: (.*steps\.gate\.outputs\.skip.*)$", txt, flags=re.M)
        check(fn + " 全部步骤统一依赖 gate 输出",
              len(conds) >= 2 and all("steps.gate.outputs.skip != '1'" in c for c in conds),
              conds)

        # 组合矩阵：force / age(秒) / since(秒) → 期望 skip
        # 组合矩阵：force / age(秒) / since(秒) → 期望 skip。
        # V33：分省链路由跨仓派发器保证，数据陈旧不再代表分省链路停摆；
        # 只有派发器返回 2（失败）才退回整站全量兜底。
        cases = [
            ("force+窗口外+新鲜", True, 600, 6000, "", 0),
            ("force+窗口外+陈旧", True, 20000, 6000, "", 0),
            ("force+窗口内+新鲜", True, 600, 1200, "", 0),
            ("非窗口+新鲜", False, 600, 6000, "1", 0),
            ("非窗口+陈旧", False, 20000, 6000, "1", 0),
            ("窗口内+新鲜", False, 600, 1200, "1", 0),
            ("窗口内+陈旧", False, 20000, 1200, "1", 0),
            ("窗口内+派发失败兜底", False, 20000, 1200, "", 2),
        ]
        for label, force, age, since, want, drc in cases:
            rc, got, stdout = simulate(run, force, age, since, dispatch_rc=drc)
            check(fn + " " + label, rc == 0 and got == want,
                  "rc=%s skip=%r want=%r log=%r" % (rc, got, want, stdout[-200:]))
            if force:
                check(fn + " " + label + " 日志宣称强制",
                      "本轮强制执行全量抓取" in stdout and "本轮跳过" not in stdout)

    print("\n共 %d 项检查，失败 %d 项" % (TOTAL[0], len(FAIL)))
    if FAIL:
        print("失败项: " + ", ".join(FAIL))
        return 1
    print("闸门 force/节拍/新鲜度组合行为回归全部通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
