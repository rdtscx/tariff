#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成「四运营商 × 每省一个」独立定时抓取工作流。

沿用现有抓取管线，只把整站 32 板块的大任务拆成 129 个单板块定时任务：
  - 中国移动 / 中国联通 / 中国电信 / 中国广电 × (全网 + 31 省) = 128
  - 中国广电额外「深圳」板块 = 1
每个任务有独立 cron（0~32 分钟错峰，UTC 槽 0/4/12/16 = 北京 8/12/20/0
每日 4 回节拍），单板块抓取约 1~5 分钟，互不等待；启动再加 0~40 秒 run_id
抖动，避免 schedule 批量延迟后瞬时并发打爆上游必经端点。

架构（三次真实压测后定稿）：
  prov-*.yml fetch job —— 完全并行：抓单板块 → 构建产物 → 打包上传 artifact，
                          绝不写仓库（129 路乐观 git push 曾 16 次重试仍耗尽）。
  prov-commit-worker.yml —— 唯一串行消费者：每 8 分钟扫描 prov-* artifact，
                          逐个下载、调用 scripts/merge_prov_commit.py 增量合并
                          提交、成功后删除 artifact，末尾统一派发省份包同步。
  job 级 concurrency 串行提交方案被否定：GitHub 同组最多保留 1 个 pending，
  后到任务会把先到的 pending 提交 job 取消。故写入仓库只保留单一消费者。

用法:
  python3 scripts/gen_prov_workflows.py            # 生成到 .github/workflows/
  python3 scripts/gen_prov_workflows.py --check    # 只校验，不写文件
"""
import argparse
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF_DIR = os.path.join(ROOT, ".github", "workflows")
# 五次全量抓取实测的 (站点,板块) 平均耗时台账；决定「耗时越长越先启动」的错峰顺序
DURATION_LEDGER = os.path.join(ROOT, ".github", "autorecover", "prov-durations.json")
# V32 繁重板块分工表：繁重板块的自动 cron 移交四站启动脚本整点并行派发（boost=true）
HEAVY_PLAN = os.path.join(ROOT, ".github", "autorecover", "heavy-scopes.json")
PER_MINUTE = 4  # 与四站并行度一致：同一分钟最多 4 个任务，129 个占 0~32 分钟

# 与 pipelines/mobile/province_table.py 一致
PROVINCES = [
    ("beijing", "北京"), ("tianjin", "天津"), ("hebei", "河北"),
    ("shanxi", "山西"), ("neimenggu", "内蒙古"), ("liaoning", "辽宁"),
    ("jilin", "吉林"), ("heilongjiang", "黑龙江"), ("shanghai", "上海"),
    ("jiangsu", "江苏"), ("zhejiang", "浙江"), ("anhui", "安徽"),
    ("fujian", "福建"), ("jiangxi", "江西"), ("shandong", "山东"),
    ("henan", "河南"), ("hubei", "湖北"), ("hunan", "湖南"),
    ("guangdong", "广东"), ("guangxi", "广西"), ("hainan", "海南"),
    ("chongqing", "重庆"), ("sichuan", "四川"), ("guizhou", "贵州"),
    ("yunnan", "云南"), ("xizang", "西藏"), ("shaanxi", "陕西"),
    ("gansu", "甘肃"), ("qinghai", "青海"), ("ningxia", "宁夏"),
    ("xinjiang", "新疆"),
]
COMMON_SCOPES = [("quanguo", "全网")] + PROVINCES

SITES = [
    # (key, 中文运营商, 数据目录)
    ("mobile", "移动", "data"),
    ("unicom", "联通", "lt/data"),
    ("telecom", "电信", "dx/data"),
    ("gb", "广电", "gd/data"),
]
EXTRA = {"gb": [("shenzhen", "深圳")]}


def scope_list(site):
    return COMMON_SCOPES + EXTRA.get(site, [])


def wf_name(site, scope):
    return "prov-%s-%s.yml" % (site, scope)


HEAD = '''name: 分省抓取 · {op} {cname}（{scope}）
# 分散抓取：本板块一个独立定时任务，沿用现有 {op} 抓取管线，只抓 {scope}。
# 每日 4 回节拍：UTC 槽 0/4/12/16 = 北京 8/12/20/0 整点，第 {minute} 分钟启动，
# 落在 150 分钟节拍窗口内；129 个任务错峰启动，单板块抓取互不等待。
# 本任务只上传产物 artifact，写入仓库由 Province Commit Worker 串行完成。
on:
  schedule:
    - cron: "{minute} */4 * * *"
  workflow_dispatch:
    inputs:
      force:
        description: "忽略每日 4 回节拍窗口，强制立即抓取本板块"
        type: boolean
        default: false
      boost:
        description: "繁重板块分工加速：放宽预算/超时并提高分类并发（由四站启动脚本自动传入）"
        type: boolean
        default: false

permissions:
  contents: write

jobs:
  # ── 抓取 + 产物上传：完全并行，各任务互不等待，不写仓库 ──
  fetch:
    runs-on: ubuntu-latest
    # timeout-minutes 必须是字面数字：GitHub Actions 对条件表达式返回的字符串
    # 会判为无效工作流，进而使整份文件丢失 workflow_dispatch 触发器
    #（V32 实测加速仓 129 个任务全部派发 HTTP 422）。统一取 boost 的 45 分钟，
    # 非 boost 由管线内部预算（1200s）控制，不会把任务拖长。
    timeout-minutes: 45
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: 每日 4 回节拍闸门
        id: gate
        run: |
          now=$(date -u +%s)
          if [ "${{{{ github.event.inputs.force }}}}" = "true" ]; then
            echo "force=true：忽略节拍窗口，强制执行本板块抓取"
            exit 0
          fi
          in_slot=0
          for h in 0 4 12 16; do
            for d in today tomorrow; do
              t=$(date -u -d "$d $h:00" +%s)
              diff=$((now - t))
              if [ "$diff" -ge 0 ] && [ "$diff" -le 9000 ]; then in_slot=1; fi
            done
          done
          if [ "$in_slot" -ne 1 ]; then
            echo "skip=1" >> "$GITHUB_OUTPUT"
            echo "非每日 4 回节拍窗口，本轮跳过"
          else
            echo "节拍校验通过：落在 UTC 0/4/12/16（北京 8/12/20/0）整点后 150 分钟窗口内"
          fi

      - name: 记录抓取开始时间
        id: start
        if: steps.gate.outputs.skip != '1'
        run: |
          date -u +%s > /tmp/prov_start

      - name: 抓取错峰抖动
        if: steps.gate.outputs.skip != '1'
        run: |
          # 高负载仓库的 schedule 会被 GitHub 批量延迟后同时启动，129 路任务
          # 瞬时并发打向上游必经端点 indexData 会触发整体 read timeout
          # （2026-12-22 10:01 北京 10 个联通任务集中失败）。按 run_id 做
          # 0~40 秒确定性抖动打散请求，不改变每日 4 回节拍、不减少抓取流程。
          J=$(( $GITHUB_RUN_ID % 41 ))
          if [ "${{{{ github.event.inputs.boost }}}}" = "true" ]; then
            # 繁重板块由四站启动脚本整点并行派发，缩短抖动以减少整轮等待
            J=$(( $GITHUB_RUN_ID % 11 ))
          fi
          echo "本轮错峰抖动 ${{J}}s"
          sleep "$J"
'''

SCRAPE = {
    "mobile": '''      - run: pip install pycryptodome
        if: steps.gate.outputs.skip != '1'

      - name: 抓取移动 {cname} 单板块快照
        if: steps.gate.outputs.skip != '1'
        env:
          # __V39_FULL_FETCH：每轮强制全量抓取，禁止噪声护栏抹除真实增删
          FULL_FETCH: "1"
          FETCH_ROUNDS: "5"
          CONVERGE_IDLE: "2"
          QW_ROUNDS: "5"
          SCRAPE_SECTIONS: "{scope}"
          FETCH_WORKERS: "5"
          PROVINCE_WORKERS: "1"
          FETCH_DEADLINE_SECONDS: "1200"
          FETCH_HTTP_TIMEOUT: "30"
          SECTION_INTERVAL: "1.0"
          SELF_NOTIFY: "0"
          BOOST: "${{{{ github.event.inputs.boost }}}}"
        run: |
          set -eo pipefail
          if [ "$BOOST" = "true" ]; then
            # V32 繁重板块分工加速：分类并发 5→8、截止 1200→1800s、HTTP 超时 30→40s
            export FETCH_WORKERS="8"
            export FETCH_DEADLINE_SECONDS="1800"
            export FETCH_HTTP_TIMEOUT="40"
            echo "[V32 分工加速] 分类并发 5→8，截止 1200→1800s，HTTP 超时 30→40s"
          fi
          cd pipelines/mobile
          python3 -u main.py --once 2>&1 | tail -200

      - name: 本板块快照新鲜度门禁
        if: steps.gate.outputs.skip != '1'
        run: |
          set -e
          # 抓取脚本异常（缺依赖 / 源站抽风）不得被管道吞掉后拿旧快照静默提交
          ST=$(stat -c %Y pipelines/mobile/snapshots/{scope}.json)
          START=$(cat /tmp/prov_start)
          if [ "$ST" -lt "$START" ]; then
            echo "::error::本板块快照本轮未更新（$ST < $START），拒绝用旧快照构建提交"
            exit 1
          fi
          echo "本板块快照已更新（$(date -u -d @$ST +%FT%TZ)）"

      - name: 构建本板块产物（沿用 build_site.py）
        if: steps.gate.outputs.skip != '1'
        run: |
          set -e
          cd "$GITHUB_WORKSPACE"
          rm -rf snapshots _prev _site
          mkdir -p snapshots _prev
          cp -f data/*.json _prev/ 2>/dev/null || true
          cp -f pipelines/mobile/snapshots/{scope}.json snapshots/{scope}.json
          # 全网快照作为 QW 并入基线（北京视图 = 全网适用北京 + 北京专属），
          # 时间倒退保护会保留线上全网数据，不产生全网板块的伪变化。
          if [ -f pipelines/mobile/snapshots/quanguo.json ]; then
            cp -f pipelines/mobile/snapshots/quanguo.json snapshots/quanguo.json
          fi
          python3 scripts/build_site.py 2>&1 | tail -40
          # 本轮新快照随产物上传，供汇聚提交器写回仓库（否则下一轮
          # 时间倒退保护会一直保留旧数据）。
          cp -f pipelines/mobile/snapshots/{scope}.json _site/data/_snapshot.json
''',
    "unicom": '''      - name: 还原联通累积池
        if: steps.gate.outputs.skip != '1'
        continue-on-error: true
        uses: actions/cache/restore@v4
        with:
          path: lt/_pool.json.gz
          key: unicom-poolgz-${{{{ github.run_id }}}}
          restore-keys: |
            unicom-poolgz-

      - name: 解压累积池
        if: steps.gate.outputs.skip != '1'
        continue-on-error: true
        run: |
          if [ -f lt/_pool.json.gz ]; then
            mkdir -p lt/data
            gunzip -cf lt/_pool.json.gz > lt/data/_pool.json
            echo "已还原累积池 $(du -h lt/data/_pool.json | cut -f1)"
          fi

      - name: 抓取联通 {cname} 单板块
        if: steps.gate.outputs.skip != '1'
        env:
          # __V39_FULL_FETCH：每轮强制全量抓取，禁止噪声护栏抹除真实增删
          FULL_FETCH: "1"
          UNICOM_SCOPE_WORKERS: "1"
          UNICOM_TOTAL_BUDGET: "1200"
          BOOST: "${{{{ github.event.inputs.boost }}}}"
        run: |
          set -eo pipefail
          if [ "$BOOST" = "true" ]; then
            # V32 繁重板块分工加速：单板块预算 1200→1800s，避免截断
            export UNICOM_TOTAL_BUDGET="1800"
            echo "[V32 分工加速] 单板块预算 1200→1800s"
          fi
          cd "$GITHUB_WORKSPACE/pipelines"
          python3 -u unicom_pipeline.py --prev-dir ../lt/data --out-dir ../lt/data --scopes {scope} 2>&1

      - name: 保存联通累积池
        if: success() && steps.gate.outputs.skip != '1'
        continue-on-error: true
        run: |
          if [ -f lt/data/_pool.json ]; then
            gzip -9cf lt/data/_pool.json > lt/_pool.json.gz
          fi
      - name: 写入缓存
        if: success() && steps.gate.outputs.skip != '1'
        continue-on-error: true
        uses: actions/cache/save@v4
        with:
          path: lt/_pool.json.gz
          key: unicom-poolgz-${{{{ github.run_id }}}}
''',
    "telecom": '''      - run: pip install pycryptodome
        if: steps.gate.outputs.skip != '1'

      - name: 抓取电信 {cname} 单板块
        if: steps.gate.outputs.skip != '1'
        env:
          # __V39_FULL_FETCH：每轮强制全量抓取，禁止噪声护栏抹除真实增删
          FULL_FETCH: "1"
          TELECOM_SCOPE_WORKERS: "1"
          TELECOM_TOTAL_BUDGET: "1200"
          BOOST: "${{{{ github.event.inputs.boost }}}}"
        run: |
          set -eo pipefail
          if [ "$BOOST" = "true" ]; then
            # V32 繁重板块分工加速：单板块预算 1200→1800s，避免截断
            export TELECOM_TOTAL_BUDGET="1800"
            echo "[V32 分工加速] 单板块预算 1200→1800s"
          fi
          cd "$GITHUB_WORKSPACE/pipelines"
          python3 -u telecom_pipeline.py --prev-dir ../dx/data --out-dir ../dx/data --scopes {scope} 2>&1
''',
    "gb": '''      - name: 抓取广电 {cname} 单板块
        if: steps.gate.outputs.skip != '1'
        env:
          # __V39_FULL_FETCH：每轮强制全量抓取，禁止噪声护栏抹除真实增删
          FULL_FETCH: "1"
          GB_SCOPE_WORKERS: "1"
          GB_TOTAL_BUDGET: "1200"
          BOOST: "${{{{ github.event.inputs.boost }}}}"
        run: |
          set -eo pipefail
          if [ "$BOOST" = "true" ]; then
            # V32 繁重板块分工加速：单板块预算 1200→1800s，避免截断
            export GB_TOTAL_BUDGET="1800"
            echo "[V32 分工加速] 单板块预算 1200→1800s"
          fi
          cd "$GITHUB_WORKSPACE/pipelines"
          python3 -u gb_pipeline.py --prev-dir ../gd/data --out-dir ../gd/data --scopes {scope} 2>&1
''',
}

# 只打包本板块必需产物：共享文件 + 本板块 json + 本轮新增历史分片 + 主站新快照。
# 绝不整目录上传（联通 _pool.json 约 68MB，129 份会把 artifact 撑爆）。
TAIL = '''      - name: 上游降级探测
        id: degraded
        if: success() && steps.gate.outputs.skip != '1'
        run: |
          if [ -f /tmp/prov_degraded ]; then
            echo "skip=1" >> "$GITHUB_OUTPUT"
            echo "::warning::$(cat /tmp/prov_degraded)；本轮不打包上传产物，沿用线上数据"
          else
            echo "本轮无降级标记，正常打包上传"
          fi

      - name: 打包本轮产物
        if: success() && steps.gate.outputs.skip != '1' && steps.degraded.outputs.skip != '1'
        run: |
          set -e
          cd "$GITHUB_WORKSPACE"
          START=$(cat /tmp/prov_start)
          STAGE=/tmp/prov_stage
          rm -rf "$STAGE" /tmp/prov_art.tar.gz
          mkdir -p "$STAGE/hist"
          cp -f /tmp/prov_start "$STAGE/_prov_start"
          for f in {scope}.json latest.json history.json history_recent.json _miss.json _snapshot.json; do
            if [ -f "{built}/$f" ]; then cp -f "{built}/$f" "$STAGE/$f"; fi
          done
          # 只带本轮新写的历史详情分片，避免把全站旧分片重复上传
          if [ -d "{built}/hist" ]; then
            find "{built}/hist" -maxdepth 1 -name '*.json' -newermt "@$START" \\
              -exec cp -f {{}} "$STAGE/hist/" \\;
          fi
          test -s "$STAGE/{scope}.json"
          tar -czf /tmp/prov_art.tar.gz -C "$STAGE" .
          du -h /tmp/prov_art.tar.gz

      - name: 上传本轮产物（供汇聚提交器串行入库）
        if: success() && steps.gate.outputs.skip != '1' && steps.degraded.outputs.skip != '1'
        uses: actions/upload-artifact@v4
        with:
          name: prov-{site}-{scope}
          path: /tmp/prov_art.tar.gz
          retention-days: 1
          if-no-files-found: error
'''


def four_repo_mode():
    """四站点加速仓库已接入时，主仓库分省任务退化为手动兜底（无自动 schedule）。"""
    return os.path.isfile(os.path.join(ROOT, ".github", "autorecover", "prov-sources.json"))


def heavy_scopes(site):
    """读取 V32 繁重分工表：该站需要移交自动 cron 的板块集合。"""
    try:
        with open(HEAVY_PLAN, encoding="utf-8") as f:
            d = json.load(f)
        return {x["scope"] for x in ((d.get("sites") or {}).get(site) or {}).get("heavy") or []}
    except Exception:
        return set()


def render(site, op, data_dir, scope, cname, minute, schedule=True, heavy_shift=False):
    built = "_site/data" if site == "mobile" else data_dir
    s = HEAD.format(op=op, cname=cname, scope=scope, minute=minute, site=site)
    s += SCRAPE[site].format(cname=cname, scope=scope)
    s += TAIL.format(site=site, scope=scope, built=built)
    shifted = bool(heavy_shift and scope in heavy_scopes(site))
    if not (schedule and not shifted):
        # 主仓库手动兜底形态 / 加速仓繁重板块移交形态：去掉自动定时，
        # 保留 workflow_dispatch(force/boost) 手动兜底。
        s = re.sub(r"  schedule:\n    - cron: \"[^\"]+\"\n", "", s, count=1)
        if shifted:
            s = s.replace(
                "本任务只上传产物 artifact，写入仓库由 Province Commit Worker 串行完成。",
                "V32 繁重板块：自动 cron 由四站启动脚本整点按 lane 并行派发（boost=true）；"
                "本任务只上传产物 artifact，写入仓库由 Province Commit Worker 串行完成。",
                1)
    return s


def load_durations():
    """读取五次实测平均耗时；缺失时返回空字典（退回按省份固定顺序）。"""
    try:
        with open(DURATION_LEDGER, encoding="utf-8") as f:
            d = json.load(f)
        led = d.get("ledger") or d
        return {"%s-%s" % (v["site"], v["scope"]): float(v["avg_seconds"])
                for v in led.values() if isinstance(v, dict) and "avg_seconds" in v}
    except Exception:
        return {}


def minute_plan():
    """按实测平均耗时降序分配 0~32 分钟错峰槽：耗时越长的管线越先启动。

    四站统一参与全局排序，所以主站点与三个子站都生效同一规则；每
    PER_MINUTE 个任务占一分钟，保持原有 129 路错峰密度与每日 4 回节拍不变。
    """
    led = load_durations()
    if not led:
        # 无实测台账时退回原有按省份固定顺序，保证生成器 --check 与既有链路一致
        return {wf_name(site, scope): minute
                for site, _op, _dd in SITES
                for minute, (scope, _cname) in enumerate(scope_list(site))}
    items = [(site, op, dd, scope, cname)
             for site, op, dd in SITES
             for scope, cname in scope_list(site)]
    items.sort(key=lambda x: (-led.get("%s-%s" % (x[0], x[3]), 0.0), x[0], x[3]))
    return {wf_name(it[0], it[3]): i // PER_MINUTE for i, it in enumerate(items)}


def expected(schedule=None, site=None, heavy_shift=False):
    """生成分省工作流内容表。

    schedule=None 时按四仓库模式自动决定（主仓库无 schedule、站点仓库有）；
    指定 site 只返回该站点的工作流，用于分发到对应加速仓库。
    heavy_shift=True 时，V32 繁重板块的自动 cron 移交四站启动脚本整点派发，
    加速仓保留 workflow_dispatch(force/boost) 手动兜底，避免同轮重复抓取。
    """
    if schedule is None:
        schedule = not four_repo_mode()
    plan = minute_plan()
    out = {}
    for s, op, data_dir in SITES:
        if site and s != site:
            continue
        for scope, cname in scope_list(s):
            fn = wf_name(s, scope)
            out[fn] = render(s, op, data_dir, scope, cname, plan[fn],
                             schedule=schedule, heavy_shift=heavy_shift)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--site", choices=[s[0] for s in SITES],
                    help="只生成该站点工作流（分发到对应加速仓库）")
    ap.add_argument("--out", help="生成到指定目录而非主仓库 .github/workflows")
    ap.add_argument("--no-schedule", action="store_true",
                    help="生成手动兜底形态（无自动定时）")
    ap.add_argument("--no-heavy-shift", action="store_true",
                    help="生成加速仓工作流时不移交繁重板块自动 cron")
    args = ap.parse_args()
    schedule = False if args.no_schedule else None
    heavy_shift = bool(args.out) and not args.no_heavy_shift
    if args.out:
        schedule = not args.no_schedule
    exp = expected(schedule=schedule, site=args.site, heavy_shift=heavy_shift)
    errors = []
    target = args.out or WF_DIR
    for fn, text in exp.items():
        p = os.path.join(target, fn)
        cur = open(p, encoding="utf-8").read() if os.path.isfile(p) else None
        if cur == text:
            continue
        if args.check:
            errors.append(fn)
        else:
            os.makedirs(target, exist_ok=True)
            with open(p, "w", encoding="utf-8") as f:
                f.write(text)
            print("生成", fn)
    if args.check:
        if errors:
            print("不一致 %d 个：%s" % (len(errors), ", ".join(errors[:8])))
            return 1
        print("分省工作流全部一致：%d 个" % len(exp))
        return 0
    print("共生成/更新 %d 个分省任务" % len(exp))
    return 0


if __name__ == "__main__":
    sys.exit(main())
