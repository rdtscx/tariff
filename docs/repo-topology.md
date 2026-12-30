# 仓库拓扑与数据线路

本文说明 `rdtscx/tariff`（主仓）与四个加速子仓之间的职责边界、数据流向和排查入口。改代码或排查「某站数据不更新」时先看这份。

## 一、五个仓库

| 仓库 | 站内路径 | 职责 | 分支 |
|---|---|---|---|
| `rdtscx/tariff` | `/tariff/` | 主站（移动）+ 联通/电信/广电三个子站在同仓内（`lt/` `dx/` `gd/`）；数据构建、抓取调度、界面全部在此 | `main` |
| `rdtscx/tariff-yidong` | 映射 `/tariff/` | 移动分省抓取加速仓，同时承载移动镜像线路 | `main`（抓取）、`mirror`（数据镜像） |
| `rdtscx/tariff-liantong` | 映射 `/tariff/lt/` | 联通分省抓取加速仓 + 联通镜像线路 | 同上 |
| `rdtscx/tariff-dianxin` | 映射 `/tariff/dx/` | 电信分省抓取加速仓 + 电信镜像线路 | 同上 |
| `rdtscx/tariff-guangdian` | 映射 `/tariff/gd/` | 广电分省抓取加速仓 + 广电镜像线路 | 同上 |

四个子仓的 `main` 分支只跑分省抓取工作流（`prov-<运营商>-<省>.yml`），不承载页面；页面壳、脚本、SW 全部只在主仓，靠镜像关系被四个子站复用。

## 二、数据前缀映射

| 站点 | 子仓 | 数据前缀 | 站内目录 | 更新包清单 |
|---|---|---|---|---|
| mobile（移动） | tariff-yidong | `data/` | `/tariff/` | `data/updates/manifest.json` |
| unicom（联通） | tariff-liantong | `lt/data/` | `/tariff/lt/` | `lt/data/updates/manifest.json` |
| telecom（电信） | tariff-dianxin | `dx/data/` | `/tariff/dx/` | `dx/data/updates/manifest.json` |
| gb（广电） | tariff-guangdian | `gd/data/` | `/tariff/gd/` | `gd/data/updates/manifest.json` |

四站共用一份 CacheStorage（名字前缀 `tariff-site-v`，当前 `tariff-site-v32`），同一份 Service Worker 逻辑在四站各注册一份，读写同一缓存。

## 三、线路表（`parallel-sources.json`，v22）

清单由 `scripts/build_parallel_sources.py` 生成，`parallel-mirror-sync` 每次会先重建再 `--check` 校验，因此**不要手改 `parallel-sources.json`**，要改就改生成脚本。

| 线路 id | 类型 | 基址 | 分支 | 用途 |
|---|---|---|---|---|
| `github` | Pages 同源 | 站内相对路径 | `main` | 主线路 |
| `cdn` | jsDelivr | `cdn.jsdelivr.net/gh/rdtscx/tariff@main/` | `main` | 主仓镜像加速 |
| `raw` | raw.githubusercontent | `raw.githubusercontent.com/rdtscx/tariff/main/` | `main` | 主仓镜像加速 |
| `mirror-mobile` / `mirror-mobile-raw` | jsDelivr / raw | `rdtscx/tariff-yidong` | `mirror` | 移动数据镜像 |
| `mirror-unicom` / `mirror-unicom-raw` | jsDelivr / raw | `rdtscx/tariff-liantong` | `mirror` | 联通数据镜像 |
| `mirror-telecom` / `mirror-telecom-raw` | jsDelivr / raw | `rdtscx/tariff-dianxin` | `mirror` | 电信数据镜像 |
| `mirror-gb` / `mirror-gb-raw` | jsDelivr / raw | `rdtscx/tariff-guangdian` | `mirror` | 广电数据镜像 |
| `ghfast` / `ghfast-*` | 第三方代理 | `ghfast.top` + 上述 raw 地址 | `main` / `mirror` | 全线路失败时才用，避免默认流量外泄 |

竞速上限 `race.max = 4`，探测超时 `race.probe_ms = 4000`。前端由 `line-router.js` 统一接管 `window.fetch`：命中本地缓存直接返回，未命中才按线路表取数。

**竞速只用于小文件。** 白名单当前为 `latest.json`、`announce.json`、`hpacks/manifest.json`、`updates/manifest.json`；更新包（`.json.gz`）与全量包（`history` / `hist_full` / `qindex`）在十几 MB 级，两路同时下发时正文往往在 abort 之前就收完，等于把同一文件下两遍，因此这批资源走同源优先、失败再降级的顺序链路。

## 四、数据流

1. **抓取**：主仓 `mobile-build.yml` 每 2 小时一轮，同轮派发联通/电信/广电；`mobile-heartbeat.yml`、`ops-heartbeat.yml`、`build-watchdog.yml` 按陈旧度（3 小时）兜底。分省抓取在四个子仓的 `prov-*.yml` 里跑，结果回灌主仓对应目录。
2. **构建产物**：`data/latest.json`（首屏框架数据）、`history.json`（摘要，只增不减）、`history_recent.json`（近 7 天，供首屏）、`hist_full.json`（全量详情）、`data/updates/day-YYYYMMDD.json.gz`（当日增量包）、`data/hpacks/day-YYYYMMDD.json.gz`（历史小包）。
3. **镜像同步**：`parallel-mirror-sync.yml`（每 30 分钟 + 上述 manifest 变更触发）调 `scripts/sync_parallel_mirrors.py --apply`，把 `mirror_files` 白名单里的四个文件推进四个子仓的 `mirror` 分支。`mirror` 分支是单提交孤儿分支，每次 `amend` + `force-with-lease`，不累积大文件历史；单文件上限 `max_mirror_bytes = 512KB`，超限跳过。
4. **前端取数**：`line-router.js` 先读 `parallel-sources.json`，并发探测镜像 `parallel.json`，再决定竞速或顺序降级；`update-client.js` 取当日更新包；`history-pack-client.js` 取历史小包并按 ts 与 `history_recent` / `history.json` 取并集。

白名单 `mirror_files`（四站各自加前缀）：`data/latest.json`、`data/announce.json`、`data/hpacks/manifest.json`、`data/updates/manifest.json`。镜像分支只是「加速旁路」，永远不是唯一数据源，镜像失效时自动回落到主仓三线路。

## 五、首屏加载顺序

首次打开（无缓存）时的既定顺序，改动涉及 `index.html` / `history-pack-client.js` / `line-router.js` 时不要破坏：

1. 框架包（`site-bundle.zip`，约 1.8MB）流式解压落盘，之后四站框架命中缓存；
2. `latest.json` 出统计与省份分布；
3. `history_recent.json`（约 1.2MB）填「最近变更」与变化历史首屏；
4. 当日更新包（`.json.gz`，最大单笔）与历史小包分批补齐；
5. 首屏稳定后才预载全量包：主站 `hist_full.json` 8 秒后、四站 `hist_full.json` 15 秒后，省流量模式（`saveData`）下跳过；
6. 全量包加载失败不锁死，60 秒冷却后由「打开变化历史 / 点开详情」再次触发。

## 六、改动纪律

- 自动化任务只提交数据产物（`data/`、`pipelines/mobile/snapshots/`、`tariff-fetch-source.zip`）；界面文件（`index.html`、`nav.html`、`push-center.html`、`manifest.json`、`version.json`、`lt/`、`dx/`、`gd/` 等）只由人工改动。
- 工作流提交一律用带路径限定的 `git add`。
- `history.json` 用 `scripts/merge_history.py` 做并集，只增不减。
- 人工改界面前先 `git pull --rebase`，不要强制推送。

## 七、排查入口

- 数据是否当天：`curl -s https://rdtscx.github.io/tariff/data/latest.json | jq -r .updated`，与 `fetch_status.json` 的 `sites[].show` 对照。
- 镜像是否跟上：对比主站 `latest.json` 的 `updated` 与 `cdn.jsdelivr.net/gh/rdtscx/tariff-yidong@mirror/data/latest.json` 的 `updated`；镜像分支 head 提交时间应在一小时内。
- 清单是否可用：`python3 scripts/build_parallel_sources.py --check`。
- 抓取是否卡住：`fetch_status.json` 的 `hist_pending`、`henan_verify`，以及各仓 Actions 最近运行结论。
