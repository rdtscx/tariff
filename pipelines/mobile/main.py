# 中国移动资费监控软件 - 主入口
# 用法:
#   单次检查:  python main.py --once
#   循环监控:  python main.py --loop
#   初始化快照(不通知): python main.py --init
# 注意：源站（移动网关）会触发 TLS legacy renegotiation，较新 OpenSSL 默认拒绝。
#   在本文件最顶部注入 OPENSSL_CONF，确保任何 ssl 库初始化前生效（见 openssl_legacy.cnf）。
import json
import os

_SSL_CNF = os.path.join(os.path.dirname(os.path.abspath(__file__)), "openssl_legacy.cnf")
if os.path.exists(_SSL_CNF):
    os.environ.setdefault("OPENSSL_CONF", _SSL_CNF)

import time

import fetcher
import notifier
import snapshot
from config import CHECK_INTERVAL


def _nochange_notify_disabled() -> bool:
    """「无变化」心跳推送开关。

    环境变量 NOCHANGE_NOTIFY=0 时关闭心跳（避免无变化时空扰）；
    默认（未配置/为空）开启心跳，用于确认监控仍在正常运行。
    """
    return os.getenv("NOCHANGE_NOTIFY", "").strip() == "0"


def _self_notify_disabled() -> bool:
    """抓取管线「自推送」开关。

    移动管线跑完会自己发一条钉钉（单板块详细 / 多省汇总 / 无变化心跳），
    而 Tariff Notify 汇总又会基于同一份 history 再发一条 —— 两条内容高度
    重复，用户一次收到两条（实测 20:11 汇总 + 20:57 抓取自推）。

    SELF_NOTIFY=0 时抓取管线只抓取、不推送，推送统一交给汇总任务，
    保证「一次变化只推一条」。默认保持原行为（单独运行脚本时仍会推送）。
    """
    return os.getenv("SELF_NOTIFY", "").strip() == "0"


# 诊断文件路径（仓库根目录 _diag.json），记录每轮各板块实抓条数与原因，
# 供排查「源站到底还返不返回数据」。日志在 Actions 上不易取，落文件最可靠。
_ROOT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _write_diag(diag: dict):
    try:
        p = os.path.join(_ROOT_DIR, "_diag.json")
        with open(p, "w", encoding="utf-8") as f:
            json.dump(diag, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[diag] 写入失败: {e}")


def run_once(send_mail=True):
    """执行一轮抓取+对比+通知"""
    print("开始抓取资费数据...")
    data = fetcher.fetch_all()
    diag = {"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "sections": {}}

    reports = []
    first_time = False  # 本轮是否有板块首次建立基线
    skipped = []        # 本轮一条都没抓到、只能保留旧快照的板块
    for section, new_data in data.items():
        new_items = new_data.get("items", [])
        print(f"对比板块 {section} ({len(new_items)} 条)")
        diag["sections"][section] = {
            "n": len(new_items),
            "err": (new_data.get("error") or "")[:120],
            "failed_categories": new_data.get("failed_categories") or [],
            "empty_categories": new_data.get("empty_categories") or [],
        }

        # 抓取结果如实入库：只要抓到数据就写快照并参与对比，不按条数比例拦截。
        # 此前的 70% 骤减护栏会让持续偏少的板块永远用旧基线比较、快照永不前进
        # （河南曾因此停更 25 小时）。新增/下架一律以抓到的结果为准，
        # 不再按下线/上线日期回退或改判。
        if not new_items:
            # 全 0 只可能是抓取整体失败（源站不可达/接口报错）。此时写空快照
            # 等于清空该板块线上数据，故保留旧快照，等下一轮。
            print(f"  [无数据] 板块 {section} 本轮 0 条，保留旧快照")
            diag["sections"][section]["reason"] = "empty"
            skipped.append(section)
            continue

        # 分类级完整性：本轮到报错的分类占一半以上，说明这一轮样本不完整。
        # 残缺样本写进基线，会把没采到的业务全记成下架、下一轮又整批新增，
        # 因此直接保留旧快照、等下一轮。
        # 注意只统计「报错」的分类：「请求成功但 0 条」可能本来就真的没业务，
        # 拿它计数会让某省因为长期有 3 个空分类而永远跳过、数据再也不更新。
        failed_cats = new_data.get("failed_categories") or []
        empty_cats = new_data.get("empty_categories") or []
        suspect_cats = list(dict.fromkeys(failed_cats + empty_cats))
        total_cats = int(new_data.get("categories_total") or 0) or len(fetcher.TYPE_COMBOS)
        # 只有「报错分类过半」才判定整板块不完整。源站按 IP+UA 限流时，
        # 单个分类 0 条/报错是常态，snapshot.check_section 已按分类用基线补齐，
        # 不会把没采到的业务误报为下架；因此少数分类失败不应阻断整个板块。
        if failed_cats and len(failed_cats) * 2 >= total_cats:
            print(f"  [不完整] 板块 {section} 有 {len(failed_cats)}/{total_cats} 个分类报错，保留旧快照")
            diag["sections"][section]["reason"] = "partial"
            skipped.append(section)
            continue
        # 首次运行：板块还没有基线快照，仅建立基线，不对比不发送
        if snapshot.load_snapshot(section) is None:
            snapshot.check_section(section, new_data, suspect_cats)
            print(f"  [首次] 板块 {section} 已建立基线快照，本次不通知")
            diag["sections"][section]["reason"] = "baseline"
            first_time = True
            continue

        attr, pcode = fetcher._section_map().get(section, ("1", "731"))
        # 全网板块同样接入下架围栏：偶发子集缺采不能直接判下架，
        # 缺失条目先复查上游、仍搜不到才确认（与省份同一口径）。
        fence_fetch = lambda sec=section, code=pcode: fetcher.fetch_section(sec, code)
        r = snapshot.check_section(section, new_data, suspect_cats, fence_fetch=fence_fetch)
        if r:
            reports.append(r)

    # 旧的多轮缺失抽样复核已停用：下架统一由 check_section 内的单省围栏确认。

    # ── 停更修复（2026-12-13）────────────────────────────────────────
    # 旧逻辑：只要 skipped 非空就 raise，导致源站限流时「某个省分类报错」
    # 让整轮抓取失败、构建/提交步骤全部跳过，四站数据连续数小时不更新。
    # 新逻辑：先对失败板块定点重抓（换 UA 池、最多 2 次），仍有失败的板块
    # 继续保留旧快照（不写空数据、不参与 diff），只要失败板块数量未超过
    # 容忍上限就照常提交其余省份；真正的大面积故障（反爬/断网）才整轮失败。
    if skipped:
        max_skipped = int(os.getenv("MAX_SKIPPED_SECTIONS", "3") or 3)
        # 整轮硬截止到期时，fetch_all 会把未抓完的板块标记为空包；这些是
        # 「本轮收口」而非「源站故障」，不应触发整轮 raise（否则已抓到的
        # 快照也无法进入构建/提交，线上继续停更）。放宽容忍上限，让其余
        # 省份照常提交，下一轮再补齐。
        deadline_hit = bool(getattr(fetcher, "_DEADLINE_AT", 0) and
                            time.time() >= fetcher._DEADLINE_AT)
        if deadline_hit:
            max_skipped = max(max_skipped, len(skipped) + 1)
            print(f"[warn] 整轮硬截止已到期，跳过定点重抓，保留 {len(skipped)} 个板块旧快照")
        still = []
        for section in ([] if deadline_hit else skipped):
            attr, pcode = fetcher._section_map().get(section, ("1", "731"))
            retry_data = None
            try:
                retry_data = fetcher.fetch_section_with_retry(section, pcode, attempts=2)
            except Exception as exc:
                print(f"  [定点重抓] 板块 {section} 异常: {str(exc)[:120]}")
            items = (retry_data or {}).get("items") or []
            fails = (retry_data or {}).get("failed_categories") or []
            if items and not fails:
                print(f"  [定点重抓] 板块 {section} 成功，{len(items)} 条")
                diag["sections"][section]["reason"] = "retry_ok"
                if snapshot.load_snapshot(section) is not None:
                    fence = lambda sec=section, code=pcode: fetcher.fetch_section(sec, code)
                    r = snapshot.check_section(section, retry_data, [], fence_fetch=fence)
                    if r:
                        reports.append(r)
                continue
            still.append(section)
        if len(still) > max_skipped:
            print(f"[无数据] 板块 {len(still)} 个（超过容忍上限 {max_skipped}）: {still}")
            raise RuntimeError("移动全量抓取不完整: %s" % ",".join(still))
        if still:
            print(f"[warn] 本轮 {len(still)} 个板块保留旧快照（不写空数据）: {still}；其余板块照常提交")
        skipped = still
    skipped_this_round = bool(skipped)

    if _self_notify_disabled():
        if send_mail:
            print("[notify] SELF_NOTIFY=0：抓取管线不推送，统一由 Tariff Notify 汇总推送")
        send_mail = False

    if reports:
        print(f"[变化] 检测到 {len(reports)} 个板块有变更")
        if send_mail:
            if len(reports) == 1:
                # 单板块变化：单独详细推送，方便查看具体业务
                r = reports[0]
                try:
                    if notifier.send_mail([r]):
                        print(f"[notify] 已推送板块 {r['section']} 变更通知")
                except Exception as e:
                    print(f"[notify] 板块 {r['section']} 推送失败: {e}")
            else:
                # 多省份变化：只推一条各省简单计数汇总，避免刷屏
                try:
                    if notifier.send_summary(reports):
                        print("[notify] 已推送多省变化汇总")
                except Exception as e:
                    print(f"[notify] 多省汇总推送失败: {e}")
        else:
            for r in reports:
                print(f"  {r['section']} 新增 {len(r['added'])} 条 / 消失 {len(r['removed'])} 条")
    elif not skipped_this_round:
        print("本次无资费变化。")
        # 无变化也发一条心跳通知（首次建基线那轮除外；NOCHANGE_NOTIFY=0 可关闭）
        if send_mail and not first_time and not _nochange_notify_disabled():
            try:
                import datetime
                beijing = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
                notifier.send_nochange(beijing.strftime("%Y-%m-%d %H:%M:%S"))
                print("[notify] 已发送无变化心跳通知")
            except Exception as e:
                print(f"[notify] 心跳发送失败: {e}")
    _write_diag(diag)


def main():
    import sys
    args = sys.argv[1:]
    if "--init" in args:
        print("初始化快照（不通知）...")
        run_once(send_mail=False)
        print("初始化完成。下次运行将基于此快照对比。")
    elif "--once" in args:
        run_once()
    else:
        print(f"进入循环监控模式，每 {CHECK_INTERVAL}s 检查一次 (Ctrl+C 退出)")
        run_once(send_mail=False)  # 首轮先建快照
        while True:
            time.sleep(CHECK_INTERVAL)
            try:
                run_once()
            except Exception as e:
                print(f"[error] {e}")


if __name__ == "__main__":
    main()
