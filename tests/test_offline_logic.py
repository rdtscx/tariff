# -*- coding: utf-8 -*-
"""上下架语义回归测试：不联网，只验证快照层与构建层的判定规则。

用法: python3 tests/test_offline_logic.py
"""
import json
import os
import shutil
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "pipelines", "mobile"))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))

import snapshot  # noqa: E402

# 用例按「连续 2 轮缺失即回收」验证，避免测试依赖默认值（默认 MISS_ROUNDS=3）。
snapshot.MISS_ROUNDS = 2


def item(name, own="个人资费", typ="套餐", off=""):
    fields = {
        "资费标准": "10元", "方案编号": "P" + name, "资费类型": typ, "归属": own,
        "适用范围": "", "适用地区": "", "销售渠道": "", "上线日期": "2026年01月01日",
        "下线日期": off, "有效期限": "", "在网要求": "", "退订方式": "", "违约责任": "",
        "国内通话": "", "国内通用流量": "", "短信": "", "定向流量": "", "宽带": "",
        "移动高清": "", "权益": "", "超出资费说明": "", "其他服务内容": "", "其他说明": "",
    }
    return {"name": name, "fields": fields}


def pack(items, failed=None):
    return {
        "timestamp": "2026-11-17 12:00:00",
        "section": "hunan",
        "items": list(items),
        "error": None,
        "failed_categories": list(failed or []),
        "categories_total": 6,
    }


def fresh_state(tmp):
    snapshot.SNAPSHOT_DIR = tmp
    snapshot._SEEN_PATH = os.path.join(tmp, "_seen.json")
    # 缺失计数/复核状态也必须指到临时目录：此前漏改，跑一次测试就会把
    # 仓库里的 snapshots/_miss.json、_verify.json 写成测试夹具数据，
    # 下次真实抓取会带着这些脏 key 去判上线/下线。
    snapshot._MISS_PATH = os.path.join(tmp, "_miss.json")
    snapshot._VERIFY_PATH = os.path.join(tmp, "_verify.json")
    snapshot.POOL_TTL_DAYS = 2


def age_seen(tmp, seconds=3 * 86400, section="hunan"):
    """把采集时间戳往前拨，模拟「保留期已过」。"""
    p = os.path.join(tmp, "_seen.json")
    with open(p, encoding="utf-8") as f:
        data = json.load(f)
    for k in data.get(section, {}):
        data[section][k] -= seconds
    with open(p, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)


def names(items):
    return sorted(x["name"] for x in items)


def snapshot_items(section="hunan"):
    d = snapshot.load_snapshot(section) or {}
    return d.get("items") or []


results = []


def check(label, cond, detail=""):
    results.append((label, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + label + (("  -> " + detail) if detail and not cond else ""))


def case_union_accumulate():
    """源站只返回子集时：基线里的条目在保留期内继续保留，超期才回收。"""
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    base = [item("A%d" % i) for i in range(10)]
    snapshot.check_section("hunan", pack(base))          # 建基线

    r2 = snapshot.check_section("hunan", pack(base[:5])) # 本轮只返回 5 条
    check("子集：不判下架", r2 is None or r2["removed"] == [], str(r2))
    check("子集：基线仍保留 10 条", len(snapshot_items()) == 10, str(len(snapshot_items())))

    # 围栏复查：本省仍只搜到 5 条 → 确认另外 5 条下架
    r3 = snapshot.check_section("hunan", pack(base[:5]), fence_fetch=lambda: pack(base[:5]))
    removed = names(r3["removed"]) if r3 else []
    check("超期未再出现：判下架 5 条", sorted(removed) == sorted(names(base[5:])), str(removed))
    check("回收后基线只剩 5 条", len(snapshot_items()) == 5, str(len(snapshot_items())))
    shutil.rmtree(tmp)


def case_return_soon():
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    base = [item("B%d" % i) for i in range(6)]
    snapshot.check_section("hunan", pack(base))
    snapshot.check_section("hunan", pack(base[:3]))      # 缺 3 条（第一轮）
    r = snapshot.check_section("hunan", pack(base))      # 下一轮全回来
    check("漏采回补：不产生新增", r is None or r["added"] == [], str(r))
    check("漏采回补：基线恢复 6 条", len(snapshot_items()) == 6, str(len(snapshot_items())))
    shutil.rmtree(tmp)


def case_failed_category():
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    a = [item("C%d" % i, own="个人资费", typ="套餐") for i in range(4)]
    b = [item("D%d" % i, own="政企资费", typ="营销活动") for i in range(4)]
    snapshot.check_section("hunan", pack(a + b))

    # 政企/营销活动 接口整轮抓空，只返回个人套餐
    r = snapshot.check_section("hunan", pack(a, failed=["2,3"]))
    check("分类抓空：不判下架", r is None or r["removed"] == [], str(r))
    check("分类抓空：基线补齐到 8 条", len(snapshot_items()) == 8, str(len(snapshot_items())))
    r2 = snapshot.check_section("hunan", pack(a + b))
    check("接口恢复：不产生新增", r2 is None or r2["added"] == [], str(r2))
    shutil.rmtree(tmp)


def case_offline_date():
    """下线日期已到期的条目也不直接判下架：是否停售以上游复查是否仍返回为准。

    offineDay 混有年末占位日，过期值不等于真实停售；无复查回调时一律保留，
    围栏复查仍搜不到才确认下架。
    """
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    expired = item("E-old", off="2020年05月01日")
    alive = item("E-new", off="2099年12月31日")
    keep = item("E-stay")
    snapshot.check_section("hunan", pack([expired, alive, keep]))
    # 上游本轮仍返回：到期条目也先入库，不直接剔除。
    check("到期条目：本轮仍返回即入库", names(snapshot_items()) == ["E-new", "E-old", "E-stay"],
          str(names(snapshot_items())))
    # 下一轮只返回 E-stay、无复查回调：到期与未到期条目都保留，不擅自判下架。
    r = snapshot.check_section("hunan", pack([keep]))
    check("到期条目：无复查回调不判下架", r is None or r["removed"] == [], str(r))
    check("到期条目：基线三条都保留", names(snapshot_items()) == ["E-new", "E-old", "E-stay"],
          str(names(snapshot_items())))
    # 围栏复查仍只搜到 E-stay：E-old、E-new 复查搜不到，确认下架。
    r2 = snapshot.check_section("hunan", pack([keep]), fence_fetch=lambda: pack([keep]))
    removed = names(r2["removed"]) if r2 else []
    check("到期条目：复查搜不到才下架", sorted(removed) == ["E-new", "E-old"], str(removed))
    check("回收后基线只剩 E-stay", names(snapshot_items()) == ["E-stay"], str(names(snapshot_items())))
    shutil.rmtree(tmp)


def case_future_off_date():
    """下线日期在未来：保留期内保留，超期仍未出现才回收。"""
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    future = item("F-future", off="2099年12月31日")
    stay = item("F-stay")
    snapshot.check_section("hunan", pack([future, stay]))
    r1 = snapshot.check_section("hunan", pack([stay]))
    held_ok = (not r1 or not (r1.get("removed") or [])) and len(snapshot_items()) == 2
    r2 = snapshot.check_section("hunan", pack([stay]), fence_fetch=lambda: pack([stay]))
    removed = names(r2["removed"]) if r2 else []
    check("未来下线日期：保留期内不删", held_ok, str(r1))
    check("未来下线日期：超期判下架", removed == ["F-future"], str(removed))
    shutil.rmtree(tmp)


def case_empty_scan_snapshot():
    """快照层：接口整轮返回 0 条时不得清空基线。"""
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    base = [item("G%d" % i) for i in range(3)]
    snapshot.check_section("hunan", pack(base))
    r = snapshot.check_section("hunan", pack([]))
    check("快照层空扫描：不产生变化", r is None, str(r))
    check("快照层空扫描：基线保持 3 条", len(snapshot_items()) == 3, str(len(snapshot_items())))
    shutil.rmtree(tmp)


def case_build_site_empty_scan():
    """构建层：快照 0 条、基线有数据时，不得把线上数据清空、不得记下架。"""
    import build_site

    root = tempfile.mkdtemp()
    for sub in ("snapshots", "_prev", "_site/data", "_site/prev"):
        os.makedirs(os.path.join(root, sub), exist_ok=True)
    build_site.ROOT = root
    build_site.SNAP = os.path.join(root, "snapshots")
    build_site.PREV = os.path.join(root, "_prev")
    build_site.SITE = os.path.join(root, "_site")
    build_site.DATA = os.path.join(root, "_site", "data")
    build_site.PREV_OUT = os.path.join(root, "_site", "prev")

    base = {"timestamp": "2026-11-17 10:00:00", "section": "hunan", "items": [item("F%d" % i) for i in range(3)]}
    json.dump(base, open(os.path.join(root, "_prev", "hunan.json"), "w", encoding="utf-8"), ensure_ascii=False)
    json.dump({"timestamp": "2026-11-17 12:00:00", "section": "hunan", "items": []},
              open(os.path.join(root, "snapshots", "hunan.json"), "w", encoding="utf-8"), ensure_ascii=False)

    build_site.main()

    data = json.load(open(os.path.join(build_site.DATA, "hunan.json"), encoding="utf-8"))
    prev = json.load(open(os.path.join(build_site.PREV_OUT, "hunan.json"), encoding="utf-8"))
    hist = json.load(open(os.path.join(build_site.DATA, "history.json"), encoding="utf-8"))
    removed = sum((r.get("hunan", {}) or {}).get("removed", 0) or 0 for r in hist if isinstance(r, dict))
    check("构建层空扫描：线上数据保持 3 条", len(data.get("items") or []) == 3, str(len(data.get("items") or [])))
    check("构建层空扫描：基线不被空快照覆盖", len(prev.get("items") or []) == 3, str(len(prev.get("items") or [])))
    check("构建层空扫描：不记下架", removed == 0, str(removed))
    shutil.rmtree(root, ignore_errors=True)


def case_empty_category_real_key():
    """回归：抓取层写的是 "tariffAttr,type1,type2"（2,1,1），
    分类补基线时必须按 type1,type2 命中，否则河南个人套餐空返回会把整批判下架。"""
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    a = [item("H%d" % i, own="个人资费", typ="套餐") for i in range(5)]
    b = [item("I%d" % i, own="政企资费", typ="营销活动") for i in range(3)]
    snapshot.check_section("henan", pack(a + b))
    r = snapshot.check_section("henan", pack(b, failed=["2,1,1"]))
    check("三键分类键：不判下架", r is None or r["removed"] == [], str(r))
    check("三键分类键：基线补齐到 8 条", len(snapshot_items("henan")) == 8,
          str(len(snapshot_items("henan"))))
    shutil.rmtree(tmp)


def case_bulk_verify_refused():
    """回归：复核待回收量是整批时，抽样不足以证明下线，必须拒绝整批删除。"""
    tmp = tempfile.mkdtemp()
    fresh_state(tmp)
    base = [item("J%d" % i) for i in range(100)]
    snapshot.check_section("hunan", pack(base))
    keys = [snapshot._key_of(x) for x in base[:80]]
    snapshot._verify_save({"hunan": {"rounds": 3, "keys": sorted(keys)}})
    removed = snapshot.verify_resolve("hunan", False)
    check("整批复核：拒绝删除", removed == 0, str(removed))
    check("整批复核：基线保持 100 条", len(snapshot_items()) == 100,
          str(len(snapshot_items())))
    shutil.rmtree(tmp)


case_union_accumulate()
case_return_soon()
case_failed_category()
case_offline_date()
case_future_off_date()
case_empty_scan_snapshot()
case_build_site_empty_scan()
case_empty_category_real_key()
case_bulk_verify_refused()

failed = [r for r in results if not r[1]]
print("\n%d/%d 通过" % (len(results) - len(failed), len(results)))
sys.exit(1 if failed else 0)
