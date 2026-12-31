# 快照模块：存储历史数据并对比变化
import json
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from fence import confirm_removed  # noqa: E402
from site_compact import unpack_obj  # noqa: E402

SNAPSHOT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "snapshots")
os.makedirs(SNAPSHOT_DIR, exist_ok=True)

# 源站按「IP + UA 配额」返回**波动的子集**：同一分类不同时刻可能返回 1,480 或 1,567 条。
# 每轮直接用单次结果覆盖快照，就会「这轮少 87 条、下轮又多 87 条」，站点看起来永远不齐。
# 因此快照改为**跨轮累积并集**：没再采到的条目继续原样保留。下架唯一依据是业务自带的
# 「下线日期」——只有下线日期已到期才回收；不再因「本轮 / 多轮没采到」强制判下架。
POOL_TTL_DAYS = float(os.getenv("POOL_TTL_DAYS") or "2")
_SEEN_PATH = os.path.join(SNAPSHOT_DIR, "_seen.json")

# 归属/资费类型 → 抓取分类（与 fetcher.TYPE_COMBOS 的 (type1,type2) 对应）
_OWN_TO_T1 = {"个人资费": "1", "政企资费": "2"}
_TYPE_TO_T2 = {"套餐": "1", "加装包": "2", "营销活动": "3", "流量包": "4", "其他业务": "5"}
_DATE_RE = re.compile(r"(\d{4})\D{0,3}(\d{1,2})\D{0,3}(\d{1,2})")


def _snapshot_path(section: str) -> str:
    return os.path.join(SNAPSHOT_DIR, f"{section}.json")


def load_snapshot(section: str):
    """读取上次抓取结果，不存在返回 None"""
    path = _snapshot_path(section)
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return unpack_obj(json.load(f))
    except Exception:
        return None


def save_snapshot(section: str, data: dict):
    """保存本次抓取结果。

    紧凑格式（无缩进/无多余空格）：快照体量大（33 省约 60MB），
    indent=2 会让工作区再膨胀约 16%，拖慢 Actions 每次 checkout。
    原子写入：先写临时文件再 os.replace，避免进程中途被 kill 时
    留下半个 JSON，导致下一轮基线损坏、全量误报。
    """
    path = _snapshot_path(section)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def _parse_name(item) -> str:
    """从资费条目里解析业务名称。新版 item 为 dict{'name':...}，兼容旧版字符串。"""
    if isinstance(item, dict):
        return (item.get("name") or "").strip()
    if isinstance(item, str):
        for sep in ("：", ":"):
            if sep in item:
                return item.split(sep, 1)[0].strip()
        return item.strip()
    return ""


def _same_structure(old_items: list, new_items: list) -> bool:
    """新旧快照数据格式是否一致（都是结构化 dict 或都是字符串）。"""
    def is_dict(l):
        return bool(l) and isinstance(l[0], dict)
    return is_dict(old_items) == is_dict(new_items)


def _field_keys(items: list):
    """取快照条目统一的 fields 字段键集合；无结构字段时返回 None。"""
    for it in (items or []):
        if isinstance(it, dict):
            f = it.get("fields")
            if isinstance(f, dict):
                return tuple(sorted(f.keys()))
    return None


def _structure_upgraded(old_items: list, new_items: list) -> bool:
    """新旧快照字段结构是否不一致（字段集新增/删减，如新增采集字段）。"""
    ok, nk = _field_keys(old_items), _field_keys(new_items)
    return ok is not None and nk is not None and ok != nk


def _norm(v):
    if v is None:
        return ""
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return str(v).strip()


def _mobile_key(item):
    """移动业务身份键：优先稳定业务编号，否则名称+分类；绝不包含价格/字段内容。"""
    if not isinstance(item, dict):
        return ("text", _parse_name(item))
    fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
    for k in ("productCode", "goodsCode", "businessCode", "code", "方案编号"):
        v = fields.get(k) or item.get(k)
        if v not in (None, ""):
            return ("code", k, _norm(v))
    return ("name", _norm(item.get("name")), _norm(fields.get("资费类型")), _norm(fields.get("归属")))


def _mobile_fields(item):
    if isinstance(item, dict):
        f = item.get("fields")
        if isinstance(f, dict):
            return {k: v for k, v in f.items()}
        return {k: v for k, v in item.items() if k not in ("id", "name")}
    return {"name": item}


def _changed(old, new):
    a, b = _mobile_fields(old), _mobile_fields(new)
    return {k: (a.get(k), b.get(k)) for k in sorted(set(a) | set(b)) if _norm(a.get(k)) != _norm(b.get(k))}


def diff(old_items: list, new_items: list) -> dict:
    """重复安全的移动 Diff：同身份一对一匹配，避免同名条目互相覆盖。"""
    old, new = list(old_items or []), list(new_items or [])
    used_old, used_new = set(), set()
    pairs = []

    def groups(items, key_fn, used):
        out = {}
        for i, x in enumerate(items):
            if i not in used:
                out.setdefault(key_fn(x), []).append(i)
        return out

    # 先精确 ID；只有唯一 ID 才配对。
    om, nm = groups(old, lambda x: _norm(x.get("id")) if isinstance(x, dict) else "", used_old), groups(new, lambda x: _norm(x.get("id")) if isinstance(x, dict) else "", used_new)
    for k in set(om) & set(nm):
        if k and len(om[k]) == len(nm[k]) == 1:
            oi, ni = om[k][0], nm[k][0]; used_old.add(oi); used_new.add(ni); pairs.append((oi, ni))

    # 再稳定业务键；多条同身份时一对一，不覆盖。
    om, nm = groups(old, _mobile_key, used_old), groups(new, _mobile_key, used_new)
    for k in set(om) & set(nm):
        for oi, ni in zip(om[k], nm[k]):
            used_old.add(oi); used_new.add(ni); pairs.append((oi, ni))

    added = [new[i] for i in range(len(new)) if i not in used_new]
    removed = [old[i] for i in range(len(old)) if i not in used_old]
    modified = []
    for oi, ni in pairs:
        changed = _changed(old[oi], new[ni])
        if changed:
            modified.append({"name": _parse_name(new[ni]), "old": _mobile_fields(old[oi]), "new": _mobile_fields(new[ni]), "changed": changed})
    return {"added": added, "removed": removed, "modified": modified, "restored": []}

def _key_of(item):
    return json.dumps(_mobile_key(item), ensure_ascii=False, separators=(",", ":"))


def _cat_of(item):
    """从条目字段推回抓取分类 (type1,type2)，如 "1,2"。推不出返回空串。"""
    f = _mobile_fields(item)
    t1 = _OWN_TO_T1.get(_norm(f.get("归属")))
    t2 = _TYPE_TO_T2.get(_norm(f.get("资费类型")))
    return f"{t1},{t2}" if t1 and t2 else ""


def _cat_norm(key):
    """把分类键归一为 "type1,type2"。

    历史上 fetcher 写的是 "tariffAttr,type1,type2"（如 "2,1,1"），而
    _cat_of() 产出的是 "type1,type2"（如 "1,1"）。两者直接比较永远不相等，
    导致「本轮抓空的分类」从未按分类沿用基线 —— 河南个人套餐偶发空返回时，
    1600+ 条存量业务因此被整批判成下架（下一轮又整批补录）。这里统一取
    最后两段，三键旧格式与两键新格式都能正确命中。
    """
    parts = [p.strip() for p in str(key or "").split(",") if p.strip()]
    return ",".join(parts[-2:]) if len(parts) >= 2 else ""


def _off_date(item):
    """解析业务自带的「下线日期」，返回 YYYY-MM-DD；无/无法识别返回空串。"""
    f = _mobile_fields(item)
    raw = _norm(f.get("下线日期"))
    if not raw:
        return ""
    m = _DATE_RE.search(raw)
    if not m:
        return ""
    y, mo, d = m.groups()
    try:
        return "%04d-%02d-%02d" % (int(y), int(mo), int(d))
    except ValueError:
        return ""


def merge_failed_categories(prev_items, new_items, failed_keys):
    """把基线里属于「本轮抓空分类」的条目补回去。

    接口没返回数据不等于这批业务下架；不补齐就会在 diff 里变成整分类的下架，
    下一轮接口恢复又整批「新增」。返回 (补齐后的列表, 补齐条数)。
    """
    if not failed_keys or not prev_items:
        return list(new_items or []), 0
    have = {_key_of(x) for x in (new_items or [])}
    want = {_cat_norm(k) for k in failed_keys}
    kept = [x for x in prev_items
            if _cat_of(x) in want and _key_of(x) not in have]
    if not kept:
        return list(new_items or []), 0
    return kept + list(new_items or []), len(kept)


MISS_ROUNDS = max(1, int(os.getenv("MISS_ROUNDS") or "3"))
# 单轮批量回收护栏：超过该截面就判为采样残缺，本轮不回收
MISS_BULK_RATIO = float(os.getenv("MISS_BULK_RATIO") or "0.2")
MISS_BULK_MIN = int(os.getenv("MISS_BULK_MIN") or "50")
VERIFY_SAMPLE = int(os.getenv("VERIFY_SAMPLE") or "3")
_VERIFY_PATH = os.path.join(SNAPSHOT_DIR, "_verify.json")
_MISS_PATH = os.path.join(SNAPSHOT_DIR, "_miss.json")


def _miss_load():
    try:
        with open(_MISS_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _miss_save(state):
    try:
        tmp = _MISS_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, _MISS_PATH)
    except Exception as e:
        print(f"  [state] 缺失轮次写入失败: {e}")


def _verify_load():
    try:
        with open(_VERIFY_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _verify_save(state):
    try:
        tmp = _VERIFY_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, _VERIFY_PATH)
    except Exception as e:
        print(f"  [state] 复核状态写入失败: {e}")


def _seen_load():
    try:
        with open(_SEEN_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _seen_save(state):
    try:
        tmp = _SEEN_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, _SEEN_PATH)
    except Exception as e:
        print(f"  [state] 采集时间戳写入失败: {e}")


def union_with_baseline(section, prev_items, new_items):
    """把本轮结果与基线做并集，仅按「业务下线日期」回收。

    - 本轮采到的条目：更新内容、刷新 last_seen，缺失计数归零
    - 本轮没采到的条目：先观察（源站子集波动）；连续 MISS_ROUNDS 轮未检索到
      则回收，判为下线停售
    - 「下线日期」已到期：立即丢弃（视为下架）；无下线日期或日期在未来则按缺失计数处理

    返回 (合并后的列表, 保留条数, 回收条数)。采集时间戳存在 snapshots/_seen.json。
    """
    state = _seen_load()
    miss_all = _miss_load()
    sec_seen = state.setdefault(section, {})
    sec_miss = miss_all.setdefault(section, {})
    now = time.time()
    today = time.strftime("%Y-%m-%d")

    # 清掉上一轮护栏留下的「本轮免复核」标记：defer 只对触发它的那一轮生效，
    # 下一轮若仍大量缺失，才允许进入抽样复核。
    verify_all = _verify_load()
    _v = verify_all.get(section)
    if _v and _v.pop("defer", None) is not None:
        verify_all[section] = _v
        _verify_save(verify_all)

    merged = {}
    for it in prev_items or []:
        k = _key_of(it)
        merged[k] = it
        sec_seen.setdefault(k, now)      # 老数据迁移：初次没有时间戳，先给一个宽限
    fresh = set()
    for it in new_items or []:
        k = _key_of(it)
        merged[k] = it
        sec_seen[k] = now
        fresh.add(k)

    out, held, dropped = [], 0, 0
    pending = []
    missed = []
    for k, it in merged.items():
        off = _off_date(it)
        if off and off <= today:
            sec_seen.pop(k, None)
            sec_miss.pop(k, None)
            dropped += 1
            continue
        if k in fresh:
            sec_miss[k] = 0
        else:
            # 连续 MISS_ROUNDS 轮未检索到 → 候选下架；先攒起来判断是否批量
            sec_miss[k] = int(sec_miss.get(k) or 0) + 1
            missed.append(k)
            if sec_miss[k] >= MISS_ROUNDS:
                pending.append(k)
                continue
            held += 1
        out.append(it)

    # 本轮缺失量是否达到「大量」：单轮大量缺失只会是源站返回残缺，
    # 连续 MISS_ROUNDS 次都大量缺失时才进入抽样复核。
    large = bool(missed) and len(missed) > max(MISS_BULK_MIN, int(len(merged) * MISS_BULK_RATIO))
    verify_all = _verify_load()
    if large:
        v = verify_all.get(section) or {"rounds": 0, "keys": []}
        v["rounds"] = int(v.get("rounds") or 0) + 1
        if pending:
            v["keys"] = sorted(set(pending))
            # 本轮刚被「大量缺失」护栏拦下，禁止在同一轮里紧接着抽样复核：
            # 复核只抽 3 条，一次补抓为空（源站对河南大分类就会偶发空返回）
            # 就会把上千条整批判成下线（河南 1600+ 条事故的直接触发点）。
            v["defer"] = 1
        verify_all[section] = v
        print("  [复核] 板块 %s 第 %d 次大量缺失（%d/%d 条），待抽样确认"
              % (section, v["rounds"], len(missed), len(merged)))
    elif verify_all.pop(section, None) is not None:
        print("  [复核] 板块 %s 本轮缺失量回落，清空复核状态" % section)
    _verify_save(verify_all)

    # 批量护栏：候选回收量过大时先保留并压回计数，等复核结论
    if pending and large:
        for k in pending:
            sec_miss[k] = 1
            out.append(merged[k])
            held += 1
    else:
        for k in pending:
            sec_seen.pop(k, None)
            sec_miss.pop(k, None)
            dropped += 1

    state[section] = {k: v for k, v in sec_seen.items() if k in merged}
    _seen_save(state)
    # 只落盘有缺失计数的键，避免每轮把几千个 0 写进仓库
    miss_all[section] = {k: v for k, v in sec_miss.items() if k in merged and v}
    _miss_save(miss_all)
    return out, held, dropped


def verify_needed():
    """达到 MISS_ROUNDS 次大量缺失、需要抽样复核的板块。

    带 defer 的板块表示「本轮刚被批量护栏拦下」，同一轮不再复核，
    留到下一轮；否则护栏与复核会互相拆台。
    """
    st = _verify_load()
    return [sec for sec, v in st.items()
            if int((v or {}).get("rounds") or 0) >= MISS_ROUNDS
            and (v or {}).get("keys")
            and not (v or {}).get("defer")]


def verify_abort(section):
    """复核无法得出结论（补抓本身为空/不完整）：保留全部条目，计数压回 1。

    返回复核范围内的条数。
    """
    st = _verify_load()
    v = st.pop(section, None) or {}
    _verify_save(st)
    keys = set(v.get("keys") or [])
    miss = _miss_load()
    sec_miss = miss.setdefault(section, {})
    for k in keys:
        sec_miss[k] = 1
    miss[section] = {k: n for k, n in sec_miss.items() if n}
    _miss_save(miss)
    return len(keys)


def verify_items(section):
    """复核范围内的条目（来自快照）。"""
    keys = set((_verify_load().get(section) or {}).get("keys") or [])
    data = load_snapshot(section) or {}
    return [x for x in (data.get("items") or []) if _key_of(x) in keys]


def verify_resolve(section, still_present):
    """复核结论：仍能检到 → 误判，保留并清空计数；确认缺失 → 移出快照。

    移出快照后，build_site 的 diff 会把这些条目记为下线停售。
    返回被移出的条数（误判时为 0）。
    """
    st = _verify_load()
    v = st.pop(section, None) or {}
    _verify_save(st)
    keys = set(v.get("keys") or [])
    miss = _miss_load()
    sec_miss = miss.setdefault(section, {})
    if still_present or not keys:
        for k in keys:
            sec_miss[k] = 1
        miss[section] = {k: n for k, n in sec_miss.items() if n}
        _miss_save(miss)
        return 0
    data = load_snapshot(section) or {}
    items = list(data.get("items") or [])
    # 复核只抽 3 条，只适合确认「个别条目」下线；若待回收量本身就是整批
    # （超过 MISS_BULK_MIN / MISS_BULK_RATIO），抽样无论命中与否都不足以证明
    # 这批业务集体下架，直接拒绝回收并保留观察（河南 1600+ 条事故）。
    if keys and items and len(keys) > max(MISS_BULK_MIN, int(len(items) * MISS_BULK_RATIO)):
        print("  [复核] 板块 %s 待回收 %d 条（占 %d 条的 %.0f%%），"
              "抽样无法证明整批下线，拒绝回收，保留观察"
              % (section, len(keys), len(items),
                 100.0 * len(keys) / max(1, len(items))))
        for k in keys:
            sec_miss[k] = 1
        miss[section] = {k: n for k, n in sec_miss.items() if n}
        _miss_save(miss)
        return 0
    kept = [x for x in items if _key_of(x) not in keys]
    removed = len(items) - len(kept)
    if removed:
        data["items"] = kept
        save_snapshot(section, data)
    seen = _seen_load()
    sec_seen = seen.setdefault(section, {})
    for k in keys:
        sec_miss.pop(k, None)
        sec_seen.pop(k, None)
    miss[section] = {k: n for k, n in sec_miss.items() if n}
    _miss_save(miss)
    _seen_save(seen)
    return removed


def check_section(section: str, new_data: dict, failed_categories=None, fence_fetch=None):
    """对比某板块变化，返回变化报告 dict 或 None。

    三层护栏，目的都是把「接口没返回数据」和「业务真的下架」分开：

      1) failed_categories 里的分类本轮彻底抓空 → 用基线补齐该分类的条目。
      2) 快照改为**跨轮累积并集**：源站每次只返回一个波动的子集，本轮没采到
         的条目原样保留；只有「下线日期」已到期才回收（回收的那部分才是真正
         的下架），不再因多轮缺失判下架。
      3) 空扫描（整板块 0 条）直接保留旧快照，不记变化。

    这样每次采集都会把新看到的条目并进快照，覆盖面逐轮扩大，站点不再
    「这轮少一批、下轮多一批」。
    """
    old = load_snapshot(section)
    prev_items = (old or {}).get("items") or []
    cur = dict(new_data or {})
    # 不在入库环节按下线日期剔除：offineDay 混有年末占位日，是否停售以上游
    # 是否仍返回为准，统一交由下方围栏复查判定（见下方说明）。
    items = list(cur.get("items") or [])
    cur["items"] = items

    if prev_items and failed_categories:
        merged_items, merged = merge_failed_categories(prev_items, items, set(failed_categories))
        if merged:
            print("  [补齐] 板块 %s 有 %d 个分类本轮抓空，沿用基线 %d 条，不计入变化"
                  % (section, len(set(failed_categories)), merged))
            items = merged_items
            cur["items"] = items

    # 空扫描：本轮一条都没采到而基线有数据 → 接口未返回，不是业务集体下架。
    # 不写快照、不改基线，等下一轮（写空快照会让下游整板块判成下架）。
    if prev_items and not items:
        print("  [空扫描] 板块 %s 本轮 0 条、基线 %d 条，保留旧快照" % (section, len(prev_items)))
        return None

    # 下架围栏：本轮没采到的条目先只复查本省。
    # >50 条连续复查两次；<=50 条复查一次；复查不完整则全部保留。
    #
    # 注意：不能仅凭「下线日期已到期」就直接判下架。移动上游 offineDay 混有
    # 大量年末占位日（如 20261231、20371231、20501231），其中 12-31 这类
    # 当年年末值被填给了刚上线、长有效期（36 个月 / 3 年）的在售业务；实测
    # 被判「当天到期」的条目在官方接口里仍公示返回（新疆 827 条中 821 条
    # 仍在列）。到期日只是上游填写值，业务是否真停售以上游当前是否仍返回为准，
    # 因此到期条目与未到期缺失条目一样进围栏复查：复查仍搜不到才确认下架，
    # 复查到则保留。
    held, dropped = 0, 0
    if prev_items:
        cur_keys = {_key_of(x) for x in items}
        missing = []
        for x in prev_items:
            k = _key_of(x)
            if k in cur_keys:
                continue
            missing.append(x)
        if missing:
            if section != "quanguo" and fence_fetch is not None:
                confirmed, kept, stats = confirm_removed(
                    missing, fence_fetch, label=section)
                if stats.get("aborted"):
                    kept = missing
                have = {_key_of(x) for x in items}
                for x in kept:
                    k = _key_of(x)
                    if k not in have:
                        items.append(x)
                        have.add(k)
                held = len(kept)
                dropped += len(confirmed)
            else:
                # 没有复查回调时不主动判下架，避免把抓取残缺当成下线。
                items.extend(missing)
                held = len(missing)
        cur["items"] = items
        if held or dropped:
            print("  [下架围栏] 板块 %s 保留 %d 条、确认下架 %d 条"
                  % (section, held, dropped))

    # 若旧快照格式与新数据不兼容（如升级前的字符串快照），先重建基线不通知。
    if old is not None and not _same_structure(prev_items, items):
        print(f"  [基线] 板块 {section} 快照格式已升级，重建基线不通知")
        save_snapshot(section, cur)
        return None
    # 字段结构升级（如新增采集字段）同样重建基线，避免一次性全量误报"修改"
    if old is not None and _structure_upgraded(prev_items, items):
        print(f"  [基线] 板块 {section} 快照字段结构升级，重建基线不通知")
        save_snapshot(section, cur)
        return None

    d = diff(prev_items, items)
    real_removed = d["removed"]

    # 抓取结果全部生效：不按下线/上线日期回退或改判任何条目
    has_change = bool(d["added"] or real_removed or d["modified"])
    report = {
        "section": section,
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "added": d["added"],
        "removed": real_removed,
        "modified": d["modified"],
        "restored": [],
        "held": held,
        "keep_old": None if not old else old.get("timestamp"),
    }
    save_snapshot(section, cur)
    return report if has_change else None
