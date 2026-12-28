# -*- coding: utf-8 -*-
# 抓取模块（纯 HTTP 接口版，零浏览器依赖）
# 相比旧版（Playwright 开浏览器渲染 DOM，约 20 秒）：
#   1) 直接请求数据接口 getTariffListInfo，拿到加密响应后 AES-128-CBC 解密
#   2) 全量一次拉取，无翻页、无渲染等待，两次请求 1~2 秒完成
#   3) 彻底绕开 GitHub Actions 出口 IP 被源站风控、JS 资源加载失败等浏览器路径问题
#
# 接口协议（逆向自页面前端 JS）：
#   - 请求：明文 JSON -> AES-128-CBC(Key/IV 固定) -> hex 大写，POST 到 getTariffListInfo
#   - 响应：{"body":"<hex 密文>"} -> AES-128-CBC 解密 -> 明文 JSON(资费列表)
#   - 板块：tariffAttr=1 为"全网资费"，tariffAttr=2 为"湖南资费"
import concurrent.futures
import json
import os
import sys as _sys
# 公共执行器位于 pipelines/（main.py 从 pipelines/mobile 启动，需显式加入路径）
_PIPELINES_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PIPELINES_DIR not in _sys.path:
    _sys.path.insert(0, _PIPELINES_DIR)
from parallel_common import chunk_scopes
from fetch_progress_reporter import ProgressReporter
import random
import re
import socket
import ssl
import threading
import time
import uuid
import urllib.request
import urllib.error

from Crypto.Cipher import AES

from config import SECTIONS
from province_table import SECTION_INFO

# Actions 出口普遍没有可用 IPv6 路由：getaddrinfo 先返回 AAAA，连接抛
# [Errno 101] Network is unreachable，再回落 A 重连。每次请求多一次失败尝试，
# 配合 _post 的指数退避会把单轮抓取拖到 20 分钟，也放大了"分类抓取失败"。
# 这里只解析 IPv4 地址，消掉这类无效尝试。
_orig_getaddrinfo = socket.getaddrinfo


def _getaddrinfo_ipv4(host, port, family=0, type=0, proto=0, flags=0):
    return _orig_getaddrinfo(host, port, socket.AF_INET, type, proto, flags)


socket.getaddrinfo = _getaddrinfo_ipv4

AES_KEY = b"1234123412ABCDEF"
AES_IV = b"ABCDEF1234123412"

API_URL = (
    "https://h.app.coc.10086.cn/website/nrapigate/nrtariff/new/Tariff/"
    "getTariffListInfo"
)
# 动态分类目录：与官网页面同源，按省返回该省实际存在的
# (tariffAttr,type1,type2) 组合。只抓固定 10 个组合会漏掉
# 本省「全网资费(attr=1)」等分类，导致多数省份只有同类站 15%~50% 的量。
TYPE2_URL = (
    "https://h.app.coc.10086.cn/website/nrapigate/nrtariff/new/Tariff/"
    "getType2List"
)
PAGE_URL = (
    "https://h.app.coc.10086.cn/cmcc-app/pc-pages/"
    "tariffZonePers.html?pageId=834148205904408576&prov=731&channelId=P00000010677"
)
# UA 指纹池：源站按「IP+UA 指纹」隔离限流配额，同一 UA 池总配额有限、耗尽后返回确定性子集。
# 因此每个分类抓取前都轮换一个真实移动端 UA（12 个分类 = 12 个独立配额池），互不挤占。
UA_POOL = [
    "Mozilla/5.0 (Linux; Android 13; SM-S9110) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13; SM-S9180) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/119.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13; ELE-AL00) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/116.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 12; V2141A) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/115.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 12; 2201123C) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/111.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13; PGT-AN00) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/113.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 12; 21091116AC) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/108.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 11; PDEM30) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/106.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13; 2304FPN6DC) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/118.0 Mobile Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.2 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 16_6 like Mac OS X) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/16.6 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.1 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 16_5 like Mac OS X) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/16.5 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 13; 2211133C) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/117.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 12; RMX3300) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/114.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 11; V1938A) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/110.0 Mobile Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 15_8 like Mac OS X) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/15.8 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 13; 22081212C) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/116.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 12; CPH2293) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/112.0 Mobile Safari/537.36",
]
UA = UA_POOL[0]  # 每个分类抓取前会再次轮换

# 湖南 14 地市码 -> 中文
HN_CITY = {
    "7310": "长沙", "7311": "株洲", "7300": "岳阳", "7312": "湘潭", "7340": "衡阳",
    "7350": "郴州", "7360": "常德", "7370": "益阳", "7380": "娄底", "7390": "邵阳",
    "7430": "湘西", "7440": "张家界", "7450": "怀化", "7460": "永州",
}
# 省码 -> 中文
PROV_CN = {
    "BJ": "北京", "TJ": "天津", "HE": "河北", "SX": "山西", "NM": "内蒙古",
    "LN": "辽宁", "JL": "吉林", "HL": "黑龙江", "SH": "上海", "JS": "江苏",
    "ZJ": "浙江", "AH": "安徽", "FJ": "福建", "JX": "江西", "SD": "山东",
    "HA": "河南", "HB": "湖北", "HN": "湖南", "GD": "广东", "GX": "广西",
    "HI": "海南", "CQ": "重庆", "SC": "四川", "GZ": "贵州", "YN": "云南",
    "XZ": "西藏", "SN": "陕西", "GS": "甘肃", "QH": "青海", "NX": "宁夏",
    "XJ": "新疆",
}

# 统一输出字段键（缺失/为空补空串，保证快照字段集稳定可比）
FIELD_KEYS = [
    "资费标准", "方案编号", "资费类型", "归属", "适用范围", "适用地区", "销售渠道",
    "上线日期", "下线日期", "有效期限", "在网要求", "退订方式", "违约责任",
    "国内通话", "国内通用流量", "短信", "定向流量", "宽带", "移动高清", "权益",
    "超出资费说明", "其他服务内容", "其他说明",
]

# 分类映射：type1=个人/政企，type2=套餐/加装包/营销活动/流量包/其他业务
TYPE1_CN = {"1": "个人资费", "2": "政企资费"}
TYPE2_CN = {"1": "套餐", "2": "加装包", "3": "营销活动", "4": "流量包", "5": "其他业务"}
# 每个板块要抓的分类组合 (type1, type2)，覆盖全量。
# 注意 type2=4（流量包/流量模组）之前漏抓：这类 bean 的条目放在 moduleList[].tariffList，
# 而旧解析只读 nonModuleList，导致每轮丢掉一大批（实测全网单类就有 1,300+ 条）。
# type2=5（其他业务）同样是漏抓分类：装机调测费、新消息、主副卡套外资费同享服务等，
# 全部不在原 7 个组合里，导致「有些业务怎么都搜不到」（实测河南个人 197 条、北京 9 条）。
TYPE_COMBOS = [("1", "1"), ("1", "2"), ("1", "3"), ("1", "4"), ("1", "5"),
               ("2", "1"), ("2", "2"), ("2", "3"), ("2", "4"), ("2", "5")]
# 分类间请求间隔（秒）。连续请求序列中后段分类会被源站瞬时限流降级(缺量)，
# 实测 8s 间隔可保证 6 个分类全量返回；间隔过大则单轮耗时过久，取 8s 均衡。
# 并发模式下该值仅作为批次间的基础间隔，实际等待远小于串行模式。
FETCH_INTERVAL = float(os.getenv("FETCH_INTERVAL") or "8.0")
# 板块间间隔（秒）。串行模式沿用 FETCH_INTERVAL；并发模式默认 2s，
# 因为并发已把单板块耗时压到秒级，再用 8s 会白白拖长整轮。
SECTION_INTERVAL = float(os.getenv("SECTION_INTERVAL") or "2.0")
# 分类并发度：同一板块内同时发起多少个分类请求。
# 源站按「IP+UA 指纹」隔离限流配额，每个分类用独立 UA，故并发不会互相挤占。
# 默认 3（保守，兼顾速度与安全）；实测抓取不全时可下调为 1（退化为串行）。
# 设为 1 即完全等价于旧的串行行为，可随时回退。
FETCH_WORKERS = max(1, int(os.getenv("FETCH_WORKERS") or "3"))
PROVINCE_WORKERS = max(1, int(os.getenv("PROVINCE_WORKERS") or "1"))
# 整轮抓取硬截止（秒）。超过后不再发起新请求，保留已抓到的板块，避免单轮卡死。
# 0 表示不启用；默认 3000 秒（50 分钟），为构建和提交留出余量。
_FETCH_DEADLINE_SECONDS = float(os.getenv("FETCH_DEADLINE_SECONDS") or "3000")
_DEADLINE_AT = 0.0
# 单请求 read timeout（秒）。源站偶发只握手不应答时 60s 会把每个分类拖到
# 6*(60+退避)≈7 分钟，31 省 / 3 并行 = 11 批 → 77 分钟，正好撞上 CI 70 分钟闸门。
# 降到 30s 并让重试遵守整轮 deadline，可把最坏单轮压回 50 分钟硬截止内。
_HTTP_TIMEOUT = float(os.getenv("FETCH_HTTP_TIMEOUT") or "30")


def _check_deadline():
    """整轮硬截止检查：超过后不再发起新请求、不再等待退避。"""
    if _DEADLINE_AT and time.time() >= _DEADLINE_AT:
        raise TimeoutError("fetch deadline reached")


def _deadline_sleep(seconds):
    """分段 sleep：到达整轮硬截止立即抛错，避免长退避把进程拖过 CI 闸门。"""
    end = time.time() + seconds
    while True:
        _check_deadline()
        left = end - time.time()
        if left <= 0:
            return
        time.sleep(min(1.0, left))
# ---- 收敛式多轮抓取（根治漏抓的核心）----
# 背景：源站按「IP + UA 指纹」隔离限流配额，配额耗尽时返回**确定性子集**，
# 表现为「某批业务从来抓不到」：条数只是略少（躲过降级告警），且从未抓到过
# 所以不产生 diff，最终被误判成「该省长期无变化」。
#
# 策略：每轮换一个独立 UA 指纹池抓取，结果取并集，直到【收敛】——
#   连续 CONVERGE_IDLE 轮都没有带来新条目即停止，不再空转。
# 这样既保证抓全（有新增就继续），又不会无谓拖长耗时（收敛就停）。
# ★ V39 强制全量抓取（2026-12-28 实测证据推翻 2026-10-19 单轮结论）：
#   同一板块 beijing 用 3 轮 UA 轮换取并集抓到 4284 条，比线上单轮基线 4266
#   多出 18 条官网真实在售业务（12580惠出行白金会员、12580惠视界乐享版等），
#   且 OLD_ONLY=0 —— 说明源站确实按 UA/配额返回波动子集，单轮必漏。
#   因此默认改为多轮收敛：有新增就继续换 UA 抓取，连续 CONVERGE_IDLE 轮
#   无新增即提前停止，既抓全又不空转；上限 FETCH_ROUNDS 防止单板块跑飞。
FETCH_ROUNDS = max(2, int(os.getenv("FETCH_ROUNDS") or "5"))          # 常规轮数上限
# 连续多少轮无新增判定为收敛（至少跑 2 轮，确认子集已稳定）
CONVERGE_IDLE = max(2, int(os.getenv("CONVERGE_IDLE") or "2"))
# 多轮之间条数差异超过该比例时告警（源站确实在返回不同子集，仅日志、不拦截）
ROUND_DIFF_WARN = float(os.getenv("ROUND_DIFF_WARN") or "0.05")
# 全网资费：源站按省返回不同子集且单轮必漏（实测同一分类两次 2828/2959），
# 与各省一样多轮收敛取并集，保证全网口径不漏业务。
QW_ROUNDS = max(2, int(os.getenv("QW_ROUNDS") or "5"))
# 空结果重试：源站对个别省的大分类（河南「个人资费/套餐」1600+ 条）会偶发
# 返回「请求成功但 beans 为空」的确定性空集（同一 IP+UA 配额耗尽时的表现）。
# 实测连续 6 次抽样出现 1 次空返回；空集若被直接采信，该分类全部基线条目
# 会被判成下架（河南曾在两轮之间整批掉 1600+ 条、下轮又整批补录）。
# 因此空结果先换 UA 重试，重试用尽仍空才计入 empty_categories。
EMPTY_RETRY = max(0, int(os.getenv("EMPTY_RETRY") or "2"))
EMPTY_RETRY_WAIT = float(os.getenv("EMPTY_RETRY_WAIT") or "2.0")


def _s(v):
    return "" if v is None else str(v).strip()


def _fmt_day(s):
    s = _s(s)
    if len(s) == 8 and s.isdigit():
        return "%s年%s月%s日" % (int(s[:4]), int(s[4:6]), int(s[6:8]))
    return s


def _area_cn(s):
    parts = [x.strip() for x in _s(s).split(",") if x.strip()]
    out = []
    for p in parts:
        if p in HN_CITY:
            out.append(HN_CITY[p])
        elif p in PROV_CN:
            out.append(PROV_CN[p])
        elif p and p.isalpha():
            # 未收录省码（如港澳台），保留原码
            out.append(p)
        else:
            out.append(p)
    return "、".join(out)


def _nm_to_fields(nm):
    """把一个 nonModule（具体资费档）映射为中文键值 fields"""
    f = {}
    t1 = str(nm.get("type1") or "1")
    t2 = str(nm.get("type2") or "1")
    f["资费标准"] = (_s(nm.get("fees")) + _s(nm.get("feesUnit"))).strip()
    f["方案编号"] = _s(nm.get("reportNo")) or _s(nm.get("goodsid"))
    f["资费类型"] = TYPE2_CN.get(t2, "套餐")
    f["归属"] = TYPE1_CN.get(t1, "个人资费")
    f["适用范围"] = _s(nm.get("applicablePeople"))
    f["适用地区"] = _area_cn(nm.get("applicableArea"))
    f["销售渠道"] = _s(nm.get("channel"))
    f["上线日期"] = _fmt_day(nm.get("onlineDay"))
    f["下线日期"] = _fmt_day(nm.get("offineDay"))
    f["有效期限"] = _s(nm.get("validPeriod"))
    f["在网要求"] = _s(nm.get("duration"))
    f["退订方式"] = _s(nm.get("unsubscribe"))
    f["违约责任"] = _s(nm.get("responsibility"))
    f["国内通话"] = ("%s分钟" % _s(nm.get("call"))) if _s(nm.get("call")) else ""
    f["国内通用流量"] = _s(nm.get("data")) + _s(nm.get("dataUnit"))
    # 短信（条）：电信/联通/广电同源接口字段名均为 sms，移动沿用同一命名；
    # 个别版本接口用别名，逐个兜底。取不到再从「其他服务内容」正文中补。
    _sms_raw = (_s(nm.get("sms")) or _s(nm.get("SMS")) or _s(nm.get("shortMessage"))
                or _s(nm.get("message")) or _s(nm.get("noteNum")))
    f["短信"] = ("%s条" % _sms_raw) if (_sms_raw and _sms_raw not in ("0", "null")) else ""
    f["定向流量"] = _s(nm.get("orientTraffic")) + _s(nm.get("orientTrafficUnit"))
    f["宽带"] = _s(nm.get("brandwidth"))
    f["移动高清"] = _s(nm.get("iptv"))
    f["权益"] = _s(nm.get("rights"))
    f["超出资费说明"] = _s(nm.get("extraFees"))
    f["其他服务内容"] = _s(nm.get("otherContent"))
    f["其他说明"] = _s(nm.get("others"))   # 官方「其他说明」详情正文（多行），此前遗漏未采集
    # 兜底：接口未直出短信数时，从「其他服务内容」正文里补（如"短信1000条"）
    if not f["短信"]:
        _m = re.search(r"短信\s*(\d+)\s*条", f["其他服务内容"] or "")
        if _m:
            f["短信"] = "%s条" % _m.group(1)
    return f


def _pkcs7_unpad(pt):
    if not pt:
        return pt
    p = pt[-1]
    if 1 <= p <= 16 and pt[-p:] == bytes([p]) * p:
        return pt[:-p]
    return pt


def _encrypt(params: dict) -> str:
    plain = json.dumps(params, separators=(",", ":"), ensure_ascii=False).encode()
    pad_len = 16 - (len(plain) % 16)
    plain = plain + bytes([pad_len]) * pad_len
    cipher = AES.new(AES_KEY, AES.MODE_CBC, AES_IV)
    return cipher.encrypt(plain).hex().upper()


def _decrypt(hexstr: str) -> str:
    raw = bytes.fromhex(hexstr)
    cipher = AES.new(AES_KEY, AES.MODE_CBC, AES_IV)
    return _pkcs7_unpad(cipher.decrypt(raw)).decode("utf-8")


def _build_opener():
    ctx = ssl.create_default_context()
    try:
        ctx.options |= ssl.OP_LEGACY_SERVER_CONNECT
    except AttributeError:
        pass
    try:
        # OpenSSL 3 默认拒绝客户端接受服务端发起的旧版 TLS 重协商，
        # 移动网关部分节点仍会触发 UNSAFE_LEGACY_RENEGOTIATION_DISABLED。
        # SSL_OP_ALLOW_UNSAFE_LEGACY_RENEGOTIATION (0x40000) 未暴露到 Python ssl，
        # 需在 context 上直接置位，否则重试再多次也只会反复握手失败。
        ctx.options |= 0x40000
    except (AttributeError, ValueError):
        pass
    opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=ctx))
    return opener


def _is_conn_error(e) -> bool:
    """链接/握手类瞬时错误（GitHub Actions 出口到移动网关偶发 Errno 101
    Network is unreachable、SSL 握手失败、超时等）：源站并未降级，只是
    runner 侧网络抖动，重试后大概率恢复，应加大重试窗口而非归因降级。"""
    if isinstance(e, (urllib.error.URLError, ssl.SSLError, TimeoutError, OSError)):
        return True
    s = str(e)
    return "Network is unreachable" in s or "Errno 101" in s or "timed out" in s.lower()


def _post(opener, body_hex: str, ua: str = None, url: str = None) -> str:
    """POST 加密请求。单请求 60s 超时。

    ua: 本次请求使用的 UA 指纹（由 _pick_ua() 轮换得到）。
        必须显式传入——此前本函数体内引用了未定义的局部名 ua，
        导致每次请求都抛 NameError，全部分类抓取失败、整轮 0 条。

    链接/握手类瞬时错误（Errno 101 Network is unreachable 等）：指数退避
    2/4/8/16/30s、最多 6 次重试——此类错误代表 runner 侧网络抖动而非源站
    降级，拉长重试防误判，重试后多数当轮即可恢复；
    其他（业务/解密）错误维持 3/6/12s 共 4 次，避免个别分类连续退避拖垮整轮。"""
    last = None
    for i in range(6):
        _check_deadline()
        try:
            req = urllib.request.Request(
                url or API_URL, data=body_hex.encode(), method="POST", headers={
                    "User-Agent": ua or UA,
                    "Referer": PAGE_URL,
                    "Accept": "application/json, text/plain, */*",
                    "Content-Type": "application/json; charset=UTF-8",
                    "X-Requested-With": "XMLHttpRequest",
                })
            with opener.open(req, timeout=_HTTP_TIMEOUT) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace"))
            return _decrypt(data.get("body") or "")
        except Exception as e:  # 含 SSL 握手失败等瞬时错误
            last = e
            conn = _is_conn_error(e)
            max_retry = 6 if conn else 4
            wait_seq = (2, 4, 8, 16, 30) if conn else (3, 6, 12)
            if i < max_retry - 1:
                wait = wait_seq[i] if i < len(wait_seq) else wait_seq[-1]
                print(f"[fetch] 请求失败，{wait}s 后重试({i + 2}/{max_retry}): {e}")
                try:
                    _deadline_sleep(wait)
                except TimeoutError:
                    break
            else:
                break
    raise last


_CATEGORY_CACHE = {}
_CATEGORY_LOCK = threading.Lock()


def _categories(prov_code: str, opener, attr: str = None):
    """读取某省真实分类目录，返回 [(tariffAttr,type1,type2)]。

    官网分类不是固定 10 个：不同省会在 attr=1（全网）/2（本省）
    下挂不同 type1/type2。此前只按 attr=2 抓 10 个固定组合，导致
    除北京外多数省份只有同类站 15%~50% 的数据。
    """
    key = str(prov_code)
    with _CATEGORY_LOCK:
        if key in _CATEGORY_CACHE:
            return _CATEGORY_CACHE[key]
    params = {"province": key, "isPublic": "1", "xk": str(uuid.uuid4())}
    try:
        plain = _post(opener, _encrypt(params), _pick_ua(), TYPE2_URL)
        data = json.loads(plain)
        cats = []
        seen = set()
        skipped_attr = set()
        for it in (data.get("data") or []):
            ta = _s(it.get("tariffAttr"))
            t1 = _s(it.get("type1"))
            t2 = _s(it.get("type2"))
            if not ta or not t1 or not t2:
                continue
            # 动态目录会混入 attr=3 等“目录占位”节点（湖北 3/1/3、3/2/1
            # 实测恒返回 0 条），保留会把空分类误记成抓取不完整。
            # 移动资费只有 attr=1（全网）/2（本省）两套，其余直接跳过。
            if ta not in ("1", "2"):
                skipped_attr.add(ta)
                continue
            combo = (ta, t1, t2)
            if combo in seen:
                continue
            seen.add(combo)
            cats.append(combo)
        if cats:
            cats.sort(key=lambda x: (x[0], x[1], x[2]))
            with _CATEGORY_LOCK:
                _CATEGORY_CACHE[key] = cats
            print("[fetch] 板块 prov=%s 动态分类 %d 个: %s"
                  % (key, len(cats), ",".join("%s/%s/%s" % c for c in cats)))
            if skipped_attr:
                print("[fetch] 板块 prov=%s 已忽略无效 attr: %s"
                      % (key, ",".join(sorted(skipped_attr))))
            return cats
        print("[fetch] 板块 prov=%s 动态分类为空，回退固定组合" % key)
    except Exception as e:
        print("[fetch] 板块 prov=%s 动态分类失败，回退固定组合: %r" % (key, e))

    # 回退：保留旧行为，并补上本省 attr=1，避免接口临时异常时再次漏掉全网资费。
    fallback = [(attr or "2", t1, t2) for t1, t2 in TYPE_COMBOS]
    if (attr or "2") != "1":
        fallback += [("1", t1, t2) for t1, t2 in TYPE_COMBOS]
    fallback = sorted(set(fallback), key=lambda x: (x[0], x[1], x[2]))
    with _CATEGORY_LOCK:
        _CATEGORY_CACHE[key] = fallback
    return fallback


def _fetch_cell(opener, tariff_attr: str, type1: str, type2: str,
                prov_code: str = "731", ua: str = None):
    """拉取一个板块(tariffAttr)下某个分类(type1/type2)的全量资费，返回 [{name, fields}]（按 name 去重）"""
    params = {
        "cellNum": "99999999999", "province": prov_code, "isPublic": "1",
        "linkScn": "1", "tariffAttr": tariff_attr, "type1": type1, "type2": type2,
        "page": 1, "limit": 10000, "xk": str(uuid.uuid4()),
    }
    plain = _post(opener, _encrypt(params), ua)
    data = json.loads(plain)
    beans = ((data or {}).get("data") or {}).get("beans") or []
    items_by_name = {}

    def _collect(nm):
        name = _s(nm.get("name"))
        if not name:
            return
        mapped = _nm_to_fields(nm)
        # ★ 去重键用方案编号：同名不同编号（如「XX包-20元」「XX包-30元」）是不同资费，
        #   按名称去重会把它们合并成一条，官网能查到的档位在站内就搜不到。
        key = _s(mapped.get("方案编号")) or name
        if key in items_by_name:
            return
        items_by_name[key] = {
            "name": name,
            "fields": {k: (mapped.get(k) or "") for k in FIELD_KEYS},
        }

    for b in beans:
        # 1) 扁平条目
        for nm in (b.get("nonModuleList") or []):
            _collect(nm)
        # 2) 模块内条目：moduleList[].tariffList（此前漏读，导致整批资费从未入库）
        for mod in (b.get("moduleList") or []):
            for nm in (mod.get("tariffList") or []):
                _collect(nm)
    return list(items_by_name.values())


_ua_idx = 0
_ua_lock = threading.Lock()


def _pick_ua():
    """轮换一个真实移动端 UA（每个分类独立指纹池，互不挤占配额）。

    并发抓取时多线程同时调用，故加锁保证每个分类拿到互不相同的 UA，
    否则两个分类共用同一指纹池会互相挤占限流配额。
    """
    global UA, _ua_idx
    with _ua_lock:
        UA = UA_POOL[_ua_idx % len(UA_POOL)]
        _ua_idx += 1
    return UA


def _section_map() -> dict:
    """板块 -> (tariffAttr, prov_code)。quanguo=全网(a1)；其余省份 a2 + prov_code。

    ★ 全网资费按省份返回不同子集（同一个套餐在不同省的「适用地区」不同，例如
      全球通5GA尊享套餐799档 只在 prov=100 的返回里带「适用地区 北京」）。
      此前 quanguo 用 731（湖南）抓，导致拿到的其实是「湖南口径的全网资费」，
      北京用户因此在全网资费里查不到本省在售的 5GA/宽带等套餐。
      改为按 100（北京）抓，全网口径与北京官网页签一致；其余省的全网资费
      交集是 000（全国统一）那批，不影响全国页展示。
    """
    m = {"quanguo": ("1", "100")}
    for sec, (code, _name) in SECTION_INFO.items():
        m.setdefault(sec, ("2", code))
    return m


def _fetch_board(sec: str, attr: str, code: str, opener, rounds: int = None,
                 combos=None) -> tuple:
    """抓取单个板块六大分类并合并（fetch_all / fetch_section 共用）。

    并发度 FETCH_WORKERS：同一板块内并行发起多个分类请求，每个分类用独立 UA 指纹。
    返回 (items, errors, failed_keys, empty_keys)；empty_keys 是请求成功但 0 条的分类，
    它们可能只是真的没业务，不能当成「接口挂了」参与整板块跳过判断。
    """
    merged = {}
    errors = []
    failed_keys = set()
    empty_keys = set()
    lock = threading.Lock()

    combos = list(combos or [(attr, t1, t2) for t1, t2 in TYPE_COMBOS])

    def work(ta, t1, t2):
        key = f"{ta},{t1},{t2}"
        round_sizes = []
        cell_items = {}
        last_err = None
        # 目标轮数：常规 FETCH_ROUNDS；全网资费按省取子集、单轮必漏，单独多抓几轮
        max_rounds = rounds or FETCH_ROUNDS
        # 收敛前至少跑 min_rounds 轮：单轮可能偶然与另一 UA 同子集，
        # 至少两轮无新增才认定该分类已抓全（V39 全量口径）。
        min_rounds = max(2, min(max_rounds, CONVERGE_IDLE + 1))
        idle = 0
        r = 0
        while r < max_rounds:
            ua = _pick_ua()
            before = len(cell_items)
            try:
                items = _fetch_cell(opener, ta, t1, t2, code, ua)
                # 空结果换 UA 重试：源站偶发返回空集，不能当成「该分类没有业务」。
                # 重试用尽仍空才落到 empty_keys（可能与基线比对后按「抓空」处理）。
                for _try in range(EMPTY_RETRY):
                    if items:
                        break
                    print(f"[fetch] 板块 {sec} 分类({t1},{t2}) 返回 0 条，"
                          f"{EMPTY_RETRY_WAIT:g}s 后换 UA 重试({_try + 1}/{EMPTY_RETRY})")
                    _deadline_sleep(EMPTY_RETRY_WAIT)
                    items = _fetch_cell(opener, ta, t1, t2, code, _pick_ua())
                round_sizes.append(len(items))
                for it in items:
                    # 跨分类同编号只留首个；同名但编号不同都要保留
                    cell_items.setdefault(
                        _s((it.get("fields") or {}).get("方案编号")) or it["name"], it)
                last_err = None
            except Exception as e:
                last_err = e
                round_sizes.append(-1)
                if _DEADLINE_AT and time.time() >= _DEADLINE_AT:
                    # 硬截止到达：不再发起新请求，保留本分类已抓到的 cell_items
                    print(f"[fetch] 板块 {sec} 分类({t1},{t2}) 到达整轮硬截止，收口")
                    break
            gained = len(cell_items) - before
            # 收敛判定：本轮没带来新条目就计数，连续 CONVERGE_IDLE 次即停
            if gained > 0:
                idle = 0
            else:
                idle += 1
                if idle >= CONVERGE_IDLE and r + 1 >= min_rounds:
                    break
            r += 1
            if r < max_rounds:
                try:
                    _deadline_sleep(FETCH_INTERVAL)
                except TimeoutError:
                    break
        if not cell_items:
            with lock:
                if last_err is not None:
                    failed_keys.add(key)
                else:
                    empty_keys.add(key)
                err = (f"[attr={ta}/{TYPE1_CN.get(t1, t1)}/{TYPE2_CN.get(t2, t2)}] "
                       f"{last_err or '空结果'}")
                if err not in errors:
                    errors.append(err)
            print(f"[fetch] 板块 {sec} 分类({t1},{t2}) "
                  + ("抓空（重试后仍 0 条），按分类沿用基线"
                     if last_err is None else f"抓取失败: {last_err}"))
            return
        with lock:
            for it in cell_items.values():
                merged.setdefault(
                    _s((it.get("fields") or {}).get("方案编号")) or it["name"], it)
        # 覆盖度自检：多轮条数不一致 => 源站在返回不同的子集
        if len(round_sizes) > 1:
            lo, hi = min(round_sizes), max(round_sizes)
            if lo > 0 and (hi - lo) / hi > ROUND_DIFF_WARN:
                print(f"[fetch][覆盖度] 板块 {sec} 分类({t1},{t2}) "
                      f"各轮条数 {round_sizes} —— 源站返回不一致子集，"
                      f"已取并集 {len(cell_items)} 条（单轮最多 {hi}）")

    workers = min(FETCH_WORKERS, max(1, len(combos)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        # 逐批提交：每批 workers 个分类并发，批间留 FETCH_INTERVAL 降温，
        # 避免一次性 6 并发被源站判定为异常流量。
        for i in range(0, len(combos), workers):
            if _DEADLINE_AT and time.time() >= _DEADLINE_AT:
                print(f"[fetch] 板块 {sec} 到达整轮硬截止，跳过剩余 {len(combos) - i} 个分类")
                break
            batch = combos[i:i + workers]
            list(ex.map(lambda c: work(*c), batch))
            if i + workers < len(combos):
                try:
                    _deadline_sleep(FETCH_INTERVAL)
                except TimeoutError:
                    break

    return list(merged.values()), errors, failed_keys, empty_keys


def _pack(sec: str, items: list, errors: list, failed_keys=None, empty_keys=None,
          categories_total=None) -> dict:
    """打包单板块抓取结果。

    failed_categories：请求抛异常的分类（接口挂了）。
    empty_categories ：请求成功但返回 0 条的分类（可能真没业务，也可能被限流）。
    下游用它们区分「源站这批业务真没了」和「这个接口本轮没返回」：前者可以
    整板块跳过等下一轮，后者只能按分类沿用基线，不能把整块判成没数据。
    """
    return {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "section": sec,
        "items": items,
        "error": ("；".join(errors)) if errors else None,
        "failed_categories": sorted(failed_keys or []),
        "empty_categories": sorted(empty_keys or []),
        "categories_total": categories_total if categories_total is not None else len(TYPE_COMBOS),
    }


def fetch_section(sec: str, prov_code: str = "731") -> dict:
    """抓取单个板块(section)的全量资费。供初始化收录/单省刷新调用。"""
    if sec == "quanguo":
        attr, code = "1", "100"
    else:
        attr, code = "2", prov_code
    opener = _build_opener()
    combos = _categories(code, opener, attr)
    if sec == "quanguo":
        combos = [c for c in combos if c[0] == "1"]
    _rounds = QW_ROUNDS if sec == "quanguo" else None
    items, errors, failed, empty = _fetch_board(sec, attr, code, opener, _rounds, combos)
    return _pack(sec, items, errors, failed, empty, len(combos))


def fetch_section_with_retry(sec: str, prov_code: str = "731", attempts: int = 3) -> dict:
    """单省抓取失败自动重试，最多 attempts 次；返回最后一次结果。"""
    best = None
    for attempt in range(1, attempts + 1):
        d = fetch_section(sec, prov_code)
        failed = d.get("failed_categories") or []
        items = d.get("items") or []
        if items and not failed:
            return d
        # 保留条数最多的那次，避免重试反而更差
        if best is None or len(items) > len(best.get("items") or []):
            best = d
        print(f"[fetch] 板块 {sec} 第 {attempt} 次不完整"
              f"（{len(items)} 条，失败分类 {len(failed)}），重试")
        if _DEADLINE_AT and time.time() > _DEADLINE_AT:
            break
        if attempt < attempts:
            try:
                _deadline_sleep(3.0 * attempt)
            except TimeoutError:
                break
    # 硬截止到达且一次都没抓到时，绝不再发起一次完整 fetch_section
    return best or _pack(sec, [], ["整轮硬截止收口，本板块未抓完"], [],
                         categories_total=len(TYPE_COMBOS))


def fetch_all() -> dict:
    """返回 {section: {"timestamp", "section", "items", "error"}}。

    每个板块聚合六大类：type1(个人/政企) × type2(套餐/加装包/营销活动) 全量资费。
    抓取策略：
      - 每轮轮换 UA 指纹开启新配额池（源站按 IP+UA 池隔离限流）；
      - 分类并发抓取（FETCH_WORKERS，默认 3），把单轮从 ~25min sleep 压到分钟级；
      - 不做条数阈值拦截：抓到多少就交多少，失败分类只记 error 不丢已抓到的数据。
    """
    global _DEADLINE_AT
    SECTIONS_MAP = _section_map()
    # __V29_REAL_PROGRESS：每真实完成一个板块上报一次，不使用时间估算
    rep = ProgressReporter("mobile", len(SECTIONS_MAP))
    _DEADLINE_AT = (time.time() + _FETCH_DEADLINE_SECONDS) if _FETCH_DEADLINE_SECONDS > 0 else 0.0
    if _DEADLINE_AT:
        print("[fetch] 整轮硬截止：%d 分钟" % int(_FETCH_DEADLINE_SECONDS / 60))
    result = {}
    fallback_cats = ["1," + k for k in [f"{a},{b}" for a, b in TYPE_COMBOS]]
    fallback_cats += ["2," + k for k in [f"{a},{b}" for a, b in TYPE_COMBOS]]

    def one(sec):
        attr, code = SECTIONS_MAP.get(sec, ("1", "731"))
        return sec, fetch_section_with_retry(sec, code)

    if PROVINCE_WORKERS <= 1:
        try:
            for sec in SECTIONS:
                attr, code = SECTIONS_MAP.get(sec, ("1", "731"))
                combos = _categories(code, _build_opener(), attr)
                if sec == "quanguo":
                    combos = [c for c in combos if c[0] == "1"]
                _rounds = QW_ROUNDS if sec == "quanguo" else None
                result[sec] = fetch_section_with_retry(sec, code)
                rep.advance(sec)
                print(f"[fetch] 板块 {sec} 抓取 {len(result[sec].get('items') or [])} 条")
                if sec != SECTIONS[-1]:
                    time.sleep(SECTION_INTERVAL)
        except Exception as e:
            print(f"[fetch] 抓取整体失败: {e}")
            for sec in SECTIONS:
                result[sec] = _pack(sec, [], [str(e)], fallback_cats,
                                    categories_total=len(fallback_cats))
        rep.finish()
        _DEADLINE_AT = 0.0
        return result

    # 31 省 + 全网按「小段并行」：每批 PROVINCE_WORKERS 个板块并发，批间顺序推进，
    # 每省内部仍是 FETCH_WORKERS 个分类并发。与联通站同一范式：不再一次性把
    # 32 个 future 全提交后靠 as_completed 等待（硬截止时运行中的 future 无法取消，
    # shutdown(wait=False) 会留下残留线程），改为 ex.map 有序汇总、批次间降温。
    print(f"[fetch] 小段并行：批次大小={PROVINCE_WORKERS}，分类并发度={FETCH_WORKERS}")
    batches = chunk_scopes(SECTIONS, PROVINCE_WORKERS)
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=PROVINCE_WORKERS)
    try:
        for bi, batch in enumerate(batches, 1):
            if _DEADLINE_AT and time.time() >= _DEADLINE_AT:
                print(f"[fetch] 整轮硬截止收口：跳过剩余 {len(batches) - bi + 1} 批")
                break
            print(f"[fetch] [小段] 并行批次 {bi}/{len(batches)}: {','.join(batch)}")
            # ex.map 按输入顺序返回结果，汇总在主线程完成，无竞态
            for s, d in ex.map(one, batch):
                result[s] = d
                rep.advance(s)
                print(f"[fetch] 板块 {s} 抓取 {len(d.get('items') or [])} 条")
            if bi < len(batches):
                try:
                    _deadline_sleep(SECTION_INTERVAL)
                except TimeoutError:
                    break
    finally:
        ex.shutdown(wait=True, cancel_futures=False)
        rep.finish()
    for sec in SECTIONS:
        if sec not in result:
            result[sec] = _pack(sec, [], ["整轮硬截止收口，本板块未抓完"],
                                fallback_cats, categories_total=len(fallback_cats))
    # 保持 deadline 为「已到期」而非清零：残留逻辑与下游定点重抓不会再发起
    # 新的网络请求，进程在数秒内收尾，把时间留给构建与提交步骤。
    return result


if __name__ == "__main__":
    r = fetch_all()
    for sec, d in r.items():
        print(sec, len(d.get("items") or []))
