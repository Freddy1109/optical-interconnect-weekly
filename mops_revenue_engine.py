#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
台灣光通訊代表廠官方 MOPS 最新月營收實績引擎 (TWSE / TPEx OpenAPI)
==================================================================
透過臺灣證券交易所（TWSE）與櫃買中心（TPEx）官方免費開放資料 API：
- 上市：https://openapi.twse.com.tw/v1/opendata/t187ap05_L
- 上櫃：https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O
自動抓取台灣 24 家核心光通訊與跨界光電代表廠商最新一期官方月營收（億元）、
MoM%、YoY%、累計營收 YoY% 與官方備註，雙向快取至 Upstash Redis 與本機 JSON（24 小時 TTL），
供手機 24H 雲端研究報告直接帶入真實財報實績，杜絕 AI 幻覺數字。
"""

import concurrent.futures
import datetime
import json
import os
import ssl
import sys
import urllib.request
from typing import Any, Dict, List, Optional

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from cloud_store import (
    REDIS_KEY_MOPS,
    load_store,
    now_str,
    now_taipei,
    save_store,
)

SSL_CTX = ssl._create_unverified_context()
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/json, */*;q=0.8",
}

TWSE_REV_URL = "https://openapi.twse.com.tw/v1/opendata/t187ap05_L"
TPEX_REV_URL = "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O"

# 台灣光通訊六大環節核心追蹤清單（上市 + 上櫃）
OPTICAL_TW_WATCHLIST: Dict[str, Dict[str, str]] = {
    # 主動元件（雷射 / 磊晶 / 光源）
    "3081": {"name": "聯亞", "cat": "active", "cat_name": "主動元件", "role": "InP 矽光雷射磊晶片核心廠"},
    "3234": {"name": "光環", "cat": "active", "cat_name": "主動元件", "role": "CW Laser / VCSEL / PCSEL 光源廠"},
    "2455": {"name": "全新", "cat": "active", "cat_name": "主動元件", "role": "InP / GaAs 光電子磊晶片供應商"},
    "4991": {"name": "環宇-KY", "cat": "active", "cat_name": "主動元件", "role": "高速 PD / 光電化合物代工"},
    "4979": {"name": "華星光", "cat": "active", "cat_name": "主動元件", "role": "CW Laser 封裝與 800G 光引擎代工"},
    # 被動元件（FAU / V-Groove / 光纖連接）
    "6442": {"name": "光聖", "cat": "passive", "cat_name": "被動元件", "role": "美系 CSP 高芯數光被動纜線與連接器主力"},
    "3363": {"name": "上詮", "cat": "passive", "cat_name": "被動元件", "role": "台積電 CPO 聯盟 ReLFACon FAU 夥伴"},
    "3163": {"name": "波若威", "cat": "passive", "cat_name": "被動元件", "role": "FAU / 光分歧器與 CPO 光學套件"},
    "4903": {"name": "聯光通", "cat": "passive", "cat_name": "被動元件", "role": "客製化 FAU（工研院合作）與光纖元件"},
    "3362": {"name": "先進光", "cat": "passive", "cat_name": "被動元件", "role": "高精度光學件與 V-Groove 切入"},
    # 光引擎與光模組 / 系統封裝
    "2330": {"name": "台積電", "cat": "module", "cat_name": "光引擎與光模組", "role": "COUPE 矽光製程與 CoWoS-CPO 核心"},
    "3450": {"name": "聯鈞", "cat": "module", "cat_name": "光引擎與光模組", "role": "AOC / 光收發器封裝與雷射代工主力"},
    "4977": {"name": "眾達-KY", "cat": "module", "cat_name": "光引擎與光模組", "role": "博通光模組與外置光源模組合作廠"},
    "6451": {"name": "訊芯-KY", "cat": "module", "cat_name": "光引擎與光模組", "role": "高速光收發 SiP 與 CPO 封裝佈局"},
    "2345": {"name": "智邦", "cat": "module", "cat_name": "光引擎與光模組", "role": "800G/1.6T AI 交換器與 CPO 系統整合"},
    "3711": {"name": "日月光投控", "cat": "module", "cat_name": "光引擎與光模組", "role": "VIPack 先進封裝與矽光異質整合"},
    # 製造與檢測
    "6223": {"name": "旺矽", "cat": "testing", "cat_name": "製造與檢測", "role": "矽光子晶圓測試探針卡與光電探針系統"},
    "7728": {"name": "光焱科技", "cat": "testing", "cat_name": "製造與檢測", "role": "矽光晶粒級（Die-Level）光電測試光源"},
    "3587": {"name": "閎康", "cat": "testing", "cat_name": "製造與檢測", "role": "材料分析與 200G/lane 光電測試平台"},
    "6515": {"name": "穎崴", "cat": "testing", "cat_name": "製造與檢測", "role": "CPO 光電共測插座與高頻測試介面"},
    "2360": {"name": "致茂", "cat": "testing", "cat_name": "製造與檢測", "role": "SLT 測試與光子量測設備"},
    "6706": {"name": "惠特", "cat": "testing", "cat_name": "製造與檢測", "role": "雷射點測分選與矽光子點測設備"},
    # 跨界光通訊／光學封裝
    "3481": {"name": "群創", "cat": "end_customer", "cat_name": "終端客戶", "role": "面板級封裝（FOPLP）跨界光通訊話題"},
    "2409": {"name": "友達", "cat": "end_customer", "cat_name": "終端客戶", "role": "面板光電製程跨界光互連佈局"},
}


def _to_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    s = str(val).replace(",", "").replace("%", "").strip()
    if not s or s in ("-", "N/A", "null", "None"):
        return None
    try:
        return float(s)
    except Exception:
        return None


def _roc_ym_to_ad(ym: str) -> str:
    """民國年月（如 11511 或 115/11）轉西元年月（2026-11）"""
    digits = "".join(ch for ch in str(ym or "") if ch.isdigit())
    if len(digits) == 5:
        y = int(digits[:3]) + 1911
        m = int(digits[3:5])
        return f"{y}-{m:02d}"
    if len(digits) == 6 and digits.startswith("20"):
        return f"{digits[:4]}-{digits[4:6]}"
    return str(ym or "").strip()


def _fetch_one_exchange(url: str, market: str, timeout: int = 8) -> List[Dict[str, Any]]:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
        rows = json.loads(resp.read().decode("utf-8", errors="replace"))
    if not isinstance(rows, list):
        return []
    out: List[Dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        code = str(row.get("公司代號") or "").strip()
        if code not in OPTICAL_TW_WATCHLIST:
            continue
        meta = OPTICAL_TW_WATCHLIST[code]
        rev_k = _to_float(row.get("營業收入-當月營收"))
        cum_k = _to_float(row.get("累計營業收入-當月累計營收"))
        mom = _to_float(row.get("營業收入-上月比較增減(%)"))
        yoy = _to_float(row.get("營業收入-去年同月增減(%)"))
        cum_yoy = _to_float(row.get("累計營業收入-前期比較增減(%)"))
        ym = _roc_ym_to_ad(str(row.get("資料年月") or ""))
        note = str(row.get("備註") or "").strip()
        if note in ("-", "無"):
            note = ""
        out.append({
            "code": code,
            "ticker": f"{code}.TW" if market == "TWSE" else f"{code}.TWO",
            "market": market,
            "name": meta["name"],
            "official_name": str(row.get("公司名稱") or meta["name"]).strip(),
            "cat": meta["cat"],
            "cat_name": meta["cat_name"],
            "role": meta["role"],
            "ym": ym,
            "rev_ntd_billion": round(rev_k / 100000.0, 2) if rev_k is not None else None,  # 千元 / 100,000 = 億元
            "cum_rev_ntd_billion": round(cum_k / 100000.0, 2) if cum_k is not None else None,
            "mom_pct": round(mom, 2) if mom is not None else None,
            "yoy_pct": round(yoy, 2) if yoy is not None else None,
            "cum_yoy_pct": round(cum_yoy, 2) if cum_yoy is not None else None,
            "note": note[:140],
        })
    return out


def refresh_mops_optical_revenues(timeout: int = 8) -> Dict[str, Any]:
    """即時抓取 TWSE + TPEx 官方最新光通訊月營收並持久化至本機與 Redis"""
    items: List[Dict[str, Any]] = []
    errors: List[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        f_twse = ex.submit(_fetch_one_exchange, TWSE_REV_URL, "TWSE", timeout)
        f_tpex = ex.submit(_fetch_one_exchange, TPEX_REV_URL, "TPEx", timeout)
        for label, fut in (("TWSE", f_twse), ("TPEx", f_tpex)):
            try:
                items.extend(fut.result() or [])
            except Exception as e:
                errors.append(f"{label}: {type(e).__name__}")

    if not items:
        return {"ok": False, "updated_at": now_str(), "items": [], "errors": errors}

    # 依關注順序排序
    order_idx = {code: i for i, code in enumerate(OPTICAL_TW_WATCHLIST.keys())}
    items.sort(key=lambda x: order_idx.get(x["code"], 999))
    yms = sorted({it["ym"] for it in items if it.get("ym")}, reverse=True)
    payload = {
        "ok": True,
        "updated_at": now_str(),
        "latest_ym": yms[0] if yms else "",
        "count": len(items),
        "sources": [
            {"title": "臺灣證券交易所 TWSE OpenAPI 上市公司每月營業收入彙總表 (t187ap05_L)", "uri": TWSE_REV_URL},
            {"title": "證券櫃檯買賣中心 TPEx OpenAPI 上櫃公司每月營業收入彙總表 (mopsfin_t187ap05_O)", "uri": TPEX_REV_URL},
        ],
        "items": items,
        "errors": errors,
    }
    save_store("mops_optical_rev.json", REDIS_KEY_MOPS, payload)
    return payload


def get_cached_mops_revenues(max_age_hours: int = 24, timeout: int = 7) -> Dict[str, Any]:
    """優先讀取 24 小時內快取（0.1 秒命中），過期或無快取時才即時抓取官方 MOPS API"""
    cached = load_store("mops_optical_rev.json", REDIS_KEY_MOPS, default=None)
    if isinstance(cached, dict) and cached.get("items"):
        upd = str(cached.get("updated_at") or "")
        try:
            dt = datetime.datetime.strptime(upd, "%Y-%m-%d %H:%M:%S").replace(tzinfo=now_taipei().tzinfo)
            age_h = (now_taipei() - dt).total_seconds() / 3600.0
            if age_h <= max_age_hours:
                return cached
        except Exception:
            return cached
    fresh = refresh_mops_optical_revenues(timeout=timeout)
    if fresh.get("items"):
        return fresh
    return cached if isinstance(cached, dict) else {"ok": False, "items": []}


def select_relevant_mops_rows(
    mops_doc: Dict[str, Any],
    haystack: str,
    active_cats: List[str],
    limit: int = 10,
) -> List[Dict[str, Any]]:
    """依研究新聞點名之公司與受影響類別，精選最相關的 6~10 家官方 MOPS 月營收實績"""
    all_rows = list((mops_doc or {}).get("items") or [])
    if not all_rows:
        return []
    low = (haystack or "").lower()
    cat_set = set(active_cats or [])

    scored = []
    for r in all_rows:
        sc = 0
        if r["name"].lower() in low or r["code"] in low:
            sc += 10  # 新聞直接提及
        if r["cat"] in cat_set:
            sc += 3
        # 核心指標龍頭基礎權重（確保即使新聞沒點名台廠，也能給出代表性實績驗證）
        if r["code"] in ("3081", "4979", "6442", "3363", "3163", "6223", "7728", "3587", "2330", "3450"):
            sc += 2
        scored.append((sc, r))
    scored.sort(key=lambda x: (x[0], x[1].get("yoy_pct") or -999), reverse=True)
    return [r for _, r in scored[:limit]]


if __name__ == "__main__":
    res = refresh_mops_optical_revenues()
    print(f"[{res.get('updated_at')}] MOPS optical count={res.get('count', 0)} ym={res.get('latest_ym')} errs={res.get('errors')}")
    for r in (res.get("items") or [])[:8]:
        print(f"  {r['code']} {r['name']}: {r['ym']} 營收={r['rev_ntd_billion']}億 MoM={r['mom_pct']}% YoY={r['yoy_pct']}%")
