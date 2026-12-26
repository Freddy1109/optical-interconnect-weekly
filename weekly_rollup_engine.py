#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
光通訊產業每週一 08:00 週報彙整引擎 (Optical Interconnect Weekly Rollup Engine)
================================================================================
功能：
1. 每週一 08:00（台北時間）自動彙整「上週一至上週日」完整 7 日蒐集之光通訊新聞，
   產出與參考圖完全一致的《Optical Interconnect Weekly | Executive Summary》結構：
   - 左側六大類別（終端客戶 / 主動元件 / 被動元件 / 光引擎與光模組 / 製造與檢測 / 市場與技術）
   - 右側四大維度《本週產業觀察》（需求面 / 產品面 / 製造面 / 供應鏈）
2. 具備「漏跑自動補齊機制（Self-Healing Catch-Up）」：無論週一 08:00 GitHub Actions
   或任一次手動／定時更新觸發，只要偵測到「上週（Mon–Sun）」尚未封存，便立即自動補建封存，
   絕不漏期！
3. 同步產出「本週累積預覽（進行中）」供週二至週日即時追蹤本週已蒐集之重點，
   並保留完整歷史週報清單（`data/weekly_archive.json`）自由切換回顧。
"""

import datetime
import json
import os
import re
import ssl
import sys
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from cloud_store import (
    REDIS_KEY_ARCHIVE,
    REDIS_KEY_DAILY,
    TZ_TAIPEI,
    load_store,
    now_str,
    now_taipei,
    save_store,
)
from optical_taxonomy import CATEGORIES, CATEGORY_MAP, CATEGORY_ORDER

SSL_CTX = ssl._create_unverified_context()


def week_bounds_for_date(d: datetime.date) -> Tuple[datetime.date, datetime.date, str]:
    """回傳該日期所屬週的 (週一, 週日, ISO週別代碼 YYYY-Www)"""
    monday = d - datetime.timedelta(days=d.weekday())
    sunday = monday + datetime.timedelta(days=6)
    iso_year, iso_week, _ = monday.isocalendar()
    return monday, sunday, f"{iso_year}-W{iso_week:02d}"


def last_week_bounds(ref_date: Optional[datetime.date] = None) -> Tuple[datetime.date, datetime.date, str]:
    ref = ref_date or now_taipei().date()
    this_mon, _, _ = week_bounds_for_date(ref)
    prev_mon = this_mon - datetime.timedelta(days=7)
    return week_bounds_for_date(prev_mon)


def format_date_range(start_d: datetime.date, end_d: datetime.date) -> str:
    if start_d.year == end_d.year:
        return f"{start_d.strftime('%Y/%m/%d')} – {end_d.strftime('%m/%d')}"
    return f"{start_d.strftime('%Y/%m/%d')} – {end_d.strftime('%Y/%m/%d')}"


SUBSTANCE_WORDS = [
    "訂單", "擴產", "試產", "量產", "送樣", "合作", "出貨", "建置", "推出", "預估",
    "布局", "佈局", "開發", "測試平台", "收購", "投資", "供應鏈", "交付", "認證",
    "產能", "平台", "技術", "方案", "市場規模", "需求", "出口管制", "矽光子聯盟",
    "production", "partnership", "launch", "forecast", "order", "wafer", "mass production",
    "briefing", "market", "supply chain", "expand", "capacity", "sample", "cpo", "npo",
]
CLICKBAIT_WORDS = [
    "這檔", "漲停", "跌停", "血流成河", "腰斬", "要撿嗎", "飆破", "噴", "摔", "暴跌",
    "連3漲", "連3跌", "連4跌", "比一比", "誰最香", "賺翻", "慘遭", "殺聲隆隆", "概念股",
]


def _score_weekly_item(item: Dict[str, Any]) -> float:
    title_low = f"{item.get('title', '')} {item.get('bullet', '')}".lower()
    sc = float(item.get("relevance") or 1)
    if item.get("lang") == "zh-TW":
        sc += 3.5
    elif item.get("lang") == "zh-CN":
        sc += 2.0
    if item.get("ai_polished"):
        sc += 2.0
    sc += min(3, len(item.get("entities") or [])) * 1.2
    sc += min(3, len(item.get("metrics") or [])) * 1.6
    sc += min(3, len(item.get("tech_tags") or [])) * 1.0
    # 產業實質進展加權（訂單、擴產、試產、量產、合作、市調預估等）
    sc += sum(2.2 for w in SUBSTANCE_WORDS if w in title_low)
    # 降權純股價漲跌口水／盤面短線標題，讓 Executive Summary 聚焦產業基本面
    sc -= sum(6.5 for w in CLICKBAIT_WORDS if w in title_low)
    return sc


def _build_rule_observations(
    by_category: Dict[str, List[Dict[str, Any]]],
    all_items: List[Dict[str, Any]],
) -> List[Dict[str, str]]:
    """依據該週真實蒐集之新聞、技術標籤與實體動態，自動合成四大維度《本週產業觀察》"""
    def _top_names(cat_ids: List[str], limit: int = 3) -> List[str]:
        freq: Dict[str, int] = {}
        for cid in cat_ids:
            for it in by_category.get(cid) or []:
                for e in (it.get("entities") or []):
                    freq[e] = freq.get(e, 0) + 1
        return [k for k, _ in sorted(freq.items(), key=lambda x: x[1], reverse=True)[:limit]]

    def _top_tags(cat_ids: List[str], limit: int = 4) -> List[str]:
        freq: Dict[str, int] = {}
        for cid in cat_ids:
            for it in by_category.get(cid) or []:
                for t in (it.get("tech_tags") or []):
                    freq[t] = freq.get(t, 0) + 1
        return [k for k, _ in sorted(freq.items(), key=lambda x: x[1], reverse=True)[:limit]]

    demand_ents = _top_names(["end_customer", "active", "market"], 3)
    demand_cnt = len(by_category.get("end_customer") or []) + len(by_category.get("active") or [])
    demand_text = (
        f"本週追蹤 {demand_cnt} 則終端與光源動態"
        + (f"（焦點：{'、'.join(demand_ents)}）" if demand_ents else "")
        + "，CSP 持續擴大 AI 資料中心資本支出並向上游高功率雷射與關鍵光電元件延伸綁定，以確保長期供應穩定性。"
    )

    prod_tags = _top_tags(["module", "passive", "active"], 4)
    prod_ents = _top_names(["module", "passive"], 3)
    prod_text = (
        f"產品演進聚焦 {' / '.join(prod_tags) if prod_tags else '1.6T / 3.2T / CPO / NPO'}"
        + (f"（指標廠：{'、'.join(prod_ents)}）" if prod_ents else "")
        + "，高功率光源、多通道 FAU 及 PIC / EIC 異質整合正逐步成為高速光互連核心門檻。"
    )

    mfg_ents = _top_names(["testing", "module"], 3)
    mfg_cnt = len(by_category.get("testing") or [])
    mfg_text = (
        f"隨 OE 與高速模組規模擴大（本週 {mfg_cnt} 則製造檢測進展"
        + (f"，含 {'、'.join(mfg_ents)}" if mfg_ents else "")
        + "），高效率光耦合、自動化組裝、200G/lane 高速量測與封裝前 Die-Level 光電測試成為良率勝負關鍵。"
    )

    sc_ents = _top_names(["market", "passive", "active"], 3)
    sc_cnt = len(by_category.get("market") or [])
    sc_text = (
        f"結合本週 {sc_cnt} 則市場與供應鏈動態"
        + (f"（{'、'.join(sc_ents)}）" if sc_ents else "")
        + "，美中科技管制與 CSP 去中化採購趨勢持續推進非中供應鏈多元化，台灣光學零組件、磊晶、封裝與檢測業者迎來結構性切入契機。"
    )

    return [
        {"id": "demand", "label": "需求面", "headline": "高速光互連需求持續擴大", "body": demand_text, "icon": "trend"},
        {"id": "product", "label": "產品面", "headline": "NPO / CPO 朝高速率發展", "body": prod_text, "icon": "layers"},
        {"id": "manufacturing", "label": "製造面", "headline": "量產效率與良率控制更關鍵", "body": mfg_text, "icon": "factory"},
        {"id": "supply_chain", "label": "供應鏈", "headline": "非中供應鏈帶來新機會", "body": sc_text, "icon": "globe"},
    ]


def _gemini_synthesize_observations(
    date_range: str,
    sections: List[Dict[str, Any]],
) -> Optional[List[Dict[str, str]]]:
    """若環境變數設有 GEMINI_API_KEY，依該週六大類別重點生成高精準度的《本週產業觀察》四維度洞察"""
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key:
        return None
    digest = [
        {"category": s["name"], "bullets": [b["bullet"] for b in s["highlights"][:4]]}
        for s in sections
    ]
    prompt = (
        f"你是資深光通訊產業分析師。以下是 {date_range} 期間蒐集整理的六大類別光通訊新聞重點：\n"
        f"{json.dumps(digest, ensure_ascii=False)}\n\n"
        "請產出《本週產業觀察》四個維度的繁體中文專業觀察，風格精煉如高階管理層 Executive Summary：\n"
        "1. id='demand', label='需求面'\n"
        "2. id='product', label='產品面'\n"
        "3. id='manufacturing', label='製造面'\n"
        "4. id='supply_chain', label='供應鏈'\n"
        "每個維度包含：headline（8~14字精煉副標）與 body（40~75字深度產業觀察，緊扣上述新聞事實，不得捏造未出現數據）。\n"
        "請只輸出純 JSON 陣列：[{\"id\":..., \"label\":..., \"headline\":..., \"body\":...}, ...]"
    )
    body = json.dumps({
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.25, "responseMimeType": "application/json"},
    }).encode("utf-8")
    for model_name in ("gemini-flash-latest", "gemini-3-flash-preview", "gemini-3.1-flash-lite"):
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={urllib.parse.quote(api_key)}"
        try:
            req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=18, context=SSL_CTX) as resp:
                res = json.loads(resp.read().decode("utf-8"))
            text = res["candidates"][0]["content"]["parts"][0]["text"]
            text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip())
            arr = json.loads(text)
            icon_map = {"demand": "trend", "product": "layers", "manufacturing": "factory", "supply_chain": "globe"}
            if isinstance(arr, list) and len(arr) == 4:
                out = []
                for row in arr:
                    rid = str(row.get("id") or "")
                    out.append({
                        "id": rid,
                        "label": str(row.get("label") or ""),
                        "headline": str(row.get("headline") or ""),
                        "body": str(row.get("body") or ""),
                        "icon": icon_map.get(rid, "trend"),
                    })
                return out
        except Exception:
            continue
    return None


def build_weekly_issue(
    all_daily_items: List[Dict[str, Any]],
    start_d: datetime.date,
    end_d: datetime.date,
    week_id: str,
    status: str = "finalized",
    fallback_recent_if_empty: bool = False,
    use_ai_obs: bool = True,
    reuse_observations: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """針對指定週期 (start_d ~ end_d) 彙整出 Executive Summary 週報物件"""
    s_str = start_d.strftime("%Y-%m-%d")
    e_str = end_d.strftime("%Y-%m-%d")

    window_items = [
        it for it in all_daily_items
        if s_str <= (it.get("published_date") or "") <= e_str
    ]

    # 若為首次建站或該週新聞極少，允許帶入最近 7 天新聞作為初始化基準並誠實標示
    used_fallback = False
    if fallback_recent_if_empty and len(window_items) < 6 and all_daily_items:
        recent_cut = (end_d - datetime.timedelta(days=10)).strftime("%Y-%m-%d")
        window_items = [it for it in all_daily_items if (it.get("published_date") or "") >= recent_cut] or all_daily_items[:45]
        used_fallback = True

    by_cat: Dict[str, List[Dict[str, Any]]] = {cid: [] for cid in CATEGORY_ORDER}
    for it in window_items:
        cid = it.get("category") if it.get("category") in CATEGORY_MAP else "module"
        by_cat[cid].append(it)

    sections: List[Dict[str, Any]] = []
    for cat in CATEGORIES:
        cid = cat["id"]
        c_items = sorted(by_cat[cid], key=_score_weekly_item, reverse=True)
        # 每個類別精選 2~3 則最重要重點放在 Executive Summary 主卡片，完整新聞皆可展開
        highlights = c_items[:3]
        sections.append({
            "id": cid,
            "name": cat["name"],
            "subtitle": cat["subtitle"],
            "icon": cat["icon"],
            "total_count": len(c_items),
            "highlights": highlights,
            "all_items": c_items[:20],
        })

    date_range = format_date_range(start_d, end_d)
    ai_obs = _gemini_synthesize_observations(date_range, sections) if use_ai_obs else None
    if ai_obs:
        observations = ai_obs
        obs_engine = "gemini"
    elif reuse_observations and len(reuse_observations) == 4:
        observations = reuse_observations
        obs_engine = "gemini-cached"
    else:
        observations = _build_rule_observations(by_cat, window_items)
        obs_engine = "rule-synthesizer"

    return {
        "week_id": week_id,
        "title": "Optical Interconnect Weekly | Executive Summary",
        "zh_title": "光通訊產業週報",
        "date_range": date_range,
        "start_date": s_str,
        "end_date": e_str,
        "status": status,  # "finalized"（每週一 08:00 正式彙整） or "in_progress"（本週即時累積中）
        "used_fallback_window": used_fallback,
        "generated_at": now_str(),
        "total_news_count": len(window_items),
        "sections": sections,
        "observations": observations,
        "observation_engine": obs_engine,
    }


def sync_weekly_archive(
    force_finalize_last_week: bool = False,
    daily_items: Optional[List[Dict[str, Any]]] = None,
    use_ai_obs: bool = True,
) -> Dict[str, Any]:
    """
    更新每週一彙整週報檔案庫：
    1. 檢查「上週（Mon–Sun）」是否已正式封存；若是週一（或 force_finalize_last_week=True，或上週尚未封存且已過週日），自動產出並封存！
    2. 永遠同步更新「本週即時累積預覽（in_progress）」，讓使用者在週二～週日也能隨時預覽本週 Executive Summary 格局。
    """
    if daily_items is None:
        daily_doc = load_store("daily_news.json", REDIS_KEY_DAILY, default={"items": []})
        daily_items = list(daily_doc.get("items") or [])

    archive_doc = load_store("weekly_archive.json", REDIS_KEY_ARCHIVE, default={"issues": []})
    issues_by_id: Dict[str, Dict[str, Any]] = {
        iss["week_id"]: iss
        for iss in (archive_doc.get("issues") or [])
        if isinstance(iss, dict) and iss.get("week_id")
    }

    today = now_taipei().date()
    prev_mon, prev_sun, prev_wid = last_week_bounds(today)
    curr_mon, curr_sun, curr_wid = week_bounds_for_date(today)

    # 1. 檢查上週是否需要正式彙整封存（每週一 08:00 或漏跑補齊或手動要求）
    need_last_week = (
        force_finalize_last_week
        or (prev_wid not in issues_by_id)
        or (today.weekday() == 0 and issues_by_id.get(prev_wid, {}).get("status") != "finalized")
    )
    if need_last_week:
        # 檢查上週是否有足夠新聞；若剛建站尚無上週資料，先看看上週實際有幾筆
        prev_window_cnt = sum(
            1 for it in daily_items
            if prev_mon.strftime("%Y-%m-%d") <= (it.get("published_date") or "") <= prev_sun.strftime("%Y-%m-%d")
        )
        if prev_window_cnt > 0 or force_finalize_last_week or not issues_by_id:
            prev_issue = build_weekly_issue(
                daily_items,
                prev_mon,
                prev_sun,
                prev_wid,
                status="finalized",
                fallback_recent_if_empty=(prev_window_cnt == 0),
            )
            issues_by_id[prev_wid] = prev_issue

    # 2. 即時更新本週進行中預覽（手動快刷時保留既有 AI 四維觀察，避免額外耗時逾時）
    prev_preview = archive_doc.get("current_week_preview") or {}
    reused_obs = prev_preview.get("observations") if prev_preview.get("week_id") == curr_wid else None
    curr_issue = build_weekly_issue(
        daily_items,
        curr_mon,
        curr_sun,
        curr_wid,
        status="in_progress",
        fallback_recent_if_empty=False,
        use_ai_obs=use_ai_obs,
        reuse_observations=reused_obs,
    )

    sorted_issues = sorted(issues_by_id.values(), key=lambda x: x.get("start_date", ""), reverse=True)[:52]

    archive_payload = {
        "ok": True,
        "updated_at": now_str(),
        "schedule_note": "每週一 08:00 (台北時間) 自動彙整上週一至上週日重點",
        "current_week_preview": curr_issue,
        "latest_finalized_week_id": sorted_issues[0]["week_id"] if sorted_issues else None,
        "issues": sorted_issues,
    }
    save_store("weekly_archive.json", REDIS_KEY_ARCHIVE, archive_payload)
    return archive_payload


if __name__ == "__main__":
    force = "--force" in sys.argv
    arch = sync_weekly_archive(force_finalize_last_week=force)
    latest = (arch.get("issues") or [None])[0]
    curr = arch.get("current_week_preview") or {}
    print(
        f"[{arch['updated_at']}] Finalized issues={len(arch.get('issues') or [])} | "
        f"Latest={latest['week_id'] if latest else 'None'} ({latest['date_range'] if latest else ''}, {latest['total_news_count'] if latest else 0} items) | "
        f"Current preview={curr.get('week_id')} ({curr.get('total_news_count')} items)"
    )
