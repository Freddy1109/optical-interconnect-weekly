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


WEEKDAY_ZH = ["一", "二", "三", "四", "五", "六", "日"]


def format_date_range(start_d: datetime.date, end_d: datetime.date) -> str:
    if start_d.year == end_d.year:
        return f"{start_d.strftime('%Y/%m/%d')} – {end_d.strftime('%m/%d')}"
    return f"{start_d.strftime('%Y/%m/%d')} – {end_d.strftime('%Y/%m/%d')}"


def format_single_day(d: datetime.date) -> str:
    return f"{d.strftime('%Y/%m/%d')} ({WEEKDAY_ZH[d.weekday()]})"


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


MAX_SUMMARY_HIGHLIGHTS = 10

NOISE_FILTER_WORDS = [
    "bepicolombo", "spacecraft", "推進器", "太空船", "軌道器", "水星探測",
    "與光通訊產業無關", "與光通訊無關",
]


def _is_valid_summary_item(item: Dict[str, Any]) -> bool:
    hay = f"{item.get('title', '')} {item.get('bullet', '')} {item.get('brief', '')}".lower()
    return not any(w in hay for w in NOISE_FILTER_WORDS)


def _score_weekly_item(item: Dict[str, Any]) -> float:
    title_low = f"{item.get('title', '')} {item.get('bullet', '')}".lower()
    brief_txt = str(item.get("brief") or "")
    sc = float(item.get("relevance") or 1)
    if item.get("lang") == "zh-TW":
        sc += 3.5
    elif item.get("lang") == "zh-CN":
        sc += 2.0
    if item.get("ai_polished"):
        sc += 2.0
    if item.get("brief_ai"):
        sc += 1.0
    # 結合 AI 閱讀價值評級（必看／值得看加權、略過大幅降權）
    if re.search(r"閱讀建議[：:]\s*【?\s*必看|【\s*必看", brief_txt):
        sc += 4.5
    elif re.search(r"閱讀建議[：:]\s*【?\s*值得看|【\s*值得看", brief_txt):
        sc += 2.0
    elif re.search(r"閱讀建議[：:]\s*【?\s*略過|【\s*略過", brief_txt):
        sc -= 6.5
    sc += min(3, len(item.get("entities") or [])) * 1.2
    sc += min(3, len(item.get("metrics") or [])) * 1.6
    sc += min(3, len(item.get("tech_tags") or [])) * 1.0
    # 產業實質進展加權（訂單、擴產、試產、量產、合作、市調預估等）
    sc += sum(2.2 for w in SUBSTANCE_WORDS if w in title_low)
    # 降權純股價漲跌口水／盤面短線標題，讓 Executive Summary 聚焦產業基本面
    sc -= sum(6.5 for w in CLICKBAIT_WORDS if w in title_low)
    return sc


def _select_top_highlights_capped(
    by_cat: Dict[str, List[Dict[str, Any]]],
    max_total: int = MAX_SUMMARY_HIGHLIGHTS,
    max_per_cat: int = 3,
) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, List[Dict[str, Any]]]]:
    """
    跨六大類別精選最重要的新聞，嚴格確保總數不超過 max_total（預設 10 則）：
    1. 先對每個類別依產業重要性評分排序（先過濾非光通訊雜訊）。
    2. 第一輪：每個有新聞的類別各取最重要 1 則（確保六大環節均衡覆蓋，最多佔 6 則）。
    3. 第二輪：將各類別其餘候選新聞合併按評分由高至低補齊，每類上限 max_per_cat（3 則），
       直到全份摘要總數剛好達 max_total（10 則）為止。
    """
    sorted_by_cat: Dict[str, List[Dict[str, Any]]] = {}
    selected: Dict[str, List[Dict[str, Any]]] = {cid: [] for cid in CATEGORY_ORDER}
    used_ids = set()

    for cid in CATEGORY_ORDER:
        valid = [it for it in (by_cat.get(cid) or []) if _is_valid_summary_item(it)]
        valid.sort(key=_score_weekly_item, reverse=True)
        sorted_by_cat[cid] = valid

    # Pass 1: 每個有新聞的類別先保留最強 1 則
    first_round: List[Tuple[float, str, Dict[str, Any]]] = []
    for cid in CATEGORY_ORDER:
        if sorted_by_cat[cid]:
            top_item = sorted_by_cat[cid][0]
            first_round.append((_score_weekly_item(top_item), cid, top_item))
    first_round.sort(key=lambda x: x[0], reverse=True)

    total_picked = 0
    for _, cid, it in first_round:
        if total_picked >= max_total:
            break
        selected[cid].append(it)
        used_ids.add(it.get("id"))
        total_picked += 1

    # Pass 2: 剩餘名額依全場重要性排序補齊至上限 max_total（每類上限 max_per_cat）
    if total_picked < max_total:
        rem_pool: List[Tuple[float, str, Dict[str, Any]]] = []
        for cid in CATEGORY_ORDER:
            for it in sorted_by_cat[cid][1:max_per_cat]:
                if it.get("id") not in used_ids:
                    rem_pool.append((_score_weekly_item(it), cid, it))
        rem_pool.sort(key=lambda x: x[0], reverse=True)
        for _, cid, it in rem_pool:
            if total_picked >= max_total:
                break
            if len(selected[cid]) >= max_per_cat:
                continue
            selected[cid].append(it)
            used_ids.add(it.get("id"))
            total_picked += 1

    # Pass 3: 若總數仍不足 max_total 且有類別新聞較多，放寬單類上限補滿至最多 max_total
    if total_picked < max_total:
        extra_pool: List[Tuple[float, str, Dict[str, Any]]] = []
        for cid in CATEGORY_ORDER:
            for it in sorted_by_cat[cid][max_per_cat:max_total]:
                if it.get("id") not in used_ids:
                    extra_pool.append((_score_weekly_item(it), cid, it))
        extra_pool.sort(key=lambda x: x[0], reverse=True)
        for _, cid, it in extra_pool:
            if total_picked >= max_total:
                break
            selected[cid].append(it)
            used_ids.add(it.get("id"))
            total_picked += 1

    return selected, sorted_by_cat


def _build_rule_observations(
    by_category: Dict[str, List[Dict[str, Any]]],
    all_items: List[Dict[str, Any]],
    period_label: str = "本週",
) -> List[Dict[str, str]]:
    """依據該期間真實蒐集之新聞、技術標籤與實體動態，自動合成四大維度產業觀察"""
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

    if not all_items:
        empty_msg = f"{period_label}暫無新增光通訊產業重點新聞（可能為週末或海外休市期間），可切換日期回顧或檢視每週總結。"
        return [
            {"id": "demand", "label": "需求面", "headline": "暫無新增終端動態", "body": empty_msg, "icon": "trend"},
            {"id": "product", "label": "產品面", "headline": "暫無新增規格進展", "body": empty_msg, "icon": "layers"},
            {"id": "manufacturing", "label": "製造面", "headline": "暫無新增量測動態", "body": empty_msg, "icon": "factory"},
            {"id": "supply_chain", "label": "供應鏈", "headline": "持續追蹤跨市場動向", "body": empty_msg, "icon": "globe"},
        ]

    demand_ents = _top_names(["end_customer", "active", "market"], 3)
    demand_cnt = len(by_category.get("end_customer") or []) + len(by_category.get("active") or [])
    demand_text = (
        f"{period_label}追蹤 {demand_cnt} 則終端與光源動態"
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
        f"隨 OE 與高速模組規模擴大（{period_label} {mfg_cnt} 則製造檢測進展"
        + (f"，含 {'、'.join(mfg_ents)}" if mfg_ents else "")
        + "），高效率光耦合、自動化組裝、200G/lane 高速量測與封裝前 Die-Level 光電測試成為良率勝負關鍵。"
    )

    sc_ents = _top_names(["market", "passive", "active"], 3)
    sc_cnt = len(by_category.get("market") or [])
    sc_text = (
        f"結合{period_label} {sc_cnt} 則市場與供應鏈動態"
        + (f"（{'、'.join(sc_ents)}）" if sc_ents else "")
        + "，美中科技管制與 CSP 去中化採購趨勢持續推進非中供應鏈多元化，台灣光學零組件、磊晶、封裝與檢測業者迎來結構性切入契機。"
    )

    return [
        {"id": "demand", "label": "需求面", "headline": "高速光互連需求持續擴大", "body": demand_text, "icon": "trend"},
        {"id": "product", "label": "產品面", "headline": "NPO / CPO 朝高速率發展", "body": prod_text, "icon": "layers"},
        {"id": "manufacturing", "label": "製造面", "headline": "量產效率與良率控制更關鍵", "body": mfg_text, "icon": "factory"},
        {"id": "supply_chain", "label": "供應鏈", "headline": "非中供應鏈帶來新機會", "body": sc_text, "icon": "globe"},
    ]


def _extract_gemini_text(res: Dict[str, Any]) -> str:
    cands = res.get("candidates") or []
    if not cands:
        return ""
    parts = ((cands[0].get("content") or {}).get("parts") or [])
    non_thought = [p.get("text", "") for p in parts if isinstance(p, dict) and p.get("text") and not p.get("thought")]
    if non_thought:
        return "".join(non_thought).strip()
    return "".join(p.get("text", "") for p in parts if isinstance(p, dict) and p.get("text")).strip()


def _gemini_synthesize_observations(
    date_range: str,
    sections: List[Dict[str, Any]],
    period_label: str = "本週",
) -> Optional[List[Dict[str, str]]]:
    """若環境變數設有 GEMINI_API_KEY，依六大類別重點生成高精準度的四維度產業觀察"""
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key:
        return None
    total_bullets = sum(len(s.get("highlights") or []) for s in sections)
    if total_bullets == 0:
        return None
    digest = [
        {"category": s["name"], "bullets": [b["bullet"] for b in s["highlights"][:4]]}
        for s in sections
    ]
    prompt = (
        f"你是資深光通訊產業分析師。以下是 {date_range}（{period_label}）蒐集整理的六大類別光通訊新聞重點：\n"
        f"{json.dumps(digest, ensure_ascii=False)}\n\n"
        f"請產出《{period_label}產業觀察》四個維度的繁體中文專業觀察，風格精煉如高階管理層 Executive Summary：\n"
        "1. id='demand', label='需求面'\n"
        "2. id='product', label='產品面'\n"
        "3. id='manufacturing', label='製造面'\n"
        "4. id='supply_chain', label='供應鏈'\n"
        "每個維度包含：headline（8~14字精煉副標）與 body（40~75字深度產業觀察，緊扣上述新聞事實，不得捏造未出現數據）。\n"
        "請只輸出純 JSON 陣列：[{\"id\":..., \"label\":..., \"headline\":..., \"body\":...}, ...]"
    )
    body = json.dumps({
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.25, "maxOutputTokens": 4096, "responseMimeType": "application/json"},
    }).encode("utf-8")
    custom_model = (os.environ.get("GEMINI_MODEL") or "").strip()
    models: List[str] = [custom_model] if custom_model else []
    for m in ("gemini-flash-latest", "gemini-3-flash-preview", "gemini-3.1-flash-lite"):
        if m not in models:
            models.append(m)
    for model_name in models:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={urllib.parse.quote(api_key)}"
        try:
            req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=18, context=SSL_CTX) as resp:
                res = json.loads(resp.read().decode("utf-8"))
            text = _extract_gemini_text(res)
            text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip())
            m_arr = re.search(r"\[.*\]", text, re.DOTALL)
            if m_arr:
                text = m_arr.group(0)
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


def build_daily_digest(
    all_daily_items: List[Dict[str, Any]],
    target_date: datetime.date,
    use_ai_obs: bool = True,
    max_highlights: int = MAX_SUMMARY_HIGHLIGHTS,
) -> Dict[str, Any]:
    """針對單一日期（通常為昨日）彙整固定每日 08:00 版《前一日光通訊新聞摘要》（精選最多 10 則）"""
    d_str = target_date.strftime("%Y-%m-%d")
    day_items = [
        it for it in all_daily_items
        if (it.get("published_date") or "") == d_str and _is_valid_summary_item(it)
    ]

    by_cat: Dict[str, List[Dict[str, Any]]] = {cid: [] for cid in CATEGORY_ORDER}
    for it in day_items:
        cid = it.get("category") if it.get("category") in CATEGORY_MAP else "module"
        by_cat[cid].append(it)

    picked_map, sorted_map = _select_top_highlights_capped(by_cat, max_total=max_highlights, max_per_cat=3)

    sections: List[Dict[str, Any]] = []
    highlight_total = 0
    for cat in CATEGORIES:
        cid = cat["id"]
        c_items = sorted_map[cid]
        highlights = picked_map[cid]
        highlight_total += len(highlights)
        sections.append({
            "id": cid,
            "name": cat["name"],
            "subtitle": cat["subtitle"],
            "icon": cat["icon"],
            "total_count": len(c_items),
            "highlights": highlights,
            "all_items": c_items[:20],
        })

    date_label = format_single_day(target_date)
    ai_obs = _gemini_synthesize_observations(date_label, sections, period_label="前一日") if use_ai_obs else None
    if ai_obs:
        observations = ai_obs
        obs_engine = "gemini"
    else:
        observations = _build_rule_observations(by_cat, day_items, period_label="前一日")
        obs_engine = "rule-synthesizer"

    return {
        "date_id": d_str,
        "week_id": d_str,
        "title": "Optical Interconnect Daily | Previous Day Summary",
        "zh_title": "前一日光通訊新聞摘要",
        "date_range": date_label,
        "start_date": d_str,
        "end_date": d_str,
        "status": "daily_finalized",
        "scheduled_slot": "08:00",
        "generated_at": now_str(),
        "highlight_count": highlight_total,
        "max_highlights": max_highlights,
        "total_news_count": len(day_items),
        "sections": sections,
        "observations": observations,
        "observation_engine": obs_engine,
    }


def build_weekly_issue(
    all_daily_items: List[Dict[str, Any]],
    start_d: datetime.date,
    end_d: datetime.date,
    week_id: str,
    status: str = "finalized",
    fallback_recent_if_empty: bool = False,
    use_ai_obs: bool = True,
    reuse_observations: Optional[List[Dict[str, Any]]] = None,
    max_highlights: int = MAX_SUMMARY_HIGHLIGHTS,
) -> Dict[str, Any]:
    """針對指定週期 (start_d ~ end_d) 彙整出 Executive Summary 週報物件（精選最多 10 則）"""
    s_str = start_d.strftime("%Y-%m-%d")
    e_str = end_d.strftime("%Y-%m-%d")

    window_items = [
        it for it in all_daily_items
        if s_str <= (it.get("published_date") or "") <= e_str and _is_valid_summary_item(it)
    ]

    # 若為首次建站或該週新聞極少，允許帶入最近 7 天新聞作為初始化基準並誠實標示
    used_fallback = False
    if fallback_recent_if_empty and len(window_items) < 6 and all_daily_items:
        recent_cut = (end_d - datetime.timedelta(days=10)).strftime("%Y-%m-%d")
        window_items = [
            it for it in all_daily_items
            if (it.get("published_date") or "") >= recent_cut and _is_valid_summary_item(it)
        ] or [it for it in all_daily_items[:45] if _is_valid_summary_item(it)]
        used_fallback = True

    by_cat: Dict[str, List[Dict[str, Any]]] = {cid: [] for cid in CATEGORY_ORDER}
    for it in window_items:
        cid = it.get("category") if it.get("category") in CATEGORY_MAP else "module"
        by_cat[cid].append(it)

    picked_map, sorted_map = _select_top_highlights_capped(by_cat, max_total=max_highlights, max_per_cat=3)

    sections: List[Dict[str, Any]] = []
    highlight_total = 0
    for cat in CATEGORIES:
        cid = cat["id"]
        c_items = sorted_map[cid]
        highlights = picked_map[cid]
        highlight_total += len(highlights)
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
        "highlight_count": highlight_total,
        "max_highlights": max_highlights,
        "total_news_count": len(window_items),
        "sections": sections,
        "observations": observations,
        "observation_engine": obs_engine,
    }


def sync_weekly_archive(
    force_finalize_last_week: bool = False,
    daily_items: Optional[List[Dict[str, Any]]] = None,
    use_ai_obs: bool = True,
    force_daily_digest: bool = False,
    fast_preview: bool = False,
) -> Dict[str, Any]:
    """
    更新週報與前一日摘要檔案庫（每份日報／週報皆嚴格精選最重要 ≤ 10 則）：
    1. 每日上午 08:00 固定彙整並封存「前一日（昨日）」新聞摘要（含漏跑補齊，12/18/22 不覆蓋當日已封存版本）。
    2. 每週一 08:00 自動彙整並封存「上週（Mon–Sun）」週報（含漏跑補齊）。
    3. 同步更新「本週即時累積預覽（in_progress）」。
    """
    if daily_items is None:
        daily_doc = load_store("daily_news.json", REDIS_KEY_DAILY, default={"items": []})
        daily_items = list(daily_doc.get("items") or [])

    archive_doc = load_store("weekly_archive.json", REDIS_KEY_ARCHIVE, default={"issues": [], "daily_digests": []})
    issues_by_id: Dict[str, Dict[str, Any]] = {
        iss["week_id"]: iss
        for iss in (archive_doc.get("issues") or [])
        if isinstance(iss, dict) and iss.get("week_id")
    }
    digests_by_date: Dict[str, Dict[str, Any]] = {
        dg["date_id"]: dg
        for dg in (archive_doc.get("daily_digests") or [])
        if isinstance(dg, dict) and dg.get("date_id")
    }

    now = now_taipei()
    today = now.date()
    yesterday = today - datetime.timedelta(days=1)
    yesterday_str = yesterday.strftime("%Y-%m-%d")
    prev_mon, prev_sun, prev_wid = last_week_bounds(today)
    curr_mon, curr_sun, curr_wid = week_bounds_for_date(today)

    # 0. 每日 08:00 固定更新「前一日新聞摘要」（07:00~08:59 早報或補齊觸發；已建立則 12/18/22 保留定版不覆蓋）
    need_yesterday = force_daily_digest or (now.hour >= 8 and yesterday_str not in digests_by_date)
    if need_yesterday:
        digests_by_date[yesterday_str] = build_daily_digest(
            daily_items,
            yesterday,
            use_ai_obs=use_ai_obs,
        )
    # 既有歷史日報若尚未套用 10 則上限，自動重算 highlights 並保留原本 AI 觀察
    for did, dg in list(digests_by_date.items()):
        cur_hl = sum(len(s.get("highlights") or []) for s in (dg.get("sections") or []))
        if cur_hl > MAX_SUMMARY_HIGHLIGHTS or dg.get("max_highlights") != MAX_SUMMARY_HIGHLIGHTS:
            try:
                dt_obj = datetime.date.fromisoformat(did)
                rebuilt = build_daily_digest(daily_items, dt_obj, use_ai_obs=False)
                if dg.get("observation_engine") == "gemini" and len(dg.get("observations") or []) == 4:
                    rebuilt["observations"] = dg["observations"]
                    rebuilt["observation_engine"] = "gemini"
                    rebuilt["generated_at"] = dg.get("generated_at") or rebuilt["generated_at"]
                digests_by_date[did] = rebuilt
            except Exception:
                pass

    # 1. 檢查上週是否需要正式彙整封存（每週一 08:00 或漏跑補齊或手動要求）
    need_last_week = (
        force_finalize_last_week
        or (prev_wid not in issues_by_id)
        or (today.weekday() == 0 and issues_by_id.get(prev_wid, {}).get("status") != "finalized")
    )
    if need_last_week:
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
                use_ai_obs=use_ai_obs,
            )
            issues_by_id[prev_wid] = prev_issue

    # 既有歷史週報若尚未套用 10 則上限，自動精簡 highlights 並保留原本 AI 觀察
    for wid, iss in list(issues_by_id.items()):
        cur_hl = sum(len(s.get("highlights") or []) for s in (iss.get("sections") or []))
        if cur_hl > MAX_SUMMARY_HIGHLIGHTS or iss.get("max_highlights") != MAX_SUMMARY_HIGHLIGHTS:
            try:
                sd = datetime.date.fromisoformat(iss["start_date"])
                ed = datetime.date.fromisoformat(iss["end_date"])
                rebuilt = build_weekly_issue(
                    daily_items,
                    sd,
                    ed,
                    wid,
                    status=iss.get("status", "finalized"),
                    fallback_recent_if_empty=bool(iss.get("used_fallback_window")),
                    use_ai_obs=False,
                    reuse_observations=iss.get("observations"),
                )
                if iss.get("observation_engine") == "gemini":
                    rebuilt["observation_engine"] = "gemini"
                    rebuilt["generated_at"] = iss.get("generated_at") or rebuilt["generated_at"]
                issues_by_id[wid] = rebuilt
            except Exception:
                pass

    # 2. 即時更新本週進行中預覽（手動快刷或 Vercel Cron 時保留既有 AI 四維觀察，避免額外耗時逾時）
    prev_preview = archive_doc.get("current_week_preview") or {}
    reused_obs = prev_preview.get("observations") if prev_preview.get("week_id") == curr_wid else None
    curr_issue = build_weekly_issue(
        daily_items,
        curr_mon,
        curr_sun,
        curr_wid,
        status="in_progress",
        fallback_recent_if_empty=False,
        use_ai_obs=(use_ai_obs and not fast_preview),
        reuse_observations=reused_obs,
    )

    sorted_issues = sorted(issues_by_id.values(), key=lambda x: x.get("start_date", ""), reverse=True)[:52]
    sorted_digests = sorted(digests_by_date.values(), key=lambda x: x.get("date_id", ""), reverse=True)[:14]

    archive_payload = {
        "ok": True,
        "updated_at": now_str(),
        "schedule_note": "每日 08:00 固定更新前一日新聞摘要・每週一 08:00 自動彙整上週重點",
        "latest_daily_digest_date": sorted_digests[0]["date_id"] if sorted_digests else None,
        "daily_digests": sorted_digests,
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
