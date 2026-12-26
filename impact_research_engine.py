#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
光通訊產業前景影響性研究報告引擎 (Optical Interconnect Impact Research Engine)
=============================================================================
支援使用者從手機或電腦網頁：
1. 輸入一個或多個外部新聞連結（URL），系統自動抓取標題、媒體、日期與內文摘要
2. 勾選每日／每週已蒐集之光通訊新聞（可單獨使用，也可與外部連結混搭分析）
3. 填寫選填之分析焦點問題或補充筆記（應對付費牆或內部資訊）
4. 即時產出完整的《光通訊產業前景影響性研究報告》：
   - 若環境設有 GEMINI_API_KEY：呼叫 Gemini 產出券商買方等級深度結構化研究報告
   - 若無 API Key：自動啟用內建光通訊六大環節＋四維前景＋供應鏈傳導分析引擎，零延遲立即產出完整報告
5. 同時寫入雲端研究報告庫（Upstash Redis / 本機 data/research_reports.json）與 Antigravity 深度升級佇列
   （data/research_queue.json），隨時可檢視、列印 A4 PDF，或交由 Antigravity 進一步擴寫發布。
"""

import concurrent.futures
import datetime
import gzip
import hashlib
import html
import json
import os
import re
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from cloud_store import (
    REDIS_KEY_DAILY,
    REDIS_KEY_QUEUE,
    REDIS_KEY_REPORTS,
    load_store,
    now_str,
    now_taipei,
    save_store,
)
from optical_taxonomy import (
    CATEGORIES,
    CATEGORY_MAP,
    CATEGORY_ORDER,
    SUPPLY_CHAIN_ENTITIES,
    TECH_SPECS,
    classify_category,
    clean_headline_title,
    extract_entities,
    extract_numbers_and_timelines,
    extract_tech_tags,
    format_executive_bullet,
)

SSL_CTX = ssl._create_unverified_context()
FETCH_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip",
}

POSITIVE_SIGNALS = [
    "訂單", "擴產", "量產", "批量", "交付", "送樣", "認證通過", "試產", "成長", "大增", "創高",
    "擴大", "深化合作", "投資", "資本支出", "上修", "需求強勁", "供不應求", "缺貨", "漲價", "突破",
    "order", "expand", "ramp", "mass production", "partnership", "surge", "record", "growth",
    "demand", "investment", "capex", "breakthrough", "milestone", "deploy", "upgrade",
]
RISK_SIGNALS = [
    "遞延", "延後", "延遲", "砍單", "下修", "管制", "禁令", "關稅", "制裁", "良率瓶頸", "缺料",
    "虧損", "下滑", "衰退", "競爭加劇", "降價", "庫存", "風險", "受阻", "挑戰", "瓶頸",
    "delay", "cut", "tariff", "export control", "ban", "sanction", "shortage", "bottleneck",
    "yield", "decline", "drop", "headwind", "risk", "slowdown", "pressure",
]


def _decode_bytes(raw: bytes, content_type: str = "") -> str:
    m = re.search(r"charset=([A-Za-z0-9_-]+)", content_type or "", re.IGNORECASE)
    encodings = [m.group(1)] if m else []
    encodings.extend(["utf-8", "big5", "gb18030", "latin-1"])
    for enc in encodings:
        try:
            return raw.decode(enc)
        except Exception:
            continue
    return raw.decode("utf-8", errors="replace")


def _extract_meta(html_text: str, patterns: List[str]) -> str:
    for pat in patterns:
        m = re.search(pat, html_text, re.IGNORECASE | re.DOTALL)
        if m:
            val = html.unescape(m.group(1)).strip()
            val = re.sub(r"\s+", " ", val)
            if val:
                return val
    return ""


def _extract_body_text(html_text: str) -> str:
    cleaned = re.sub(r"<(script|style|noscript|svg|header|footer|nav|aside)[^>]*>.*?</\1>", " ", html_text, flags=re.IGNORECASE | re.DOTALL)
    # 優先擷取 <article> 或 <main> 內文
    art = re.search(r"<article[^>]*>(.*?)</article>", cleaned, flags=re.IGNORECASE | re.DOTALL)
    scope = art.group(1) if art else cleaned
    paras = re.findall(r"<p[^>]*>(.*?)</p>", scope, flags=re.IGNORECASE | re.DOTALL)
    kept: List[str] = []
    for p in paras:
        txt = html.unescape(re.sub(r"<[^>]+>", " ", p))
        txt = re.sub(r"\s+", " ", txt).strip()
        if len(txt) >= 24:
            kept.append(txt)
        if sum(len(x) for x in kept) > 2800:
            break
    return "\n".join(kept)[:3000]


def fetch_article_from_url(url: str, timeout: int = 10) -> Dict[str, Any]:
    """即時抓取外部新聞連結之標題、來源媒體、發布日期與正文摘要"""
    clean_url = (url or "").strip()
    parsed = urllib.parse.urlparse(clean_url)
    host = (parsed.netloc or "").replace("www.", "")
    result: Dict[str, Any] = {
        "id": "url_" + hashlib.sha1(clean_url.encode("utf-8")).hexdigest()[:10],
        "input_type": "url",
        "link": clean_url,
        "source": host or "外部連結",
        "title": "",
        "bullet": "",
        "snippet": "",
        "body_excerpt": "",
        "published_date": now_taipei().strftime("%Y-%m-%d"),
        "fetch_status": "ok",
        "fetch_note": "",
    }
    if not parsed.scheme.startswith("http") or not host:
        result["fetch_status"] = "invalid_url"
        result["title"] = clean_url[:80]
        result["fetch_note"] = "連結格式不完整，將僅依文字內容分析"
        return result

    try:
        req = urllib.request.Request(clean_url, headers=FETCH_HEADERS)
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            final_url = resp.geturl() or clean_url
            raw = resp.read(750_000)
            if (resp.headers.get("Content-Encoding") or "").lower() == "gzip" or raw[:2] == b"\x1f\x8b":
                try:
                    raw = gzip.decompress(raw)
                except Exception:
                    pass
            ctype = resp.headers.get("Content-Type") or ""
        text = _decode_bytes(raw, ctype)
        final_host = (urllib.parse.urlparse(final_url).netloc or host).replace("www.", "")

        og_title = _extract_meta(text, [
            r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\'](.*?)["\']',
            r'<meta[^>]+content=["\'](.*?)["\'][^>]+property=["\']og:title["\']',
            r'<meta[^>]+name=["\']twitter:title["\'][^>]+content=["\'](.*?)["\']',
            r"<title[^>]*>(.*?)</title>",
        ])
        og_desc = _extract_meta(text, [
            r'<meta[^>]+property=["\']og:description["\'][^>]+content=["\'](.*?)["\']',
            r'<meta[^>]+content=["\'](.*?)["\'][^>]+property=["\']og:description["\']',
            r'<meta[^>]+name=["\']description["\'][^>]+content=["\'](.*?)["\']',
            r'<meta[^>]+content=["\'](.*?)["\'][^>]+name=["\']description["\']',
        ])
        site_name = _extract_meta(text, [
            r'<meta[^>]+property=["\']og:site_name["\'][^>]+content=["\'](.*?)["\']',
            r'<meta[^>]+content=["\'](.*?)["\'][^>]+property=["\']og:site_name["\']',
        ])
        pub_time = _extract_meta(text, [
            r'<meta[^>]+property=["\']article:published_time["\'][^>]+content=["\'](.*?)["\']',
            r'<meta[^>]+name=["\']pubdate["\'][^>]+content=["\'](.*?)["\']',
        ])
        body = _extract_body_text(text)

        clean_t, src_from_t = clean_headline_title(og_title or "")
        result["link"] = final_url
        result["source"] = site_name or src_from_t or final_host
        result["title"] = clean_t or f"外部新聞 ({final_host})"
        result["snippet"] = (og_desc or body[:260] or "")[:360]
        result["body_excerpt"] = body[:2400]
        if pub_time:
            m_date = re.search(r"(202\d-\d{2}-\d{2})", pub_time)
            if m_date:
                result["published_date"] = m_date.group(1)
        if not clean_t and not body:
            result["fetch_status"] = "partial"
            result["fetch_note"] = "目標網站啟用動態渲染或登入驗證，建議可於下方補充關鍵內文"
    except Exception as e:
        result["fetch_status"] = "blocked_or_timeout"
        result["title"] = f"外部新聞連結（{host}）"
        result["fetch_note"] = f"無法直接讀取該網頁（{type(e).__name__}，可能為防爬蟲或付費牆），已保留連結並結合其他素材分析"

    combined = f"{result['title']} {result['snippet']} {result['body_excerpt']}"
    cat_id = classify_category(result["title"], combined)
    ents = extract_entities(combined)
    tags = extract_tech_tags(combined)
    nums = extract_numbers_and_timelines(combined)
    result["category"] = cat_id
    result["category_name"] = CATEGORY_MAP[cat_id]["name"]
    result["entities"] = [e["name"] for e in ents[:6]]
    result["tickers"] = [e["ticker"] for e in ents[:6]]
    result["tech_tags"] = tags
    result["metrics"] = nums
    result["bullet"] = format_executive_bullet(result["title"], result["snippet"], ents)
    return result


def _parse_urls(raw_urls: Any) -> List[str]:
    urls: List[str] = []
    if isinstance(raw_urls, str):
        candidates = re.split(r"[\n\r\s,]+", raw_urls.strip())
    elif isinstance(raw_urls, list):
        candidates = [str(u).strip() for u in raw_urls]
    else:
        candidates = []
    seen = set()
    for u in candidates:
        if not u:
            continue
        if not re.match(r"^https?://", u, re.IGNORECASE):
            if "." in u and " " not in u:
                u = "https://" + u
            else:
                continue
        if u not in seen:
            seen.add(u)
            urls.append(u)
    return urls[:15]


def _resolve_inputs(
    selected_ids: List[str],
    selected_items_inline: List[Dict[str, Any]],
    urls: List[str],
) -> List[Dict[str, Any]]:
    daily_doc = load_store("daily_news.json", REDIS_KEY_DAILY, default={"items": []})
    by_id = {it.get("id"): it for it in (daily_doc.get("items") or []) if isinstance(it, dict) and it.get("id")}
    for it in selected_items_inline or []:
        if isinstance(it, dict) and it.get("id") and it["id"] not in by_id:
            by_id[it["id"]] = it

    sources: List[Dict[str, Any]] = []
    seen_ids = set()
    for nid in selected_ids or []:
        if nid in by_id and nid not in seen_ids:
            seen_ids.add(nid)
            item = dict(by_id[nid])
            item["input_type"] = "collected"
            item.setdefault("fetch_status", "ok")
            sources.append(item)

    if urls:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(6, len(urls))) as ex:
            futs = [ex.submit(fetch_article_from_url, u) for u in urls]
            for f in futs:
                try:
                    sources.append(f.result())
                except Exception:
                    pass

    return sources


def _build_rule_based_report(
    sources: List[Dict[str, Any]],
    focus_question: str,
    user_notes: str,
) -> Dict[str, Any]:
    """零 API Key 內建光通訊產業前景影響分析引擎（依真實輸入素材與供應鏈知識圖譜動態生成）"""
    all_text = "\n".join(
        f"{s.get('title','')} {s.get('bullet','')} {s.get('snippet','')} {s.get('body_excerpt','')}"
        for s in sources
    ) + f"\n{focus_question}\n{user_notes}"
    low_all = all_text.lower()

    pos_hits = sum(1 for w in POSITIVE_SIGNALS if w in low_all)
    risk_hits = sum(1 for w in RISK_SIGNALS if w in low_all)
    net_score = pos_hits - risk_hits

    if net_score >= 4:
        rating = "結構性正面"
        rating_tone = "bullish"
    elif net_score >= 1:
        rating = "偏多催化（附帶驗證門檻）"
        rating_tone = "positive"
    elif net_score <= -3:
        rating = "短期承壓／需防風險外溢"
        rating_tone = "bearish"
    elif net_score < 0:
        rating = "中性偏審慎（風險與機會並存）"
        rating_tone = "cautious"
    else:
        rating = "中性分歧（關鍵技術／供應鏈重組期）"
        rating_tone = "neutral"

    # 統計涉及類別、技術規格、實體與量化數字
    by_cat: Dict[str, List[Dict[str, Any]]] = {cid: [] for cid in CATEGORY_ORDER}
    for s in sources:
        cid = s.get("category") if s.get("category") in CATEGORY_MAP else "module"
        by_cat[cid].append(s)

    all_entities = extract_entities(all_text)
    all_tags = extract_tech_tags(all_text)
    all_metrics = extract_numbers_and_timelines(all_text)

    active_cat_names = [CATEGORY_MAP[cid]["name"] for cid in CATEGORY_ORDER if by_cat[cid]]
    lead_topic = focus_question.strip() or (
        f"{'、'.join(all_tags[:3])} 與 {'／'.join(active_cat_names[:2])} 動態"
        if (all_tags or active_cat_names)
        else "光通訊產業最新事件"
    )
    report_title = f"光通訊產業前景影響評估：{lead_topic[:36]}"

    # 1. 核心結論
    short_term = (
        f"短期（3–6 個月）：本次納入分析之 {len(sources)} 則新聞主要牽動「{'、'.join(active_cat_names) or '光通訊核心供應鏈'}」"
        + (f"，關鍵量化訊號包含 {'、'.join(all_metrics[:4])}" if all_metrics else "")
        + "；市場焦點將落在 CSP 訂單能見度、高功率光源與高速光模組交期變化，以及法說會對毛利率與產能利用率的最新口徑。"
    )
    mid_term = (
        f"中期（6–18 個月）：技術演進集中於 {' / '.join(all_tags[:4]) if all_tags else '1.6T / NPO / CPO / 矽光子'}，"
        "決定勝負的核心不再只是單顆元件規格，而是「高功率雷射供給穩定度 + 多通道 FAU/光學精密度 + 封裝前光電測試良率」的系統整合能力。"
    )
    long_term = (
        "長期（18 個月以上）：隨 AI 資料中心從 Scale-Out 走向 Scale-Up 光互連，銅退光進為不可逆結構趨勢；"
        "美中科技管制與非中供應鏈多元配置，將持續重塑台灣、美國、日本與中國光通訊廠的市佔分配。"
    )
    one_liner = (
        f"綜合 {len(sources)} 則新聞與供應鏈交叉檢核，本次事件對光通訊產業前景呈「{rating}」影響："
        f"正面動能（命中 {pos_hits} 項催化指標）與潛在限制（命中 {risk_hits} 項風險指標）交織，核心驗證落在量產時程與良率爬坡。"
    )

    # 2. 六大供應鏈環節衝擊矩陣
    layer_templates = {
        "end_customer": ("CSP 採購規格與 AI 叢集資本支出節奏將直接決定光通訊整體 TAM 上限，並加速向上游關鍵光源鎖料。", "2026 H2 – 2027"),
        "active": ("高功率 CW Laser、EML、VCSEL 與 InP 磷化銦磊晶產能仍是全產業最硬瓶頸，需求上修具備最強價格與訂單外溢效應。", "2026 Q4 – 2027 Q2"),
        "passive": ("隨通道數倍增與 CPO/NPO 導入，高精度 FAU、V-Groove、MPO 與空芯光纖單機價值量提升，客製化送樣與認證進度為關鍵。", "2027 Q1 – 2027 H2"),
        "module": ("800G 穩健放量、1.6T 加速爬坡，3.2T/6.4T 光引擎與 PIC/EIC 異質整合正重劃傳統可插拔模組與先進封裝廠的價值鏈分工。", "2026 H2 – 2028"),
        "testing": ("200G/lane 高速量測、自動化光耦合與封裝前 Die-Level 光電測試需求提前爆發，屬於量產前即率先受惠的「賣水人」環節。", "2026 Q4 – 2027"),
        "market": ("市調機構出貨預估上修與美中科技管制／關稅政策，正驅動歐美 CSP 加速佈局非中供應鏈，台廠與東南亞／美系產能溢價浮現。", "持續發酵中"),
    }
    six_layer_impact: List[Dict[str, Any]] = []
    for cat in CATEGORIES:
        cid = cat["id"]
        c_items = by_cat[cid]
        c_text = " ".join(f"{x.get('title','')} {x.get('snippet','')}" for x in c_items).lower()
        c_pos = sum(1 for w in POSITIVE_SIGNALS if w in c_text)
        c_risk = sum(1 for w in RISK_SIGNALS if w in c_text)
        direct_cnt = len(c_items)
        if direct_cnt > 0:
            intensity = "高（直接事件衝擊）" if direct_cnt >= 2 else "中高（直接相關）"
            if c_risk > c_pos:
                direction = "承壓／需驗證"
            elif c_pos > c_risk:
                direction = "正向受惠"
            else:
                direction = "雙面影響（分化）"
            cite = "；".join(x.get("bullet") or x.get("title", "") for x in c_items[:2])
            transmission = f"直接對應素材：{cite}。{layer_templates[cid][0]}"
        else:
            intensity = "中（二階連動）" if cid in ("active", "module", "passive") else "低至中（間接連動）"
            direction = "正向連動" if net_score >= 1 else ("留意連帶風險" if net_score < 0 else "中性觀察")
            transmission = f"本批新聞未直接點名此環節，但透過上下游規格與拉貨傳導：{layer_templates[cid][0]}"
        six_layer_impact.append({
            "id": cid,
            "name": cat["name"],
            "subtitle": cat["subtitle"],
            "direct_count": direct_cnt,
            "direction": direction,
            "intensity": intensity,
            "transmission": transmission,
            "timeline": layer_templates[cid][1],
        })

    # 3. 四維產業前景評估
    four_dimensions = [
        {
            "id": "demand",
            "label": "需求面",
            "headline": "AI 基礎設施光互連密度持續拉升" if net_score >= 0 else "留意短期拉貨節奏與資本支出雜音",
            "analysis": (
                f"本批分析涵蓋 {len(by_cat['end_customer']) + len(by_cat['market'])} 則終端客戶／市場需求線索"
                + (f"（關鍵字：{'、'.join(all_metrics[:3])}）" if all_metrics else "")
                + "。AI 訓練與推論叢集規模擴大，持續拉動 800G→1.6T→3.2T 單機櫃光通道倍增，CSP 亦更積極直簽上游雷射與光元件長約。"
            ),
        },
        {
            "id": "product",
            "label": "產品面",
            "headline": f"技術焦點集中 {' / '.join(all_tags[:3]) if all_tags else 'CPO / NPO 與高速光引擎'}",
            "analysis": (
                "產品架構正處於「可插拔 800G/1.6T 主力出貨」與「NPO/CPO 異質整合認證」雙軌並行期；"
                "高功率外置光源（ELS/CW Laser）、多通道 FAU 與 3D PIC/EIC 封裝成為下世代規格分化核心。"
            ),
        },
        {
            "id": "manufacturing",
            "label": "製造面",
            "headline": "光耦合效率與封裝前良率檢測成為量產瓶頸",
            "analysis": (
                f"隨高速率推進至 200G/lane 以上（直接檢測素材 {len(by_cat['testing'])} 則），"
                "傳統人工耦合難以負荷數千萬顆級 OE 需求，自動化主動對準、先進封裝與 Die-Level 測試將成為毛利率分水嶺。"
            ),
        },
        {
            "id": "supply_chain",
            "label": "供應鏈",
            "headline": "美中科技管制加速非中供應鏈重塑",
            "analysis": (
                "在地緣政治與關稅變數下，美系 CSP 對台灣、美國、日本及東南亞產能的備援要求提高；"
                "已通過大廠認證且具備非中產能布局的雷射磊晶、FAU 被動元件與矽光檢測台廠，享有較高估值溢價與轉單彈性。"
            ),
        },
    ]

    # 4. 技術路線與商業成熟度檢核
    tag_set = set(all_tags)
    tech_maturity_check: List[Dict[str, str]] = []
    for spec in TECH_SPECS:
        if spec["tag"] in tag_set:
            tech_maturity_check.append({
                "tech": spec["tag"],
                "maturity": spec["maturity"],
                "stage_code": spec["stage_code"],
                "note": "本次輸入新聞直接提及，建議持續對照客戶認證與量產時程是否如期兌現。",
            })
    if not tech_maturity_check:
        for default_tag in ("800G", "1.6T", "CW Laser", "CPO", "FAU/V-Groove"):
            for spec in TECH_SPECS:
                if spec["tag"] == default_tag:
                    tech_maturity_check.append({
                        "tech": spec["tag"],
                        "maturity": spec["maturity"],
                        "stage_code": spec["stage_code"],
                        "note": "光通訊產業核心追蹤基準規格。",
                    })

    # 5. 跨市場受惠與承壓代表廠商對照
    mentioned_names = {e["name"] for e in all_entities}
    company_impact_matrix: List[Dict[str, str]] = []
    # 先放新聞直接點名的廠商
    for ent in all_entities[:8]:
        company_impact_matrix.append({
            "name": ent["name"],
            "ticker": ent["ticker"],
            "region": ent["region"],
            "category": CATEGORY_MAP[ent["cat"]]["name"],
            "relation": "新聞直接提及",
            "impact": "直接受惠／焦點追蹤" if net_score >= 0 else "高度敏感／雙向波動",
            "reason": ent["role"],
        })
    # 再補齊受影響環節中台灣／美系關鍵二階連動代表廠商（總表維持 8–12 家）
    active_cids = [cid for cid in CATEGORY_ORDER if by_cat[cid]] or ["active", "passive", "module", "testing"]
    for ent in SUPPLY_CHAIN_ENTITIES:
        if len(company_impact_matrix) >= 12:
            break
        if ent["name"] in mentioned_names:
            continue
        if ent["cat"] in active_cids and ent["region"] in ("TW", "US", "JP"):
            company_impact_matrix.append({
                "name": ent["name"],
                "ticker": ent["ticker"],
                "region": ent["region"],
                "category": CATEGORY_MAP[ent["cat"]]["name"],
                "relation": "同環節連動追蹤",
                "impact": "二階受惠觀察" if net_score >= 0 else "留意同業估值聯動",
                "reason": ent["role"],
            })

    # 6. 正反方論點與關鍵驗證時間窗
    bull_points = [
        "AI 叢集規模擴大推升單顆 GPU 對應之高速光通道比，800G/1.6T 需求具備高能見度。",
        "高功率 CW Laser、InP 磊晶與高精度 FAU 具技術與擴產門檻，領先廠享有較佳議價能力。",
        "非中供應鏈重組與美系 CSP 產能分散要求，有利台灣與美日合規光通訊廠爭取新專案份額。",
        "量產前光電檢測與矽光耦合設備需求先於模組放量，提供早期資本支出驗證訊號。",
    ]
    bear_points = [
        "CPO / 3.2T / 6.4T 商業化時程普遍落在 2027–2028 年，若熱管理、良率或維護成本卡關，短期營收貢獻易低於市場過度樂觀預期。",
        "傳統可插拔 1.6T/3.2T 與 LPO 技術持續演進，可能拉長過渡期並壓縮純 CPO 題材之短期兌現速度。",
        "InP 磷化銦基板與雷射晶片若發生產能瓶頸或出口管制反制，可能造成下游模組交期遞延。",
        "光通訊族群股價常提前反應 1–2 年後遠期藍圖，須嚴格區分「已量產貢獻營收」與「僅送樣／概念階段」標的。",
    ]
    verification_milestones = [
        {"window": "未來 1–3 個月", "metric": "台股光通訊代表廠月營收 YoY / MoM 與法說會對 1.6T／CW Laser 訂單能見度口徑"},
        {"window": "2026 Q4 – 2027 Q1", "metric": "美系 CSP 資本支出指引、800G→1.6T 切換比例與 FAU / V-Groove 試產認證進度"},
        {"window": "2027 Q2 – 2027 H2", "metric": "NPO / CPO 光引擎量產良率、200G/lane 封裝前測試滲透率與非中供應鏈實際份額移轉"},
    ]

    return {
        "report_title": report_title,
        "subtitle": f"基於 {len(sources)} 則指定光通訊新聞之產業前景與供應鏈影響深度評估",
        "engine": "optical-domain-analyzer",
        "rating": rating,
        "rating_tone": rating_tone,
        "one_liner": one_liner,
        "horizon": {
            "short_term": short_term,
            "mid_term": mid_term,
            "long_term": long_term,
        },
        "six_layer_impact": six_layer_impact,
        "four_dimensions": four_dimensions,
        "tech_maturity_check": tech_maturity_check,
        "company_impact_matrix": company_impact_matrix,
        "bull_points": bull_points,
        "bear_points": bear_points,
        "verification_milestones": verification_milestones,
    }


def _extract_json_object(text: str) -> Optional[Dict[str, Any]]:
    """從 Gemini 含聯網搜尋的回應中穩健萃取最外層 JSON 物件"""
    if not text:
        return None
    cleaned = text.strip()
    cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        obj = json.loads(cleaned)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start != -1 and end > start:
        try:
            obj = json.loads(cleaned[start : end + 1])
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    return None


def _extract_grounding_refs(res: Dict[str, Any]) -> List[Dict[str, str]]:
    refs: List[Dict[str, str]] = []
    seen = set()
    try:
        gm = (res.get("candidates") or [{}])[0].get("groundingMetadata") or {}
        for ch in gm.get("groundingChunks") or []:
            web = ch.get("web") or {}
            uri = str(web.get("uri") or "").strip()
            title = str(web.get("title") or "").strip()
            if uri and uri not in seen:
                seen.add(uri)
                refs.append({"title": title or uri[:60], "uri": uri})
    except Exception:
        pass
    return refs[:12]


def _gemini_generate_report(
    sources: List[Dict[str, Any]],
    focus_question: str,
    user_notes: str,
) -> Optional[Dict[str, Any]]:
    """
    若設有 GEMINI_API_KEY，優先呼叫 Gemini + Google Search Grounding（即時聯網查證模式），
    自動檢索新聞完整細節與台灣光通訊代表廠最新公開月營收實績，直接在手機網頁產出 Antigravity 等級深度研究報告！
    若聯網模式受限則自動降級為純 JSON 深度合成模式。
    """
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key:
        return None

    today_str = now_taipei().strftime("%Y-%m-%d")
    compact_sources = [
        {
            "title": s.get("title", ""),
            "source": s.get("source", ""),
            "date": s.get("published_date", ""),
            "category": s.get("category_name", ""),
            "link": s.get("link", ""),
            "snippet": s.get("snippet", "")[:350],
            "body_excerpt": (s.get("body_excerpt") or "")[:1200],
            "entities": s.get("entities") or [],
            "tech_tags": s.get("tech_tags") or [],
        }
        for s in sources
    ]

    prompt = f"""你是頂級半導體與光通訊產業研究總監（具備嚴格買方 Buy-Side 思維，嚴謹區分「已量產實績」vs「認證中」vs「遠期藍圖」vs「未驗證傳聞」）。
今天日期是 {today_str}（台北時間）。

【你的核心任務】
1. 若可使用 Google Search 工具，請務必主動上網查證以下輸入新聞背後的具體數據（訂單金額、資本支出、量產時程、技術平台細節、併購金額），並查詢直接相關之台灣光通訊代表廠商（如主動雷射：聯亞 3081、光環 3234、全新 2455、華星光 4979；被動 FAU：光聖 6442、上詮 3363、波若威 3163、聯光通 4903；製造與檢測：旺矽 6223、光焱科技 7728、閎康 3587、穎崴 6515；以及新聞點名之跨界廠如群創 3481 等）最新一期公開月營收與 YoY/MoM 實績，將真實查證到的數據融入報告中！
2. 嚴禁捏造未查證之財務數字或公司訂單；若新聞本身屬媒體傳聞（未經公司重訊證實），必須明確標註「市場傳聞／待財報驗證」。
3. 報告必須使用繁體中文（台灣專業財經與半導體術語），觀點犀利具體，指出短期缺口紅利與中長期競爭風險（例如歐美 IDM 垂直整合或大型製造商跨界洗牌）。

【使用者研究問題／焦點】：{focus_question or '全面評估這批新聞對光通訊產業短中長期前景、技術路線與各環節供應鏈（含台灣主動雷射、FAU 被動、光電檢測）之影響'}
【使用者補充筆記】：{user_notes or '無'}
【輸入新聞素材（共 {len(compact_sources)} 則）】：
{json.dumps(compact_sources, ensure_ascii=False)}

請只輸出單一純 JSON 物件（不要在 JSON 前後加說明文字），格式必須嚴格符合：
{{
  "report_title": "【AI聯網精修】精準有力的報告主標（22-42字）",
  "subtitle": "一句話副標（點出新聞事件 × 公開實績 × 買方商業成熟度拆解）",
  "rating": "結構性正面 | 偏多催化 | 中性分歧 | 短期承壓 | 結構性利空（可附簡短括號條件）",
  "rating_tone": "bullish | positive | neutral | cautious | bearish",
  "one_liner": "100-180字核心定調結論，必須直接引用查證到的具體事件金額、量產時程與關鍵台廠營收實績順位",
  "horizon": {{
    "short_term": "短期（3–6 個月）深度評估（90-150字，具體列出哪些環節已兌現營收）",
    "mid_term": "中期（6–18 個月）深度評估（90-150字，拆解 CPO/NPO/FAU/HVM 測試放量節點）",
    "long_term": "長期（18 個月以上）深度評估（90-150字，剖析非中供應鏈、IDM 整合與競爭格局重塑）"
  }},
  "six_layer_impact": [
    {{
      "id": "end_customer",
      "name": "終端客戶",
      "subtitle": "雷射供應與AI雲端需求",
      "direct_count": 整數,
      "direction": "結構性正面 | 正向受惠 | 雙面分化 | 中性觀察 | 承壓風險",
      "intensity": "極高 | 高 | 中高 | 中 | 低",
      "transmission": "具體傳導機制、引用數據與前景影響（70-130字）",
      "timeline": "關鍵發酵時間窗"
    }},
    {{ "id": "active", "name": "主動元件", "subtitle": "高功率光源與VCSEL", "direct_count": 0, "direction": "...", "intensity": "...", "transmission": "...", "timeline": "..." }},
    {{ "id": "passive", "name": "被動元件", "subtitle": "FAU 與高精度光學件", "direct_count": 0, "direction": "...", "intensity": "...", "transmission": "...", "timeline": "..." }},
    {{ "id": "module", "name": "光引擎與光模組", "subtitle": "3.2T / 6.4T 進展", "direct_count": 0, "direction": "...", "intensity": "...", "transmission": "...", "timeline": "..." }},
    {{ "id": "testing", "name": "製造與檢測", "subtitle": "高功測試與晶粒測試", "direct_count": 0, "direction": "...", "intensity": "...", "transmission": "...", "timeline": "..." }},
    {{ "id": "market", "name": "市場與技術", "subtitle": "需求預測與供應鏈布局", "direct_count": 0, "direction": "...", "intensity": "...", "transmission": "...", "timeline": "..." }}
  ],
  "four_dimensions": [
    {{"id": "demand", "label": "需求面", "headline": "12-22字犀利副標", "analysis": "85-140字深度分析"}},
    {{"id": "product", "label": "產品面", "headline": "12-22字犀利副標", "analysis": "85-140字深度分析"}},
    {{"id": "manufacturing", "label": "製造面", "headline": "12-22字犀利副標", "analysis": "85-140字深度分析"}},
    {{"id": "supply_chain", "label": "供應鏈", "headline": "12-22字犀利副標", "analysis": "85-140字深度分析"}}
  ],
  "tech_maturity_check": [
    {{"tech": "技術規格或產品線", "maturity": "已量產 | 認證中 | 遠期藍圖（附簡短狀態）", "stage_code": "mass | cert | future", "note": "商業化瓶頸、良率門檻與時間點查證"}}
  ],
  "company_impact_matrix": [
    {{"name": "廠商名稱", "ticker": "股票代號（如 3081.TW / STM / NVDA）", "region": "TW | US | CN | JP | EU", "category": "六大類別之一", "relation": "新聞直接提及 | 核心實績龍頭 | 供應鏈連動", "impact": "高度正向受惠 | 正向受惠 | 題材偏多／待驗證 | 雙向觀察 | 承壓風險", "reason": "具體影響理由，優先帶入查證到的最新月營收 YoY/MoM 或擴產時程（40-85字）"}}
  ],
  "bull_points": ["【標題】具體正方論點1（附數據或事實）", "【標題】正方論點2", "【標題】正方論點3", "【標題】正方論點4"],
  "bear_points": ["【標題】具體反方風險與限制1", "【標題】反方風險2", "【標題】反方風險3", "【標題】反方風險4"],
  "verification_milestones": [
    {{"window": "未來 1 季時間窗", "metric": "具體可追蹤之月營收、法說口徑或產線認證指標"}},
    {{"window": "中期 2–3 季時間窗", "metric": "具體驗證指標"}},
    {{"window": "中長期時間窗", "metric": "具體驗證指標"}}
  ]
}}
company_impact_matrix 請提供 8–12 家最關鍵之台灣與國際代表廠商。"""

    # 策略階梯：若使用者於 Vercel 設定 GEMINI_MODEL（如 gemini-3.1-pro / gemini-4.0-pro / gemini-pro-latest），優先使用該高階模型！
    custom_model = (os.environ.get("GEMINI_MODEL") or "").strip()
    attempts: List[Tuple[str, bool, int]] = []
    if custom_model:
        attempts.append((custom_model, True, 44))
        attempts.append((custom_model, False, 34))
    attempts.extend([
        ("gemini-flash-latest", True, 38),
        ("gemini-3-flash-preview", True, 34),
        ("gemini-3.1-flash-lite", True, 26),
        ("gemini-flash-latest", False, 24),
        ("gemini-3.1-flash-lite", False, 20),
        ("gemini-flash-lite-latest", False, 18),
    ])
    errors: List[str] = []
    for model_name, use_search, timeout_sec in attempts:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={urllib.parse.quote(api_key)}"
        gen_cfg: Dict[str, Any] = {
            "temperature": 0.25,
            "maxOutputTokens": 8192,
        }
        req_payload: Dict[str, Any] = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": gen_cfg,
        }
        if use_search:
            req_payload["tools"] = [{"google_search": {}}]
        else:
            req_payload["generationConfig"]["responseMimeType"] = "application/json"

        body = json.dumps(req_payload, ensure_ascii=False).encode("utf-8")
        try:
            req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout_sec, context=SSL_CTX) as resp:
                res = json.loads(resp.read().decode("utf-8"))
            parts = ((res.get("candidates") or [{}])[0].get("content") or {}).get("parts") or []
            # 排除 thought 段落，僅取正式回覆 text
            text = "\n".join(
                str(p.get("text") or "")
                for p in parts
                if isinstance(p, dict) and not p.get("thought")
            ).strip()
            parsed = _extract_json_object(text)
            if isinstance(parsed, dict) and parsed.get("report_title") and isinstance(parsed.get("six_layer_impact"), list) and len(parsed["six_layer_impact"]) >= 4:
                parsed["engine"] = f"{model_name}-grounded" if use_search else model_name
                if use_search:
                    parsed["grounded_refs"] = _extract_grounding_refs(res)
                return parsed
            errors.append(f"{model_name}(search={use_search}): invalid_json_len={len(text)}")
        except urllib.error.HTTPError as he:
            try:
                err_body = he.read(300).decode("utf-8", errors="replace")
            except Exception:
                err_body = ""
            errors.append(f"{model_name}(search={use_search}): HTTP {he.code} {err_body[:160]}")
        except Exception as e:
            errors.append(f"{model_name}(search={use_search}): {type(e).__name__}: {str(e)[:120]}")
    return {"_gemini_errors": errors}


def diagnose_gemini_and_store() -> Dict[str, Any]:
    """安全診斷端點：回報可用 Gemini 模型、連通測試狀態與本機／雲端報告數（絕不暴露 API Key）"""
    from cloud_store import DATA_DIR, load_cloud_json, load_local_json

    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    local_rpts = load_local_json("research_reports.json", default={}) or {}
    cloud_rpts = load_cloud_json(REDIS_KEY_REPORTS) or {}
    out: Dict[str, Any] = {
        "has_gemini_key": bool(api_key),
        "key_len": len(api_key),
        "data_dir_exists": os.path.isdir(DATA_DIR),
        "local_report_ids": [r.get("id") for r in (local_rpts.get("reports") or []) if isinstance(r, dict)],
        "cloud_report_ids": [r.get("id") for r in (cloud_rpts.get("reports") or []) if isinstance(r, dict)],
        "cloud_deleted_ids": cloud_rpts.get("deleted_ids") or [],
        "models_sample": [],
        "ping_result": None,
    }
    if not api_key:
        return out
    try:
        m_url = f"https://generativelanguage.googleapis.com/v1beta/models?key={urllib.parse.quote(api_key)}"
        with urllib.request.urlopen(urllib.request.Request(m_url), timeout=10, context=SSL_CTX) as resp:
            mdata = json.loads(resp.read().decode("utf-8"))
        out["models_sample"] = [
            m.get("name", "").replace("models/", "")
            for m in (mdata.get("models") or [])
            if any(k in (m.get("name") or "").lower() for k in ("flash", "pro", "gemini-4"))
            and not any(x in (m.get("name") or "").lower() for x in ("image", "tts", "embedding", "aqa"))
        ][:20]
        out["custom_model"] = (os.environ.get("GEMINI_MODEL") or "").strip() or None
    except urllib.error.HTTPError as he:
        out["models_error"] = f"HTTP {he.code}: {he.read(240).decode('utf-8', errors='replace')}"
    except Exception as e:
        out["models_error"] = f"{type(e).__name__}: {e}"

    for test_model in ("gemini-flash-latest", "gemini-3-flash-preview", "gemini-3.1-flash-lite"):
        p_url = f"https://generativelanguage.googleapis.com/v1beta/models/{test_model}:generateContent?key={urllib.parse.quote(api_key)}"
        payload = json.dumps({
            "contents": [{"parts": [{"text": "Reply with OK"}]}],
            "generationConfig": {"maxOutputTokens": 16},
        }).encode("utf-8")
        try:
            req = urllib.request.Request(p_url, data=payload, method="POST", headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=12, context=SSL_CTX) as resp:
                pdata = json.loads(resp.read().decode("utf-8"))
            txt = (((pdata.get("candidates") or [{}])[0].get("content") or {}).get("parts") or [{}])[0].get("text", "")
            out["ping_result"] = {"model": test_model, "ok": True, "reply": txt[:40]}
            break
        except urllib.error.HTTPError as he:
            out["ping_result"] = {"model": test_model, "ok": False, "error": f"HTTP {he.code}: {he.read(240).decode('utf-8', errors='replace')}"}
        except Exception as e:
            out["ping_result"] = {"model": test_model, "ok": False, "error": f"{type(e).__name__}: {e}"}
    return out


def _build_antigravity_prompt(
    report_id: str,
    sources: List[Dict[str, Any]],
    focus_question: str,
    user_notes: str,
) -> str:
    lines = [
        f"請幫我針對光通訊產業研究任務（ID: {report_id}）撰寫一份更深度的《光通訊產業前景影響性研究報告》，並更新發布到 optical-interconnect-weekly 網頁：",
    ]
    if focus_question:
        lines.append(f"- 分析焦點：{focus_question}")
    if user_notes:
        lines.append(f"- 補充筆記：{user_notes[:400]}")
    lines.append("- 指定分析新聞與連結：")
    for idx, s in enumerate(sources, 1):
        lines.append(f"  {idx}. [{s.get('category_name','')}] {s.get('title','')} ({s.get('source','')}, {s.get('published_date','')}) - {s.get('link','')}")
    return "\n".join(lines)


def generate_impact_research_report(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    主進入點：接收前端送來的勾選新聞 IDs、外部連結清單、焦點問題與補充筆記，
    立即產出完整光通訊產業前景影響研究報告並寫入雲端報告庫與 Antigravity 佇列。
    """
    selected_ids = [str(x).strip() for x in (payload.get("selected_ids") or []) if str(x).strip()]
    selected_inline = payload.get("selected_items") or []
    urls = _parse_urls(payload.get("urls") or "")
    focus_question = str(payload.get("focus_question") or "").strip()[:400]
    user_notes = str(payload.get("notes") or "").strip()[:6000]
    queue_for_antigravity = bool(payload.get("queue_for_antigravity", True))

    if not selected_ids and not selected_inline and not urls and not user_notes:
        return {"ok": False, "error": "請至少輸入一個新聞連結、勾選至少一則蒐集新聞，或填寫補充內容。"}

    sources = _resolve_inputs(selected_ids, selected_inline, urls)
    if not sources and user_notes:
        cat_id = classify_category(focus_question or user_notes[:80], user_notes)
        sources = [{
            "id": "note_" + hashlib.sha1(user_notes.encode("utf-8")).hexdigest()[:8],
            "input_type": "note",
            "title": focus_question or "使用者輸入之光通訊產業筆記",
            "bullet": format_executive_bullet(focus_question or user_notes[:80]),
            "snippet": user_notes[:320],
            "body_excerpt": user_notes[:2400],
            "link": "",
            "source": "自訂筆記",
            "published_date": now_taipei().strftime("%Y-%m-%d"),
            "category": cat_id,
            "category_name": CATEGORY_MAP[cat_id]["name"],
            "entities": [e["name"] for e in extract_entities(user_notes)[:6]],
            "tech_tags": extract_tech_tags(user_notes),
            "metrics": extract_numbers_and_timelines(user_notes),
            "fetch_status": "ok",
        }]

    if not sources:
        return {"ok": False, "error": "無法解析輸入的新聞 ID 或連結，請確認後重試。"}

    ai_report = _gemini_generate_report(sources, focus_question, user_notes)
    gemini_errors: List[str] = []
    if isinstance(ai_report, dict) and "_gemini_errors" in ai_report:
        gemini_errors = ai_report.get("_gemini_errors") or []
        ai_report = None
    analysis = ai_report if ai_report else _build_rule_based_report(sources, focus_question, user_notes)
    if gemini_errors:
        analysis["ai_fallback_errors"] = gemini_errors[:5]

    ts_compact = now_taipei().strftime("%Y%m%d-%H%M%S")
    rid = f"opt_rpt_{ts_compact}_{hashlib.sha1((analysis['report_title'] + ts_compact).encode('utf-8')).hexdigest()[:6]}"
    created_at = now_str()

    # 精簡 source body 以控制 JSON 體積
    saved_sources = []
    for s in sources:
        saved_sources.append({
            "id": s.get("id", ""),
            "input_type": s.get("input_type", "collected"),
            "title": s.get("title", ""),
            "bullet": s.get("bullet", ""),
            "snippet": (s.get("snippet") or "")[:360],
            "link": s.get("link", ""),
            "source": s.get("source", ""),
            "published_date": s.get("published_date", ""),
            "category": s.get("category", "module"),
            "category_name": s.get("category_name", ""),
            "entities": s.get("entities") or [],
            "tech_tags": s.get("tech_tags") or [],
            "metrics": s.get("metrics") or [],
            "fetch_status": s.get("fetch_status", "ok"),
            "fetch_note": s.get("fetch_note", ""),
        })

    ag_prompt = _build_antigravity_prompt(rid, saved_sources, focus_question, user_notes)

    report_doc = {
        "id": rid,
        "created_at": created_at,
        "updated_at": created_at,
        "focus_question": focus_question,
        "notes_preview": user_notes[:400],
        "source_count": len(saved_sources),
        "url_count": sum(1 for s in saved_sources if s.get("input_type") == "url"),
        "collected_count": sum(1 for s in saved_sources if s.get("input_type") == "collected"),
        "queue_status": "queued_for_upgrade" if queue_for_antigravity else "completed",
        "antigravity_prompt": ag_prompt,
        "sources": saved_sources,
        **analysis,
    }

    # 持久化至研究報告庫
    reports_store = load_store("research_reports.json", REDIS_KEY_REPORTS, default={"reports": []})
    reports_list = [r for r in (reports_store.get("reports") or []) if isinstance(r, dict) and r.get("id") != rid]
    reports_list.insert(0, report_doc)
    reports_payload = {
        "ok": True,
        "updated_at": created_at,
        "reports": reports_list[:40],
    }
    persist_rpt = save_store("research_reports.json", REDIS_KEY_REPORTS, reports_payload)

    # 同步記錄至 Antigravity 深度精修佇列
    if queue_for_antigravity:
        queue_store = load_store("research_queue.json", REDIS_KEY_QUEUE, default={"requests": []})
        reqs = list(queue_store.get("requests") or [])
        reqs.insert(0, {
            "id": rid,
            "created_at": created_at,
            "status": "generated_cloud_ai" if str(analysis.get("engine") or "").startswith("gemini-") else "pending_antigravity_upgrade",
            "report_title": analysis.get("report_title", ""),
            "focus_question": focus_question,
            "notes": user_notes[:3000],
            "sources": [
                {
                    "title": s.get("title", ""),
                    "link": s.get("link", ""),
                    "source": s.get("source", ""),
                    "category": s.get("category_name", ""),
                    "body_excerpt": (s.get("body_excerpt") or s.get("snippet") or "")[:1200],
                }
                for s in sources
            ],
        })
        save_store("research_queue.json", REDIS_KEY_QUEUE, {"updated_at": created_at, "requests": reqs[:50]})

    return {
        "ok": True,
        "report": report_doc,
        "persist": persist_rpt,
    }


def list_research_reports() -> Dict[str, Any]:
    """合併本機（Antigravity 精修發布）與雲端 Redis（手機即時產出）報告，同 ID 取 updated_at 較新者，並尊重刪除清單"""
    from cloud_store import load_cloud_json, load_local_json

    local_store = load_local_json("research_reports.json", default={}) or {}
    cloud_store = load_cloud_json(REDIS_KEY_REPORTS) or {}
    deleted_ids = set(
        (cloud_store.get("deleted_ids") or []) + (local_store.get("deleted_ids") or [])
    )

    by_id: Dict[str, Dict[str, Any]] = {}
    for src in (local_store.get("reports") or [], cloud_store.get("reports") or []):
        for r in src:
            if not isinstance(r, dict) or not r.get("id"):
                continue
            rid = r["id"]
            if rid in deleted_ids:
                continue
            prev = by_id.get(rid)
            if not prev or str(r.get("updated_at") or r.get("created_at") or "") >= str(prev.get("updated_at") or prev.get("created_at") or ""):
                by_id[rid] = r

    merged = sorted(
        by_id.values(),
        key=lambda x: str(x.get("updated_at") or x.get("created_at") or ""),
        reverse=True,
    )[:50]
    queue_store = load_store("research_queue.json", REDIS_KEY_QUEUE, default={"requests": []})
    latest_ts = max(
        str(local_store.get("updated_at") or ""),
        str(cloud_store.get("updated_at") or ""),
    ) or now_str()
    return {
        "ok": True,
        "updated_at": latest_ts,
        "has_gemini_key": bool((os.environ.get("GEMINI_API_KEY") or "").strip()),
        "reports": merged,
        "queue": queue_store.get("requests") or [],
    }


def delete_research_report(report_id: str) -> Dict[str, Any]:
    rid = str(report_id or "").strip()
    if not rid:
        return {"ok": False, "error": "缺少報告 ID"}
    reports_store = load_store("research_reports.json", REDIS_KEY_REPORTS, default={"reports": []})
    before = list(reports_store.get("reports") or [])
    after = [r for r in before if isinstance(r, dict) and r.get("id") != rid]
    deleted_ids = list(dict.fromkeys(list(reports_store.get("deleted_ids") or []) + [rid]))[:200]
    updated = now_str()
    save_store(
        "research_reports.json",
        REDIS_KEY_REPORTS,
        {"ok": True, "updated_at": updated, "reports": after, "deleted_ids": deleted_ids},
    )
    return {"ok": True, "deleted": len(before) - len(after), "remaining": len(after)}
