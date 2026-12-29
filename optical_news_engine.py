#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
光通訊產業每日多源新聞擷取引擎 (Optical Interconnect Daily News Engine)
==========================================================================
支援每日 4 次定時自動更新（08:00 / 12:00 / 18:00 / 22:00 台北時間）與手機即時手動更新：
1. Google News RSS（繁中 zh-TW、簡中 zh-CN、英文 en-US）精準覆蓋六大類別
2. 鉅亨網 Cnyes 即時新聞 API（台股／美股光通訊與矽光子動態）
3. 自動去重、光通訊相關性過濾、六大類別分類、實體／規格／時程擷取、執行摘要格式化
4. 保留近 60 天完整每日新聞池，確保每週一 08:00 彙整上週重點絕無遺漏！
"""

import concurrent.futures
import datetime
import email.utils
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
import xml.etree.ElementTree as ET
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from cloud_store import (
    REDIS_KEY_DAILY,
    REDIS_KEY_STATUS,
    TZ_TAIPEI,
    load_store,
    now_str,
    now_taipei,
    save_store,
)
from optical_taxonomy import (
    CATEGORIES,
    CATEGORY_MAP,
    CATEGORY_ORDER,
    build_fallback_brief,
    classify_category,
    clean_headline_title,
    extract_entities,
    extract_numbers_and_timelines,
    extract_tech_tags,
    format_executive_bullet,
    is_optical_relevant,
    is_redundant_snippet,
)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/xml, application/rss+xml, application/json, text/html;q=0.9, */*;q=0.8",
}
SSL_CTX = ssl._create_unverified_context()

# 六大類別精準多語系 Google News RSS 查詢矩陣
RSS_QUERIES: List[Dict[str, str]] = [
    # 1. 終端客戶（雷射供應與AI雲端需求）
    {"cat": "end_customer", "lang": "zh-TW", "gl": "TW", "q": "(AWS OR Oracle OR NVIDIA OR 輝達 OR Google OR Meta OR 微軟 OR Broadcom) (光互連 OR 光通訊 OR 矽光子 OR CPO OR 雷射) when:7d"},
    {"cat": "end_customer", "lang": "en-US", "gl": "US", "q": "(AWS OR Oracle OR NVIDIA OR Broadcom OR Meta OR Google OR Microsoft) (\"optical interconnect\" OR \"silicon photonics\" OR \"co-packaged optics\" OR \"CW laser\") when:7d"},

    # 2. 主動元件（高功率光源與VCSEL）
    {"cat": "active", "lang": "zh-TW", "gl": "TW", "q": "(聯亞 OR 光環 OR 全新 OR 華星光 OR 源杰 OR 磷化銦 OR \"CW Laser\" OR VCSEL OR PCSEL OR EML OR 雷射晶片) (光通訊 OR 矽光子 OR 雷射 OR 光源) when:7d"},
    {"cat": "active", "lang": "zh-CN", "gl": "CN", "q": "(源杰科技 OR 长光华芯 OR 仕佳光子 OR 磷化铟 OR EML OR CW激光器 OR VCSEL) 光通信 when:7d"},
    {"cat": "active", "lang": "en-US", "gl": "US", "q": "(Lumentum OR Coherent OR AXT OR \"CW laser\" OR \"indium phosphide\" OR EML OR VCSEL) (optical OR photonics OR AI) when:7d"},

    # 3. 被動元件（FAU 與高精度光學件）
    {"cat": "passive", "lang": "zh-TW", "gl": "TW", "q": "(光聖 OR 上詮 OR 波若威 OR 聯光通 OR 先進光 OR 天孚 OR FAU OR \"V-Groove\" OR 光纖陣列 OR MPO OR 空芯光纖) (光通訊 OR CPO OR 矽光子 OR 光學) when:7d"},
    {"cat": "passive", "lang": "zh-CN", "gl": "CN", "q": "(天孚通信 OR 太辰光 OR 光纤阵列 OR FAU OR MPO OR 空芯光纤) (CPO OR 光模块 OR 光通信) when:7d"},
    {"cat": "passive", "lang": "en-US", "gl": "US", "q": "(Corning OR \"fiber array\" OR FAU OR \"hollow-core fiber\" OR \"optical circuit switch\" OR MPO) (AI OR datacenter OR CPO) when:7d"},

    # 4. 光引擎與光模組（3.2T / 6.4T 進展）
    {"cat": "module", "lang": "zh-TW", "gl": "TW", "q": "(CPO OR NPO OR LPO OR 矽光子 OR 光引擎 OR 光模組 OR 1.6T OR 3.2T OR 6.4T OR 聯鈞 OR 眾達 OR 訊芯 OR 中際旭創 OR 新易盛) when:7d"},
    {"cat": "module", "lang": "zh-CN", "gl": "CN", "q": "(中际旭创 OR 新易盛 OR 光引擎 OR 1.6T OR 3.2T OR 6.4T OR NPO OR CPO OR 硅光) 光模块 when:7d"},
    {"cat": "module", "lang": "en-US", "gl": "US", "q": "(\"optical transceiver\" OR \"optical engine\" OR \"1.6T\" OR \"3.2T\" OR \"6.4T\" OR \"Ayar Labs\" OR \"Lightmatter\" OR \"Celestial AI\" OR Fabrinet OR Marvell) (optical OR CPO OR NPO OR photonics) when:7d"},

    # 5. 製造與檢測（高功測試與晶粒測試）
    {"cat": "testing", "lang": "zh-TW", "gl": "TW", "q": "(閎康 OR 光焱 OR 旺矽 OR 穎崴 OR 致茂 OR 惠特 OR Keysight OR 是德 OR \"200G/lane\" OR 光電測試 OR 晶粒測試 OR 光耦合 OR 探針卡) (矽光子 OR CPO OR 光通訊 OR 測試) when:14d"},
    {"cat": "testing", "lang": "zh-CN", "gl": "CN", "q": "(硅光测试 OR 光电测试 OR 耦合设备 OR 晶圆测试 OR ficonTEC OR 是德科技) (CPO OR 光模块 OR 硅光) when:14d"},
    {"cat": "testing", "lang": "en-US", "gl": "US", "q": "(Keysight OR ficonTEC OR EXFO OR Viavi OR FormFactor OR Teradyne OR Advantest OR \"wafer-level\" OR \"die-level\" OR \"active alignment\") (\"silicon photonics\" OR \"optical transceiver\" OR CPO OR \"224G\") when:14d"},

    # 6. 市場與技術（需求預測與供應鏈布局）
    {"cat": "market", "lang": "zh-TW", "gl": "TW", "q": "(TrendForce OR 集邦 OR 資策會 OR MIC OR 工研院 OR LightCounting OR Yole OR 矽光子聯盟 OR 非中供應鏈 OR 出口管制) (光通訊 OR CPO OR NPO OR 矽光子 OR 光模組) when:14d"},
    {"cat": "market", "lang": "en-US", "gl": "US", "q": "(TrendForce OR LightCounting OR Yole OR Omdia OR OFC OR ECOC OR SEMICON) (\"optical transceiver\" OR \"co-packaged optics\" OR \"silicon photonics\" OR \"optical interconnect\" OR \"AI optics\") when:14d"},
]

SCHEDULE_SLOTS = ["08:00", "12:00", "18:00", "22:00"]


def _strip_html(raw: str) -> str:
    txt = html.unescape(raw or "")
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = re.sub(r"\s+", " ", txt).strip()
    return txt


def _make_item_id(title: str, link: str) -> str:
    norm = re.sub(r"[\W_]+", "", (title or "").lower())[:64]
    h = hashlib.sha1(f"{norm}|{(link or '')[:120]}".encode("utf-8")).hexdigest()[:12]
    return f"opt_{h}"


def _parse_pub_dt(pub_str: str) -> datetime.datetime:
    if pub_str:
        try:
            dt = email.utils.parsedate_to_datetime(pub_str)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            return dt.astimezone(TZ_TAIPEI)
        except Exception:
            pass
    return now_taipei()


def _fetch_google_news_rss(qcfg: Dict[str, str], timeout: int = 10) -> List[Dict[str, Any]]:
    lang = qcfg["lang"]
    gl = qcfg["gl"]
    ceid = f"{gl}:{lang}"
    q_enc = urllib.parse.quote(qcfg["q"])
    url = f"https://news.google.com/rss/search?q={q_enc}&hl={lang}&gl={gl}&ceid={ceid}"
    req = urllib.request.Request(url, headers=HEADERS)
    items: List[Dict[str, Any]] = []
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            xml_bytes = resp.read()
        root = ET.fromstring(xml_bytes)
        for node in root.findall(".//item")[:14]:
            raw_title = (node.findtext("title") or "").strip()
            link = (node.findtext("link") or "").strip()
            pub_raw = (node.findtext("pubDate") or "").strip()
            desc = _strip_html(node.findtext("description") or "")
            src_el = node.find("source")
            src_name = (src_el.text or "").strip() if src_el is not None and src_el.text else ""

            clean_t, parsed_src = clean_headline_title(raw_title)
            source = src_name or parsed_src or "Google News"
            if not clean_t or not link:
                continue

            ok, rel_score = is_optical_relevant(clean_t, desc)
            if not ok:
                continue

            pub_dt = _parse_pub_dt(pub_raw)
            cat_id = classify_category(clean_t, desc, hint_cat=qcfg["cat"])
            ents = extract_entities(f"{clean_t} {desc}")
            tags = extract_tech_tags(f"{clean_t} {desc}")
            nums = extract_numbers_and_timelines(f"{clean_t} {desc}")
            bullet = format_executive_bullet(clean_t, desc, ents)

            item_obj: Dict[str, Any] = {
                "id": _make_item_id(clean_t, link),
                "title": clean_t,
                "bullet": bullet,
                "snippet": desc[:420],
                "link": link,
                "source": source,
                "lang": lang,
                "category": cat_id,
                "category_name": CATEGORY_MAP[cat_id]["name"],
                "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "published_date": pub_dt.strftime("%Y-%m-%d"),
                "collected_at": now_str(),
                "entities": [e["name"] for e in ents[:5]],
                "tickers": [e["ticker"] for e in ents[:5]],
                "tech_tags": tags,
                "metrics": nums,
                "relevance": rel_score,
            }
            item_obj["brief"] = build_fallback_brief(item_obj)
            items.append(item_obj)
    except Exception:
        pass
    return items


def _fetch_cnyes_optical(timeout: int = 8) -> List[Dict[str, Any]]:
    """抓取鉅亨網台股／美股即時新聞並篩選光通訊相關條目"""
    endpoints = [
        "https://api.cnyes.com/media/api/v1/newslist/category/tw_stock?limit=30",
        "https://api.cnyes.com/media/api/v1/newslist/category/us_stock?limit=30",
    ]
    out: List[Dict[str, Any]] = []
    for ep in endpoints:
        try:
            req = urllib.request.Request(ep, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            rows = ((payload.get("items") or {}).get("data") or [])
            for row in rows:
                title = _strip_html(row.get("title") or "")
                summary = _strip_html(row.get("summary") or "")
                content_txt = _strip_html(row.get("content") or "")
                if content_txt and len(content_txt) > len(summary) + 60:
                    rich_snippet = f"{summary}\n{content_txt}" if summary and summary[:25] not in content_txt[:120] else content_txt
                else:
                    rich_snippet = summary or content_txt
                nid = row.get("newsId")
                if not title or not nid:
                    continue
                ok, rel_score = is_optical_relevant(title, rich_snippet)
                if not ok:
                    continue
                link = f"https://news.cnyes.com/news/id/{nid}"
                pub_ts = row.get("publishAt")
                if pub_ts:
                    pub_dt = datetime.datetime.fromtimestamp(int(pub_ts), tz=TZ_TAIPEI)
                else:
                    pub_dt = now_taipei()
                cat_id = classify_category(title, rich_snippet)
                ents = extract_entities(f"{title} {rich_snippet}")
                tags = extract_tech_tags(f"{title} {rich_snippet}")
                nums = extract_numbers_and_timelines(f"{title} {rich_snippet}")
                item_obj = {
                    "id": _make_item_id(title, link),
                    "title": title,
                    "bullet": format_executive_bullet(title, rich_snippet, ents),
                    "snippet": rich_snippet[:900],
                    "link": link,
                    "source": "鉅亨網",
                    "lang": "zh-TW",
                    "category": cat_id,
                    "category_name": CATEGORY_MAP[cat_id]["name"],
                    "published_at": pub_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "published_date": pub_dt.strftime("%Y-%m-%d"),
                    "collected_at": now_str(),
                    "entities": [e["name"] for e in ents[:5]],
                    "tickers": [e["ticker"] for e in ents[:5]],
                    "tech_tags": tags,
                    "metrics": nums,
                    "relevance": rel_score + 2,
                }
                item_obj["brief"] = build_fallback_brief(item_obj)
                out.append(item_obj)
        except Exception:
            continue
    return out


def _title_tokens(title: str) -> set:
    t = re.sub(r"[^\w\u4e00-\u9fff]+", " ", (title or "").lower()).strip()
    # 中文以雙字元組 + 英文單字切分，去重精準度高
    toks = set()
    for part in t.split():
        if re.search(r"[\u4e00-\u9fff]", part):
            for i in range(max(1, len(part) - 1)):
                toks.add(part[i : i + 2])
        elif len(part) >= 2:
            toks.add(part)
    return toks


def _is_duplicate(a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    if a.get("link") and a.get("link") == b.get("link"):
        return True
    ta = _title_tokens(a.get("title", ""))
    tb = _title_tokens(b.get("title", ""))
    if not ta or not tb:
        return False
    inter = len(ta & tb)
    union = len(ta | tb)
    return (inter / max(1, union)) >= 0.62


def _extract_gemini_text(res: Dict[str, Any]) -> str:
    """從 Gemini 回傳結構安全提取非思考（non-thought）文字內容"""
    cands = res.get("candidates") or []
    if not cands:
        return ""
    parts = ((cands[0].get("content") or {}).get("parts") or [])
    non_thought = [p.get("text", "") for p in parts if isinstance(p, dict) and p.get("text") and not p.get("thought")]
    if non_thought:
        return "".join(non_thought).strip()
    return "".join(p.get("text", "") for p in parts if isinstance(p, dict) and p.get("text")).strip()


def _gemini_models_priority() -> List[str]:
    custom_model = (os.environ.get("GEMINI_MODEL") or "").strip()
    models: List[str] = []
    if custom_model:
        models.append(custom_model)
    for m in ("gemini-flash-latest", "gemini-3-flash-preview", "gemini-3.1-flash-lite"):
        if m not in models:
            models.append(m)
    return models


def _call_gemini_batch_briefs(
    api_key: str,
    candidates: List[Dict[str, Any]],
    use_search: bool = False,
    timeout: int = 20,
    fast_mode: bool = False,
) -> int:
    """呼叫 Gemini 3 批次生成結構化三段式多行導讀（內容重點 / 產業鏈影響 / 閱讀建議）"""
    if not candidates:
        return 0
    prompt_rows = []
    for it in candidates:
        raw_snip = it.get("snippet", "")
        clean_snip = "" if is_redundant_snippet(it.get("title", ""), raw_snip, it.get("source", "")) else raw_snip[:600]
        prompt_rows.append({
            "id": it["id"],
            "cat": it.get("category_name", ""),
            "source": it.get("source", ""),
            "lang": it.get("lang", ""),
            "date": it.get("published_date", ""),
            "title": it.get("title", ""),
            "snippet": clean_snip,
            "entities": it.get("entities", [])[:5],
            "tech_tags": it.get("tech_tags", [])[:5],
        })

    search_instruction = (
        "你可以使用 Google Search 查詢這些新聞標題的實際報導細節（公司、產能、製程、金額、時程、關鍵引述），讓摘要具備具體事實與數據。\n"
        if use_search
        else ""
    )

    prompt = (
        "你是資深光通訊與矽光子產業買方分析師。使用者希望在每日新聞清單一眼就看懂每則新聞的實質內容與閱讀價值，再決定要不要點進原文。\n"
        f"{search_instruction}"
        "請針對以下每則新聞，以台灣繁體中文輸出 JSON 物件，每個 id 對應兩個欄位：\n"
        "1. bullet：18~42 字的一句話精煉標題（供每週一週報簡報使用）。\n"
        "2. brief：約 210~310 字、固定分成『三個段落（用換行符號 \\n 分隔）』的高資訊密度導讀，格式嚴格如下：\n"
        "📌 內容重點：（2~3 句，約 90~135 字。講清楚核心事件、背景脈絡、具體廠商與技術規格，若有內文摘要或查到的細節請保留關鍵數據與論點；同時點出文章屬性，例如外電實訊／技術專文／財報法說／美股估值評論／社群觀點。）\n"
        "🔍 產業鏈影響：（1~2 句，約 65~95 字。具體點出這則動態對光通訊上中下游或台美中供應鏈的連動意涵，例如 AI 資料中心光互連、CW Laser／InP、FAU、800G／1.6T／3.2T、CPO／NPO 競爭格局，禁止寫空泛套話。）\n"
        "⭐ 閱讀建議：【必看｜或 值得看｜或 參考｜或 略過｜】（1 句，約 35~65 字。直白告訴讀者值不值得點進原文、點進去能多看到什麼實質資訊；若只是估值評論或老生常談也請誠實標示『參考』或『略過』。）\n"
        "嚴格規範：\n"
        "- 禁止出現『適合關注...的投資人閱讀』這類空泛廢話。\n"
        "- 絕不捏造未出現的具體財務數字、股價或未證實訂單。\n"
        '- 請只輸出純 JSON 物件：{"<id>": {"bullet": "...", "brief": "..."}}\n'
        "不要加 markdown 標記或額外說明。\n"
        f"新聞清單：{json.dumps(prompt_rows, ensure_ascii=False)}"
    )

    gen_cfg: Dict[str, Any] = {
        "temperature": 0.25,
        "maxOutputTokens": 8192,
    }
    if not use_search:
        gen_cfg["responseMimeType"] = "application/json"

    req_payload: Dict[str, Any] = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": gen_cfg,
    }
    if use_search:
        req_payload["tools"] = [{"google_search": {}}]

    body = json.dumps(req_payload, ensure_ascii=False).encode("utf-8")
    models = _gemini_models_priority()
    if fast_mode and "gemini-3.1-flash-lite" in models:
        models = ["gemini-3.1-flash-lite"] + [m for m in models if m != "gemini-3.1-flash-lite"]

    for model_name in models:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={urllib.parse.quote(api_key)}"
        try:
            req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
                res = json.loads(resp.read().decode("utf-8"))
            text = _extract_gemini_text(res)
            text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip())
            m_obj = re.search(r"\{.*\}", text, re.DOTALL)
            if m_obj:
                text = m_obj.group(0)
            mapping = json.loads(text)
            if isinstance(mapping, dict):
                by_id = {it["id"]: it for it in candidates}
                updated_cnt = 0
                for k, v in mapping.items():
                    if k not in by_id:
                        continue
                    if isinstance(v, dict):
                        b_txt = str(v.get("bullet") or "").strip()
                        br_txt = str(v.get("brief") or "").strip()
                        if len(b_txt) >= 8:
                            by_id[k]["bullet"] = b_txt
                            by_id[k]["ai_polished"] = True
                        if len(br_txt) >= 60:
                            by_id[k]["brief"] = br_txt
                            by_id[k]["brief_ai"] = True
                            by_id[k]["brief_version"] = 3 if use_search else 2
                            if use_search:
                                by_id[k]["brief_deep"] = True
                            updated_cnt += 1
                    elif isinstance(v, str) and len(v.strip()) >= 8:
                        by_id[k]["bullet"] = v.strip()
                        by_id[k]["ai_polished"] = True
                if updated_cnt > 0:
                    return updated_cnt
        except Exception:
            continue
    return 0


def _gemini_polish_bullets(
    items: List[Dict[str, Any]],
    max_batches: int = 1,
    batch_size: int = 10,
    grounded_top_n: int = 0,
    fast_mode: bool = False,
) -> None:
    """批次生成結構化多行 AI 導讀（支援排程時對最新焦點啟用 Google Search 查證原文細節）"""
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key or not items:
        return

    # 1. 排程模式：先對最新未深度查證的焦點新聞進行 Google Search 實訊查證（每批 4 則）
    if grounded_top_n > 0:
        need_grounded = [it for it in items if int(it.get("brief_version") or 0) < 3][:grounded_top_n]
        for idx in range(0, len(need_grounded), 4):
            chunk = need_grounded[idx : idx + 4]
            if not chunk:
                break
            _call_gemini_batch_briefs(api_key, chunk, use_search=True, timeout=28)

    # 2. 其餘尚未升級至 v2 結構化三段式導讀的新聞，批次高速升級
    pending = [it for it in items if int(it.get("brief_version") or 0) < 2]
    if not pending:
        return

    for b_idx in range(max_batches):
        candidates = pending[b_idx * batch_size : (b_idx + 1) * batch_size]
        if not candidates:
            break
        ok_cnt = _call_gemini_batch_briefs(
            api_key,
            candidates,
            use_search=False,
            timeout=18,
            fast_mode=fast_mode,
        )
        if ok_cnt <= 0:
            break


def _fetch_cnyes_full_article(link: str, timeout: int = 6) -> str:
    """若為鉅亨網新聞連結，直接呼叫 Cnyes 單篇 API 擷取完整正文（免爬網頁 HTML）"""
    m = re.search(r"news\.cnyes\.com/news/id/(\d+)", link or "")
    if not m:
        return ""
    nid = m.group(1)
    url = f"https://api.cnyes.com/media/api/v1/news/{nid}"
    try:
        req = urllib.request.Request(url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        data = payload.get("data") or {}
        parts = []
        if data.get("summary"):
            parts.append(_strip_html(str(data["summary"])))
        if data.get("content"):
            parts.append(_strip_html(str(data["content"])))
        return "\n".join(p for p in parts if p)[:2600]
    except Exception:
        return ""


def enrich_single_news_deep_brief(news_id: str) -> Dict[str, Any]:
    """針對單一新聞即時透過原文抓取＋Gemini（優先 Google Search，自動回退純推理）產出 4 段深度摘要並寫回雲端庫"""
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key:
        return {"ok": False, "error": "雲端尚未設定 GEMINI_API_KEY，無法執行 AI 全文查證"}
    if not news_id:
        return {"ok": False, "error": "缺少新聞 ID"}

    daily_doc = load_store("daily_news.json", REDIS_KEY_DAILY, default={"items": []})
    items: List[Dict[str, Any]] = list(daily_doc.get("items") or [])
    target: Optional[Dict[str, Any]] = None
    for it in items:
        if it.get("id") == news_id:
            target = it
            break
    if not target:
        return {"ok": False, "error": "找不到指定新聞"}

    # 1. 優先嘗試取得真實原文段落（鉅亨網 API / 一般直連網頁）
    article_excerpt = ""
    link = str(target.get("link") or "")
    if "news.cnyes.com/news/id/" in link:
        article_excerpt = _fetch_cnyes_full_article(link, timeout=6)
    elif link.startswith("http") and "news.google.com" not in link:
        try:
            from impact_research_engine import fetch_article_from_url
            art = fetch_article_from_url(link, timeout=7)
            article_excerpt = (art.get("body_excerpt") or art.get("snippet") or "")[:2200]
        except Exception:
            pass

    raw_snip = target.get("snippet") or ""
    clean_snip = "" if is_redundant_snippet(target.get("title", ""), raw_snip, target.get("source", "")) else raw_snip[:900]

    base_prompt = (
        "你是資深光通訊與矽光子產業買方研究員。請針對以下新聞，以台灣繁體中文寫出約 300~440 字的『深度閱讀前導摘要』，"
        "讓讀者不點開原文也能掌握核心脈絡、技術重點與供應鏈意涵，並明確判斷值不值得點進原文。\n"
        f"- 新聞標題：{target.get('title', '')}\n"
        f"- 媒體來源：{target.get('source', '')}\n"
        f"- 發布日期：{target.get('published_date', '')}\n"
        f"- 產業類別：{target.get('category_name', '')}\n"
        f"- 既有摘要：{clean_snip or '（RSS 僅提供標題）'}\n"
        f"- 原文擷取：{article_excerpt or '（無法直接抓全文，請結合搜尋查證或光通訊產業知識深度解析）'}\n\n"
        "請嚴格依照以下 4 個段落格式輸出純文字（不要加 markdown 標題符號或程式碼區塊，每段換行）：\n"
        "📌 報導核心與重點：（3~4 句，拆解這篇報導的核心事實、公司動作、具體數據／規格／時程或作者核心論點；若有原文擷取或搜尋到的數據請優先呈現）\n"
        "🧩 技術與產業脈絡：（2 句，說明這件事在 800G／1.6T／3.2T、CPO／NPO、CW Laser／InP、FAU 或矽光晶圓製程演進中扮演的關鍵角色）\n"
        "🔍 供應鏈影響對象：（2 句，具體點名可能受惠或承壓的台廠／美廠／陸廠供應鏈環節，例如聯亞、光聖、上詮、波若威、華星光、台積電 COUPE、Lumentum、Coherent、天孚、中際旭創等）\n"
        "⭐ 閱讀建議：【必看｜或 值得看｜或 參考｜或 略過｜】（1 句直白結論：值不值得點原文，以及原文預期還提供哪些細節或圖表）\n"
        "規則：絕不捏造查無實據的財務數字、股價或未證實訂單；若沒有原文內文且未取得搜尋片段，請誠實以『依標題與光通訊產業脈絡深度解析』角度撰寫。"
    )

    deep_text = ""
    used_model = ""
    used_grounding = False
    last_err = ""
    models = _gemini_models_priority()

    # 優先嘗試 Google Search Grounding（若免費方案或部分模型不支援 400/403/429，立即自動回退純推理模式，絕不卡失敗）
    attempts: List[Tuple[str, bool]] = []
    for m in models[:2]:
        attempts.append((m, True))
    for m in models:
        attempts.append((m, False))

    for model_name, use_search in attempts:
        req_payload: Dict[str, Any] = {
            "contents": [{"parts": [{"text": base_prompt}]}],
            "generationConfig": {"temperature": 0.25, "maxOutputTokens": 2048},
        }
        if use_search:
            req_payload["tools"] = [{"google_search": {}}]
        body = json.dumps(req_payload, ensure_ascii=False).encode("utf-8")
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={urllib.parse.quote(api_key)}"
        try:
            req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=18, context=SSL_CTX) as resp:
                res = json.loads(resp.read().decode("utf-8"))
            txt = _extract_gemini_text(res)
            txt = re.sub(r"^```[a-zA-Z]*\s*|\s*```$", "", txt.strip()).strip()
            if len(txt) >= 80:
                deep_text = txt
                used_model = model_name
                used_grounding = use_search
                break
        except urllib.error.HTTPError as he:
            last_err = f"{model_name}(search={use_search}): HTTP {he.code}"
            continue
        except Exception as ex:
            last_err = f"{model_name}(search={use_search}): {type(ex).__name__}"
            continue

    if not deep_text:
        return {"ok": False, "error": f"AI 深度解析暫時無法取得結果（{last_err or '連線異常'}），請稍後再試"}

    target["brief"] = deep_text
    target["brief_ai"] = True
    target["brief_deep"] = True
    target["brief_grounded"] = bool(used_grounding or article_excerpt)
    target["brief_version"] = 3
    target["brief_model"] = used_model
    target["brief_updated_at"] = now_str()

    daily_doc["items"] = items
    save_store("daily_news.json", REDIS_KEY_DAILY, daily_doc)
    return {"ok": True, "item": target, "model": used_model, "grounded": target["brief_grounded"]}


def infer_schedule_slot(trigger: str = "manual") -> str:
    if trigger == "manual":
        return "manual"
    if trigger in ("08:00", "12:00", "18:00", "22:00", "monday-weekly"):
        return trigger
    h = now_taipei().hour
    # 00:00~05:59 為隔日凌晨延遲補跑，歸為 late-night，絕不誤把當日未來的 22:00 標成已完成！
    if 0 <= h < 6:
        return "late-night"
    if 6 <= h < 10:
        return "08:00"
    if 10 <= h < 15:
        return "12:00"
    if 15 <= h < 20:
        return "18:00"
    return "22:00"


def crawl_and_merge_daily_news(
    trigger: str = "manual",
    max_days_keep: int = 60,
    polish_with_ai: bool = True,
    fast_cloud_cron: bool = False,
) -> Dict[str, Any]:
    """執行即時多源光通訊新聞爬取，與歷史每日新聞池合併去重並持久化"""
    started = now_str()
    existing_doc = load_store("daily_news.json", REDIS_KEY_DAILY, default={"items": []})
    existing_items: List[Dict[str, Any]] = list(existing_doc.get("items") or [])

    fetched: List[Dict[str, Any]] = []
    req_timeout = 6 if (trigger == "manual" or fast_cloud_cron) else 10
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        futs = [ex.submit(_fetch_google_news_rss, qcfg, req_timeout) for qcfg in RSS_QUERIES]
        futs.append(ex.submit(_fetch_cnyes_optical, req_timeout))
        for f in concurrent.futures.as_completed(futs):
            try:
                fetched.extend(f.result() or [])
            except Exception:
                pass

    # 依時間與相關性排序（繁中優先、越新越前）
    fetched.sort(
        key=lambda x: (
            x.get("published_at", ""),
            1 if x.get("lang") == "zh-TW" else (0.5 if x.get("lang") == "zh-CN" else 0),
            x.get("relevance", 0),
        ),
        reverse=True,
    )

    merged: List[Dict[str, Any]] = []
    # 先保留新抓到的較佳條目，再補回既存條目
    new_count = 0
    existing_ids = {it.get("id") for it in existing_items}

    # 先放既存條目（保留已被 AI 精煉過的 bullet），若有更新資訊則不重複
    pool = existing_items + fetched
    # 為了讓已升級深度導讀／v2 多行導讀／精煉標題或繁中版本優先保留
    pool.sort(
        key=lambda x: (
            x.get("published_at", ""),
            int(x.get("brief_version") or (1 if x.get("brief_ai") else 0)),
            1 if x.get("ai_polished") else 0,
            2 if x.get("lang") == "zh-TW" else (1 if x.get("lang") == "zh-CN" else 0),
            x.get("relevance", 0),
        ),
        reverse=True,
    )

    cutoff_date = (now_taipei() - datetime.timedelta(days=max_days_keep)).strftime("%Y-%m-%d")
    for it in pool:
        if (it.get("published_date") or "") < cutoff_date:
            continue
        if any(_is_duplicate(it, kept) for kept in merged):
            continue
        if not it.get("brief"):
            it["brief"] = build_fallback_brief(it)
        if it.get("id") not in existing_ids:
            new_count += 1
        merged.append(it)

    merged.sort(key=lambda x: (x.get("published_at", ""), x.get("relevance", 0)), reverse=True)
    merged = merged[:600]

    if polish_with_ai:
        if trigger == "manual" or fast_cloud_cron:
            # 手動更新或 Vercel Cron（60s 限制）：改用高速模型跑 1 批，確保 15 秒內穩健完成不逾時
            b_sz = 8 if fast_cloud_cron else 10
            _gemini_polish_bullets(merged, max_batches=1, batch_size=b_sz, grounded_top_n=0, fast_mode=True)
        else:
            # 排程／CLI（GitHub Actions 充裕時間）對最新 8 則做 Google Search 實訊查證，再批次補齊 60 則三段式導讀
            _gemini_polish_bullets(merged, max_batches=4, batch_size=15, grounded_top_n=8)

    # 統計各類別篇數
    by_cat_counts = {cid: 0 for cid in CATEGORY_ORDER}
    today_str = now_taipei().strftime("%Y-%m-%d")
    today_count = 0
    for it in merged:
        cid = it.get("category") if it.get("category") in CATEGORY_MAP else "module"
        by_cat_counts[cid] += 1
        if it.get("published_date") == today_str:
            today_count += 1

    updated_ts = now_str()
    slot = infer_schedule_slot(trigger)
    daily_payload = {
        "ok": True,
        "updated_at": updated_ts,
        "last_trigger": trigger,
        "last_slot": slot,
        "fetched_raw_count": len(fetched),
        "new_added_count": new_count,
        "total_count": len(merged),
        "today_count": today_count,
        "category_counts": by_cat_counts,
        "categories": CATEGORIES,
        "items": merged,
    }
    persist_daily = save_store("daily_news.json", REDIS_KEY_DAILY, daily_payload)

    # 更新排程執行日誌（追蹤 08:00 / 12:00 / 18:00 / 22:00 每日 4 檔是否皆確實執行）
    status_doc = load_store("update_status.json", REDIS_KEY_STATUS, default={"history": [], "today_slots": {}})
    today_slots = status_doc.get("today_slots") or {}
    if today_slots.get("date") != today_str:
        today_slots = {"date": today_str, "slots": {}}
    slots_map = today_slots.get("slots") or {}
    if slot in SCHEDULE_SLOTS:
        slots_map[slot] = {
            "status": "ok",
            "executed_at": updated_ts,
            "fetched": len(fetched),
            "new_added": new_count,
        }
    today_slots["slots"] = slots_map

    history = list(status_doc.get("history") or [])
    history.insert(0, {
        "time": updated_ts,
        "started_at": started,
        "trigger": trigger,
        "slot": slot,
        "fetched": len(fetched),
        "new_added": new_count,
        "total": len(merged),
    })
    status_payload = {
        "updated_at": updated_ts,
        "last_trigger": trigger,
        "last_slot": slot,
        "schedule_slots": SCHEDULE_SLOTS,
        "today_slots": today_slots,
        "history": history[:40],
        "persist": persist_daily,
    }
    save_store("update_status.json", REDIS_KEY_STATUS, status_payload)

    return {
        "daily": daily_payload,
        "status": status_payload,
    }


if __name__ == "__main__":
    trig = sys.argv[1] if len(sys.argv) > 1 else "cli"
    res = crawl_and_merge_daily_news(trigger=trig)
    d = res["daily"]
    print(
        f"[{d['updated_at']}] Trigger={trig} | Fetched={d['fetched_raw_count']} | "
        f"New={d['new_added_count']} | Total={d['total_count']} | Cats={d['category_counts']}"
    )
