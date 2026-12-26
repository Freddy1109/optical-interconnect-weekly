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
                rich_snippet = summary if len(summary) >= 80 else (content_txt or summary)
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
                    "snippet": rich_snippet[:550],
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


def _gemini_polish_bullets(items: List[Dict[str, Any]], max_batches: int = 1, batch_size: int = 24) -> None:
    """若環境變數設有 GEMINI_API_KEY，批次生成繁體中文『一句話重點 (bullet)』＋『3~4 行多行導讀簡述 (brief)』"""
    api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if not api_key or not items:
        return

    # 優先處理尚未具備 AI 多行簡述（brief_ai）的最新新聞
    pending = [it for it in items if not it.get("brief_ai")]
    if not pending:
        return

    custom_model = (os.environ.get("GEMINI_MODEL") or "").strip()
    models: List[str] = []
    if custom_model:
        models.append(custom_model)
    for m in ("gemini-flash-latest", "gemini-3-flash-preview", "gemini-3.1-flash-lite"):
        if m not in models:
            models.append(m)

    for b_idx in range(max_batches):
        candidates = pending[b_idx * batch_size : (b_idx + 1) * batch_size]
        if not candidates:
            break
        prompt_rows = []
        for it in candidates:
            raw_snip = it.get("snippet", "")
            clean_snip = "" if is_redundant_snippet(it.get("title", ""), raw_snip, it.get("source", "")) else raw_snip[:320]
            prompt_rows.append({
                "id": it["id"],
                "cat": it.get("category_name", ""),
                "source": it.get("source", ""),
                "lang": it.get("lang", ""),
                "title": it.get("title", ""),
                "snippet": clean_snip,
                "entities": it.get("entities", [])[:4],
                "tech_tags": it.get("tech_tags", [])[:4],
            })

        prompt = (
            "你是資深光通訊與矽光子產業研究分析師。請針對以下每則新聞，以台灣繁體中文輸出兩個欄位：\n"
            "1. bullet：18~42 字的一句話精煉標題（供每週一 Executive Summary 簡報使用，保留關鍵廠商／規格／金額／時程，去除媒體冗詞）。\n"
            "2. brief：115~185 字的 3~4 句內容簡述（供使用者在每日新聞清單快速判斷『這篇值不值得點進去讀』）。\n"
            "   brief 撰寫要求：\n"
            "   - 第一～二句：清楚說明這則新聞或文章的核心主題、事件脈絡、涉及的關鍵廠商與光通訊技術規格（若是英文或簡體來源，請自然轉寫成流暢繁中，並可註明文章類型如『外電報導』、『估值評論』、『技術專文』、『法說／盤面消息』）。\n"
            "   - 第三～四句：點出這則內容對光通訊供應鏈（如 AI 資料中心需求、CW Laser／InP、FAU、800G／1.6T／CPO 演進或台美中競爭格局）的觀察重點，以及適合哪類關注點點閱。\n"
            "   - 嚴格誠實：絕不捏造標題與摘要中沒有的具體金額、股價、營收數字或未經證實之訂單；若資訊僅來自標題，清楚拆解文章主旨與產業脈絡即可。\n"
            "請只輸出純 JSON 物件，格式嚴格為：\n"
            '{"<id>": {"bullet": "...", "brief": "..."}}\n'
            "不要加任何 markdown 標記或額外說明。\n"
            f"新聞清單：{json.dumps(prompt_rows, ensure_ascii=False)}"
        )
        body = json.dumps({
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": 0.25,
                "maxOutputTokens": 8192,
                "responseMimeType": "application/json",
            },
        }).encode("utf-8")

        batch_ok = False
        for model_name in models:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={urllib.parse.quote(api_key)}"
            try:
                req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=22, context=SSL_CTX) as resp:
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
                            if len(br_txt) >= 35:
                                by_id[k]["brief"] = br_txt
                                by_id[k]["brief_ai"] = True
                                updated_cnt += 1
                        elif isinstance(v, str) and len(v.strip()) >= 8:
                            by_id[k]["bullet"] = v.strip()
                            by_id[k]["ai_polished"] = True
                    if updated_cnt > 0:
                        batch_ok = True
                        break
            except Exception:
                continue
        if not batch_ok:
            break


def infer_schedule_slot(trigger: str = "manual") -> str:
    if trigger == "manual":
        return "manual"
    if trigger in ("08:00", "12:00", "18:00", "22:00", "monday-weekly"):
        return trigger
    h = now_taipei().hour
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
) -> Dict[str, Any]:
    """執行即時多源光通訊新聞爬取，與歷史每日新聞池合併去重並持久化"""
    started = now_str()
    existing_doc = load_store("daily_news.json", REDIS_KEY_DAILY, default={"items": []})
    existing_items: List[Dict[str, Any]] = list(existing_doc.get("items") or [])

    fetched: List[Dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(_fetch_google_news_rss, qcfg) for qcfg in RSS_QUERIES]
        futs.append(ex.submit(_fetch_cnyes_optical))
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
    # 為了讓已生成 AI 多行簡述／精煉標題或繁中版本優先，依 (published_at, brief_ai, ai_polished, lang, relevance) 排序
    pool.sort(
        key=lambda x: (
            x.get("published_at", ""),
            1 if x.get("brief_ai") else 0,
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
        # 手動更新（Vercel 60s 限制）跑 1 批 24 則保持秒回；排程／CLI 跑 2 批共 48 則加速補齊歷史簡述
        batches = 1 if trigger == "manual" else 2
        _gemini_polish_bullets(merged, max_batches=batches, batch_size=24)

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
