#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
光通訊產業週報 — Vercel Python WSGI Entrypoint (api.app:app)
================================================================
支援 Mac 關機後手機 24 小時瀏覽、每日 08/12/18/22 自動更新、隨時手動即時更新、
每週一 08:00 週報彙整，以及勾選新聞／貼上連結即時產出光通訊前景影響研究報告。
"""

import json
import os
import ssl
import sys
import urllib.parse
import urllib.request
from typing import Any, Dict, Tuple

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from cloud_store import (
    REDIS_KEY_ARCHIVE,
    REDIS_KEY_DAILY,
    REDIS_KEY_STATUS,
    has_cloud_redis,
    load_store,
    now_str,
)
from impact_research_engine import (
    delete_research_report,
    diagnose_gemini_and_store,
    generate_impact_research_report,
    list_research_reports,
)
from optical_news_engine import SCHEDULE_SLOTS, crawl_and_merge_daily_news, enrich_single_news_deep_brief
from optical_taxonomy import CATEGORIES
from weekly_rollup_engine import sync_weekly_archive

_SSL_CTX = ssl._create_unverified_context()

# Vercel 熱容器記憶體備援（即使尚未綁定 Redis，同容器內手動更新後也可即時看見最新資料）
_MEM_CACHE: Dict[str, Any] = {}

STATIC_ROUTES: Dict[str, Tuple[str, str, str]] = {
    "/": ("index.html", "text/html; charset=utf-8", "no-cache"),
    "/index.html": ("index.html", "text/html; charset=utf-8", "no-cache"),
    "/weekly": ("index.html", "text/html; charset=utf-8", "no-cache"),
    "/weekly.html": ("index.html", "text/html; charset=utf-8", "no-cache"),
    "/daily": ("daily.html", "text/html; charset=utf-8", "no-cache"),
    "/daily/": ("daily.html", "text/html; charset=utf-8", "no-cache"),
    "/daily.html": ("daily.html", "text/html; charset=utf-8", "no-cache"),
    "/research": ("research.html", "text/html; charset=utf-8", "no-cache"),
    "/research/": ("research.html", "text/html; charset=utf-8", "no-cache"),
    "/research.html": ("research.html", "text/html; charset=utf-8", "no-cache"),
    "/manifest.webmanifest": ("manifest.webmanifest", "application/manifest+json; charset=utf-8", "public, max-age=3600"),
    "/sw.js": ("sw.js", "application/javascript; charset=utf-8", "no-cache"),
    "/icons/apple-touch-icon.png": ("icons/apple-touch-icon.png", "image/png", "public, max-age=86400"),
    "/icons/icon-180.png": ("icons/apple-touch-icon.png", "image/png", "public, max-age=86400"),
    "/icons/icon-192.png": ("icons/icon-192.png", "image/png", "public, max-age=86400"),
    "/icons/icon-512.png": ("icons/icon-512.png", "image/png", "public, max-age=86400"),
}


def _cors_headers():
    return [
        ("Access-Control-Allow-Origin", "*"),
        ("Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
        ("Access-Control-Allow-Headers", "Content-Type"),
    ]


def _json_response(start_response, payload: Any, status: str = "200 OK"):
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = _cors_headers() + [
        ("Content-Type", "application/json; charset=utf-8"),
        ("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0"),
        ("Content-Length", str(len(body))),
    ]
    start_response(status, headers)
    return [body]


def _read_json_body(environ, max_bytes: int = 500_000) -> Dict[str, Any]:
    try:
        length = int(environ.get("CONTENT_LENGTH") or "0")
    except ValueError:
        length = 0
    if length <= 0 or length > max_bytes:
        return {}
    try:
        raw = environ["wsgi.input"].read(length)
        parsed = json.loads(raw.decode("utf-8"))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _maybe_dispatch_github_workflow(force_weekly: bool = False) -> Dict[str, Any]:
    """若 Vercel 環境變數設有 GITHUB_TOKEN 與 GITHUB_REPO，同步觸發 GitHub Actions 寫回 Repo 永久保存"""
    token = (os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_DISPATCH_TOKEN") or "").strip()
    repo = (os.environ.get("GITHUB_REPO") or "Freddy1109/optical-interconnect-weekly").strip()
    if not token or "/" not in repo:
        return {"dispatched": False, "reason": "no_github_token"}
    url = f"https://api.github.com/repos/{repo}/actions/workflows/daily_optical_news.yml/dispatches"
    body = json.dumps({
        "ref": "main",
        "inputs": {"force_weekly_rollup": "true" if force_weekly else "false"},
    }).encode("utf-8")
    try:
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
                "User-Agent": "optical-interconnect-weekly",
            },
        )
        with urllib.request.urlopen(req, timeout=8, context=_SSL_CTX) as resp:
            return {"dispatched": resp.status in (200, 201, 204), "status": resp.status}
    except Exception as e:
        return {"dispatched": False, "reason": type(e).__name__}


def _pick_newer(a: Any, b: Any) -> Any:
    if not isinstance(a, dict):
        return b
    if not isinstance(b, dict):
        return a
    return a if str(a.get("updated_at") or "") >= str(b.get("updated_at") or "") else b


def _load_bundle() -> Dict[str, Any]:
    daily = _pick_newer(
        _MEM_CACHE.get("daily"),
        load_store("daily_news.json", REDIS_KEY_DAILY, default={"items": [], "categories": CATEGORIES, "category_counts": {}}),
    )
    archive = _pick_newer(
        _MEM_CACHE.get("archive"),
        load_store("weekly_archive.json", REDIS_KEY_ARCHIVE, default={"issues": [], "current_week_preview": None}),
    )
    status = _pick_newer(
        _MEM_CACHE.get("status"),
        load_store("update_status.json", REDIS_KEY_STATUS, default={"schedule_slots": SCHEDULE_SLOTS, "today_slots": {}, "history": []}),
    )
    return {
        "ok": True,
        "server_time": now_str(),
        "cloud_redis": has_cloud_redis(),
        "has_gemini_key": bool((os.environ.get("GEMINI_API_KEY") or "").strip()),
        "categories": CATEGORIES,
        "schedule_slots": SCHEDULE_SLOTS,
        "daily": daily,
        "archive": archive,
        "status": status,
    }


def app(environ, start_response):
    path = (environ.get("PATH_INFO") or "/").strip()
    method = (environ.get("REQUEST_METHOD") or "GET").upper()

    if method == "OPTIONS":
        start_response("204 No Content", _cors_headers())
        return [b""]

    # 1. Static files & PWA assets
    if path in STATIC_ROUTES and method in ("GET", "HEAD"):
        fname, ctype, cache_ctl = STATIC_ROUTES[path]
        fpath = os.path.join(ROOT_DIR, fname)
        if os.path.isfile(fpath):
            with open(fpath, "rb") as f:
                data = f.read()
            start_response(
                "200 OK",
                [
                    ("Content-Type", ctype),
                    ("Cache-Control", cache_ctl),
                    ("Content-Length", str(len(data))),
                ],
            )
            return [b"" if method == "HEAD" else data]
        start_response("404 Not Found", [("Content-Type", "text/plain; charset=utf-8")])
        return [b"Not Found"]

    # 2. Main data bundle
    if path in ("/api/data", "/api/data/"):
        return _json_response(start_response, _load_bundle())

    # 3. Guaranteed Manual Refresh (立即即時爬取並合併更新 + 更新本週預覽 + 可選同步觸發 GitHub Actions)
    if path in ("/api/refresh", "/api/refresh/") and method in ("POST", "GET"):
        body = _read_json_body(environ) if method == "POST" else {}
        force_weekly = bool(body.get("force_weekly", False))
        try:
            res = crawl_and_merge_daily_news(trigger="manual")
            daily = res["daily"]
            status = res["status"]
            archive = sync_weekly_archive(
                force_finalize_last_week=force_weekly,
                daily_items=daily.get("items") or [],
                use_ai_obs=force_weekly,
            )
            _MEM_CACHE["daily"] = daily
            _MEM_CACHE["status"] = status
            _MEM_CACHE["archive"] = archive
            gh = _maybe_dispatch_github_workflow(force_weekly=force_weekly)
            return _json_response(start_response, {
                "ok": True,
                "server_time": now_str(),
                "cloud_redis": has_cloud_redis(),
                "has_gemini_key": bool((os.environ.get("GEMINI_API_KEY") or "").strip()),
                "categories": CATEGORIES,
                "schedule_slots": SCHEDULE_SLOTS,
                "daily": daily,
                "archive": archive,
                "status": status,
                "github_dispatch": gh,
            })
        except Exception as e:
            return _json_response(start_response, {"ok": False, "error": f"即時更新發生錯誤：{e}"}, status="500 Internal Server Error")

    # 4. Manual Weekly Rollup (手動彙整／重建上週週報)
    if path in ("/api/rollup", "/api/rollup/") and method == "POST":
        try:
            bundle = _load_bundle()
            items = (bundle.get("daily") or {}).get("items") or []
            archive = sync_weekly_archive(force_finalize_last_week=True, daily_items=items, use_ai_obs=True)
            _MEM_CACHE["archive"] = archive
            return _json_response(start_response, {"ok": True, "archive": archive, "server_time": now_str()})
        except Exception as e:
            return _json_response(start_response, {"ok": False, "error": str(e)}, status="500 Internal Server Error")

    # 4a. Manual Previous-Day Digest Rollup (手動即時重建「前一日新聞摘要」含 AI 四維觀察)
    if path in ("/api/daily-digest", "/api/daily-digest/") and method == "POST":
        try:
            bundle = _load_bundle()
            items = (bundle.get("daily") or {}).get("items") or []
            archive = sync_weekly_archive(
                force_finalize_last_week=False,
                daily_items=items,
                use_ai_obs=True,
                force_daily_digest=True,
            )
            _MEM_CACHE["archive"] = archive
            return _json_response(start_response, {"ok": True, "archive": archive, "server_time": now_str()})
        except Exception as e:
            return _json_response(start_response, {"ok": False, "error": str(e)}, status="500 Internal Server Error")

    # 4b. On-demand Single News Deep Brief (AI Google Search 查詢單則新聞全文重點)
    if path in ("/api/news/deep-brief", "/api/news/deep-brief/") and method == "POST":
        body = _read_json_body(environ)
        nid = str(body.get("id") or "").strip()
        try:
            res = enrich_single_news_deep_brief(nid)
            if res.get("ok") and res.get("item"):
                cached_daily = _MEM_CACHE.get("daily")
                if isinstance(cached_daily, dict) and isinstance(cached_daily.get("items"), list):
                    for idx, it in enumerate(cached_daily["items"]):
                        if it.get("id") == nid:
                            cached_daily["items"][idx] = res["item"]
                            break
            return _json_response(start_response, res, status="200 OK" if res.get("ok") else "400 Bad Request")
        except Exception as e:
            return _json_response(start_response, {"ok": False, "error": str(e)}, status="500 Internal Server Error")

    # 5. Impact Research Reports API
    if path in ("/api/research", "/api/research/") and method == "GET":
        data = list_research_reports()
        # 合併熱容器備援
        if _MEM_CACHE.get("reports"):
            known = {r.get("id") for r in (data.get("reports") or [])}
            merged_rpts = list(data.get("reports") or [])
            for mr in _MEM_CACHE["reports"]:
                if mr.get("id") not in known:
                    merged_rpts.insert(0, mr)
            data["reports"] = merged_rpts
        return _json_response(start_response, data)

    if path in ("/api/research/generate", "/api/research/generate/") and method == "POST":
        body = _read_json_body(environ)
        try:
            res = generate_impact_research_report(body)
            if res.get("ok") and res.get("report"):
                mem_list = list(_MEM_CACHE.get("reports") or [])
                mem_list = [r for r in mem_list if r.get("id") != res["report"]["id"]]
                mem_list.insert(0, res["report"])
                _MEM_CACHE["reports"] = mem_list[:20]
            return _json_response(start_response, res, status="200 OK" if res.get("ok") else "400 Bad Request")
        except Exception as e:
            return _json_response(start_response, {"ok": False, "error": f"研究報告產生失敗：{e}"}, status="500 Internal Server Error")

    if path in ("/api/research/delete", "/api/research/delete/") and method == "POST":
        body = _read_json_body(environ)
        rid = str(body.get("id") or "").strip()
        if _MEM_CACHE.get("reports"):
            _MEM_CACHE["reports"] = [r for r in _MEM_CACHE["reports"] if r.get("id") != rid]
        res = delete_research_report(rid)
        return _json_response(start_response, res, status="200 OK" if res.get("ok") else "400 Bad Request")

    # 6. Health & Safe Gemini Diagnostic
    if path in ("/api/health", "/api/health/"):
        return _json_response(start_response, {"ok": True, "server_time": now_str(), "cloud_redis": has_cloud_redis(), "has_gemini_key": bool((os.environ.get("GEMINI_API_KEY") or "").strip())})

    if path in ("/api/gemini-diag", "/api/gemini-diag/"):
        return _json_response(start_response, diagnose_gemini_and_store())

    return _json_response(start_response, {"ok": False, "error": f"Unknown route: {path}"}, status="404 Not Found")
