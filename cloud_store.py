#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
光通訊週報雲端／本機雙向儲存模組 (Cloud + Local JSON Store)
================================================================
支援：
1. Vercel Upstash Redis / Vercel KV（透過環境變數自動偵測，支援 Mac 關機後手機 24H 手動更新與研究報告持久化）
2. 本機 data/*.json 檔案儲存（GitHub Actions 每日定時排程與本機模式皆直接讀寫）
零外部套件依賴，完全使用 Python 標準函式庫。
"""

import datetime
import json
import os
import ssl
import urllib.request
from typing import Any, Dict, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
TZ_TAIPEI = datetime.timezone(datetime.timedelta(hours=8))

_SSL_CTX = ssl.create_default_context()
_SSL_CTX.check_hostname = False
_SSL_CTX.verify_mode = ssl.CERT_NONE

REDIS_KEY_DAILY = "optical_weekly_daily_news_v1"
REDIS_KEY_ARCHIVE = "optical_weekly_archive_v1"
REDIS_KEY_REPORTS = "optical_weekly_research_reports_v1"
REDIS_KEY_QUEUE = "optical_weekly_research_queue_v1"
REDIS_KEY_STATUS = "optical_weekly_update_status_v1"
REDIS_KEY_MOPS = "optical_weekly_mops_rev_v1"


def now_taipei() -> datetime.datetime:
    return datetime.datetime.now(TZ_TAIPEI)


def now_str() -> str:
    return now_taipei().strftime("%Y-%m-%d %H:%M:%S")


def get_redis_credentials() -> Tuple[str, str]:
    """自動偵測 Vercel Marketplace Upstash Redis 或 Vercel KV 憑證"""
    url_candidates = (
        "KV_REST_API_URL",
        "UPSTASH_REDIS_REST_URL",
        "REDIS_REST_API_URL",
        "REDIS_REST_URL",
    )
    token_candidates = (
        "KV_REST_API_TOKEN",
        "UPSTASH_REDIS_REST_TOKEN",
        "REDIS_REST_API_TOKEN",
        "REDIS_REST_TOKEN",
    )
    url = ""
    token = ""
    for k in url_candidates:
        v = (os.environ.get(k) or "").strip().rstrip("/")
        if v:
            url = v
            break
    for k in token_candidates:
        v = (os.environ.get(k) or "").strip()
        if v:
            token = v
            break
    if url and token:
        return url, token

    for k, v in os.environ.items():
        val = (v or "").strip().rstrip("/")
        if not val.startswith("http"):
            continue
        if k.endswith("_REST_API_URL"):
            tok = (os.environ.get(k[:-4] + "_TOKEN") or "").strip()
            if tok:
                return val, tok
        elif k.endswith("_REDIS_REST_URL"):
            tok = (os.environ.get(k[:-4] + "_TOKEN") or "").strip()
            if tok:
                return val, tok
    return "", ""


def has_cloud_redis() -> bool:
    url, tok = get_redis_credentials()
    return bool(url and tok)


def _redis_cmd(url: str, token: str, command: list, timeout: int = 8) -> Any:
    payload = json.dumps(command, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        if isinstance(data, dict) and data.get("error"):
            raise RuntimeError(str(data["error"]))
        return data.get("result") if isinstance(data, dict) else data


def load_cloud_json(key: str) -> Optional[Any]:
    url, token = get_redis_credentials()
    if not url or not token:
        return None
    try:
        raw = _redis_cmd(url, token, ["GET", key])
        if raw is None:
            return None
        if isinstance(raw, str):
            return json.loads(raw)
        return raw
    except Exception:
        return None


def save_cloud_json(key: str, data: Any) -> bool:
    url, token = get_redis_credentials()
    if not url or not token:
        return False
    try:
        encoded = json.dumps(data, ensure_ascii=False)
        _redis_cmd(url, token, ["SET", key, encoded])
        return True
    except Exception:
        return False


def load_local_json(filename: str, default: Any = None) -> Any:
    path = os.path.join(DATA_DIR, filename)
    if not os.path.isfile(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_local_json(filename: str, data: Any) -> bool:
    if os.environ.get("VERCEL"):
        return False
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        path = os.path.join(DATA_DIR, filename)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
        return True
    except Exception:
        return False


def _pick_fresher(local_data: Any, cloud_data: Any) -> Any:
    """若本機與雲端皆有資料，取 updated_at 較新者（確保手動更新與排程更新互不覆蓋倒退）"""
    if local_data is None:
        return cloud_data
    if cloud_data is None:
        return local_data
    if isinstance(local_data, dict) and isinstance(cloud_data, dict):
        lt = str(local_data.get("updated_at") or "")
        ct = str(cloud_data.get("updated_at") or "")
        if ct > lt:
            return cloud_data
        return local_data
    return cloud_data or local_data


def load_store(filename: str, redis_key: str, default: Any = None) -> Any:
    local_data = load_local_json(filename, None)
    cloud_data = load_cloud_json(redis_key)
    picked = _pick_fresher(local_data, cloud_data)
    return default if picked is None else picked


def save_store(filename: str, redis_key: str, data: Any) -> Dict[str, bool]:
    local_ok = save_local_json(filename, data)
    cloud_ok = save_cloud_json(redis_key, data)
    return {"local": local_ok, "cloud": cloud_ok}
