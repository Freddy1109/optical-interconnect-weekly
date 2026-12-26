#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
定時排程執行腳本（供 GitHub Actions 每日 08:00 / 12:00 / 18:00 / 22:00 與每週一 08:00 週報呼叫）
"""

import os
import sys

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from cloud_store import now_taipei
from mops_revenue_engine import get_cached_mops_revenues
from optical_news_engine import crawl_and_merge_daily_news, infer_schedule_slot
from weekly_rollup_engine import sync_weekly_archive


def main():
    args = set(sys.argv[1:])
    force_weekly = ("--force-weekly" in args) or (os.environ.get("FORCE_WEEKLY_ROLLUP", "").lower() == "true")
    force_daily = ("--force-daily" in args) or (os.environ.get("FORCE_DAILY_DIGEST", "").lower() == "true")
    trigger = os.environ.get("UPDATE_TRIGGER") or "scheduled"

    now = now_taipei()
    slot = infer_schedule_slot(trigger)
    # 每日 08:00 固定更新前一日新聞摘要；每週一 08:00 自動啟動正式週報彙整
    is_morning_08 = (slot == "08:00") or (7 <= now.hour < 10)
    is_monday_morning = (now.weekday() == 0 and now.hour < 11)

    print(f"=== Optical Interconnect Scheduled Update ({now.strftime('%Y-%m-%d %H:%M:%S')} TPE) ===")
    print(
        f"Trigger={trigger} | Slot={slot} | IsMorning08={is_morning_08} | "
        f"IsMondayMorning={is_monday_morning} | ForceDaily={force_daily} | ForceWeekly={force_weekly}"
    )

    res = crawl_and_merge_daily_news(trigger=slot)
    daily = res["daily"]
    print(
        f"[Daily] fetched_raw={daily['fetched_raw_count']} | new_added={daily['new_added_count']} | "
        f"total={daily['total_count']} | today={daily['today_count']} | cats={daily['category_counts']}"
    )

    archive = sync_weekly_archive(
        force_finalize_last_week=(force_weekly or is_monday_morning),
        daily_items=daily.get("items") or [],
        use_ai_obs=True,
        force_daily_digest=(force_daily or is_morning_08),
    )
    latest = (archive.get("issues") or [None])[0]
    curr = archive.get("current_week_preview") or {}
    digests = archive.get("daily_digests") or []
    latest_dg = digests[0] if digests else None
    print(
        f"[DailyDigest] count={len(digests)} | "
        f"latest={latest_dg['date_id'] if latest_dg else 'None'} ({latest_dg['total_news_count'] if latest_dg else 0} items, engine={latest_dg.get('observation_engine') if latest_dg else '-'})"
    )
    print(
        f"[Weekly] finalized_issues={len(archive.get('issues') or [])} | "
        f"latest={latest['week_id'] if latest else 'None'} ({latest['date_range'] if latest else ''}, {latest['total_news_count'] if latest else 0} items) | "
        f"current_preview={curr.get('week_id')} ({curr.get('total_news_count')} items)"
    )

    # 每日自動同步一次台灣光通訊代表廠官方 MOPS 最新月營收（24h 快取，供雲端研究即時引用）
    mops = get_cached_mops_revenues(max_age_hours=18 if is_morning_08 else 24, timeout=8)
    print(f"[MOPS] ok={mops.get('ok')} | ym={mops.get('latest_ym')} | count={len(mops.get('items') or [])}")


if __name__ == "__main__":
    main()
