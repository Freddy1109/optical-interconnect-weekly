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
from optical_news_engine import crawl_and_merge_daily_news, infer_schedule_slot
from weekly_rollup_engine import sync_weekly_archive


def main():
    args = set(sys.argv[1:])
    force_weekly = ("--force-weekly" in args) or (os.environ.get("FORCE_WEEKLY_ROLLUP", "").lower() == "true")
    trigger = os.environ.get("UPDATE_TRIGGER") or "scheduled"

    now = now_taipei()
    slot = infer_schedule_slot(trigger)
    # 週一 08:00（或任何週一時段尚未封存上週）自動啟動正式週報彙整
    is_monday_morning = (now.weekday() == 0 and now.hour < 11)

    print(f"=== Optical Interconnect Scheduled Update ({now.strftime('%Y-%m-%d %H:%M:%S')} TPE) ===")
    print(f"Trigger={trigger} | Slot={slot} | IsMondayMorning={is_monday_morning} | ForceWeekly={force_weekly}")

    res = crawl_and_merge_daily_news(trigger=slot)
    daily = res["daily"]
    print(
        f"[Daily] fetched_raw={daily['fetched_raw_count']} | new_added={daily['new_added_count']} | "
        f"total={daily['total_count']} | today={daily['today_count']} | cats={daily['category_counts']}"
    )

    archive = sync_weekly_archive(
        force_finalize_last_week=(force_weekly or is_monday_morning),
        daily_items=daily.get("items") or [],
    )
    latest = (archive.get("issues") or [None])[0]
    curr = archive.get("current_week_preview") or {}
    print(
        f"[Weekly] finalized_issues={len(archive.get('issues') or [])} | "
        f"latest={latest['week_id'] if latest else 'None'} ({latest['date_range'] if latest else ''}, {latest['total_news_count'] if latest else 0} items) | "
        f"current_preview={curr.get('week_id')} ({curr.get('total_news_count')} items)"
    )


if __name__ == "__main__":
    main()
