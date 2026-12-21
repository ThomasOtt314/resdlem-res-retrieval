"""
run_local.py -- run the OWEN unified daily updater on your own machine.

Uses the exact same code as the Cloud Function (main.py + owen.py),
writing either to a local folder (--local-dir, default D:\\usace-reservoirs\\merged_data) or to GCS (--gcs).

Examples:
    python tools/run_local.py                                            # daily 30-day update into D:\\usace-reservoirs\\merged_data
    python tools/run_local.py --days 14 --dry-run                        # preview 14-day update without writing
    python tools/run_local.py --only ABIQUIU_LAKE BELTON_LAKE FOSS_RESERVOIR
    python tools/run_local.py --group RECLAMATION --days 30
    python tools/run_local.py --mode backfill --start 20260101 --end 20261221 --only LAKE_POWELL
    python tools/run_local.py --gcs                                      # write to gs://owen-res-aev-data (project dri-owen)
    python tools/run_local.py --gcs --bucket owen-res-aev-data --project dri-owen
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

OWEN_DIR = Path(__file__).resolve().parent.parent
DEFAULT_LOCAL_DIR = Path(os.environ.get("OWEN_LOCAL_DATA_DIR", r"D:\usace-reservoirs\merged_data"))


def main() -> None:
    ap = argparse.ArgumentParser(description="Run OWEN unified reservoir updater locally.")
    ap.add_argument("--mode", default="daily", choices=["daily", "backfill"])
    ap.add_argument("--days", type=int, default=30, help="daily rolling lookback window (default: 30)")
    ap.add_argument("--max-catchup-days", type=int, default=90, help="cap automatic stale-gage catchup (default: 90)")
    ap.add_argument("--stale-ffill-days", type=int, default=90, help="max age for USACE forward-fill (default: 90)")
    ap.add_argument("--start", help="backfill start YYYYMMDD")
    ap.add_argument("--end", help="backfill end YYYYMMDD")
    ap.add_argument("--group", choices=["TWDB", "RECLAMATION", "USACE"], help="limit to one reservoir group")
    ap.add_argument("--only", nargs="+", help="limit to specific res_id or RES_NAME values")
    ap.add_argument("--workers", type=int, default=10, help="concurrent fetch threads (default: 10)")
    ap.add_argument("--skip-by-date", action="store_true", help="skip writing by_date/YYYY/MM/res_YYYYMMDD.csv files")
    ap.add_argument("--dry-run", action="store_true", help="fetch and compute everything without writing")
    ap.add_argument("--local-dir", default=str(DEFAULT_LOCAL_DIR), help=f"local target directory (default: {DEFAULT_LOCAL_DIR})")
    ap.add_argument("--gcs", action="store_true", help="write to GCS bucket instead of local folder")
    ap.add_argument("--bucket", help="GCS bucket override (with --gcs, default: owen-res-aev-data)")
    ap.add_argument("--project", help="GCP project override (with --gcs, default: dri-owen)")
    a = ap.parse_args()

    sys.path.insert(0, str(OWEN_DIR))
    import main as fn

    if a.gcs:
        store = fn.GCSStore(a.bucket or fn.BUCKET, a.project or fn.PROJECT)
    else:
        store = fn.LocalStore(a.local_dir)

    summary = fn.update(
        store,
        mode=a.mode,
        days=a.days,
        max_catchup_days=a.max_catchup_days,
        stale_ffill_days=a.stale_ffill_days,
        start=a.start,
        end=a.end,
        dry_run=a.dry_run,
        only=a.only,
        group=a.group,
        workers=a.workers,
        skip_by_date=a.skip_by_date,
    )
    print(json.dumps(summary, indent=2))
    raise SystemExit(1 if summary["reservoirs_failed"] else 0)


if __name__ == "__main__":
    main()
