"""
main.py -- OWEN unified reservoir updater (Cloud Function Gen 2 HTTP + local runner).

Updates all 854 physical reservoirs across TWDB (verbatim), Reclamation (Hybrid HDB +
REVAP + USACE), and USACE CWMS, writing both REVAP-style output layouts:
    by_reservoir/<RES_ID>.csv           Full SI historical + daily record per reservoir
    by_date/YYYY/MM/res_YYYYMMDD.csv    All reservoirs for one calendar day
    reports/run_<process_date>_<mode>.csv  Per-reservoir run report
    reservoirs_metadata.csv             Refreshed master metadata (when present in store)

Window logic:
    daily (default):
        Overwrites the last `days` (default 30) days on every run to capture late postings
        and agency QA revisions. If a reservoir's last observed day is older than today,
        widens back to `days` before that date, capped at `max_catchup_days` (default 90).
    backfill:
        Uses explicit start..end (YYYYMMDD) with no catchup cap.

Request parameters (query string or JSON body for Cloud Function `owen_update`):
    mode              daily | backfill             (default daily)
    days              rolling lookback days        (default 30)
    max_catchup_days  cap automatic catchup days   (default 90)
    stale_ffill_days  max age for USACE ffill      (default 90)
    start, end        YYYYMMDD window for backfill
    dry_run           true -> compute everything, write nothing
    only              comma-separated res_id or RES_NAME values
    group             TWDB | RECLAMATION | USACE   (default: all)
    workers           concurrent fetch threads     (default 10)
    skip_by_date      true -> skip by_date/ snapshot writes
"""
from __future__ import annotations

import datetime as dt
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

import owen

# Temporary placeholder GCP settings (update or override via env vars once GCP project/bucket exist)
BUCKET = os.environ.get("BUCKET", "owen-res-retrieval-elevation-TODO")
PROJECT = os.environ.get("GCP_PROJECT", "owen-reservoirs-TODO")
TZ = ZoneInfo("America/Los_Angeles")

DAILY_DAYS = 30
MAX_CATCHUP_DAYS = 90
STALE_FFILL_DAYS = 90
IO_WORKERS = 16

RES_COLS = owen.OUT_COLS
DAY_COLS = ["res_id"] + owen.OUT_COLS


# ============================================================================
# Storage Backends (GCS Cloud Function & Local Disk)
# ============================================================================

class GCSStore:
    def __init__(self, bucket: str = BUCKET, project: str = PROJECT) -> None:
        from google.cloud import storage

        self.bucket = storage.Client(project=project).bucket(bucket)
        self.name = f"gs://{bucket}"

    def read(self, path: str) -> Optional[str]:
        blob = self.bucket.blob(path)
        return blob.download_as_text() if blob.exists() else None

    def write(self, path: str, text: str) -> None:
        clean = text.replace("\r\n", "\n").replace("\r", "\n")
        self.bucket.blob(path).upload_from_string(clean, content_type="text/csv")


class LocalStore:
    """Identical Store interface backed by a local directory (e.g., merged_data/)."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).resolve()
        self.name = str(self.root)

    def read(self, path: str) -> Optional[str]:
        p = self.root / path
        return p.read_text(encoding="utf-8") if p.is_file() else None

    def write(self, path: str, text: str) -> None:
        p = self.root / path
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        clean = text.replace("\r\n", "\n").replace("\r", "\n")
        tmp.write_text(clean, encoding="utf-8", newline="\n")
        tmp.replace(p)


def res_path(res_id: str) -> str:
    return f"by_reservoir/{res_id}.csv"


def day_path(date_str: str) -> str:
    return f"by_date/{date_str[:4]}/{date_str[5:7]}/res_{date_str.replace('-', '')}.csv"


def read_res_csv(text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(text), dtype={"RES_NAME": str, "date": str, "qflag": str, "source": str, "process_date": str}, low_memory=False)
    for c in RES_COLS:
        if c not in df.columns:
            df[c] = pd.NA
    return df[RES_COLS]


def read_day_csv(text: str) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(text), dtype={"res_id": str, "RES_NAME": str, "date": str, "qflag": str, "source": str, "process_date": str}, low_memory=False)
    for c in DAY_COLS:
        if c not in df.columns:
            df[c] = pd.NA
    return df[DAY_COLS]


# ============================================================================
# Window Merge & Update Helpers
# ============================================================================

def merge_reservoir_frame(old: Optional[pd.DataFrame], new_rows: pd.DataFrame, w0s: str, w1s: str) -> pd.DataFrame:
    if old is None or old.empty:
        out = new_rows[RES_COLS].copy()
    else:
        keep = old[(old["date"] < w0s) | (old["date"] > w1s)]
        out = pd.concat([keep, new_rows[RES_COLS]], ignore_index=True)
    out = out.drop_duplicates(subset=["date"], keep="last").sort_values("date", ignore_index=True)
    return out[RES_COLS]


def update_day_file(
    store: Any,
    date_str: str,
    new_rows: pd.DataFrame,
    covering_ids: set[str],
    dry_run: bool,
) -> tuple[int, int]:
    path = day_path(date_str)
    text = store.read(path)
    old = read_day_csv(text) if text else pd.DataFrame(columns=DAY_COLS)
    keep = old[~old["res_id"].isin(covering_ids)] if not old.empty else old
    out = pd.concat([keep, new_rows[DAY_COLS]], ignore_index=True)
    out = out.drop_duplicates(subset=["res_id"], keep="last").sort_values(["source", "res_id"], ignore_index=True)
    if not dry_run:
        store.write(path, out[DAY_COLS].to_csv(index=False, lineterminator="\n"))
    return len(old), len(out)


def refresh_metadata(store: Any, updated_full_frames: dict[str, pd.DataFrame], dry_run: bool) -> bool:
    """Update coverage and latest-value columns in reservoirs_metadata.csv if present in store."""
    text = store.read("reservoirs_metadata.csv")
    if not text or not updated_full_frames:
        return False
    meta = pd.read_csv(io.StringIO(text), low_memory=False)
    if "res_id" not in meta.columns:
        return False
    idx_map = {str(rid): i for i, rid in enumerate(meta["res_id"])}
    changed = 0
    for rid, df in updated_full_frames.items():
        if rid not in idx_map or df.empty:
            continue
        i = idx_map[rid]
        meta.at[i, "total_days"] = len(df)
        meta.at[i, "start_date"] = str(df["date"].iloc[0])
        meta.at[i, "end_date"] = str(df["date"].iloc[-1])
        meta.at[i, "stage_days"] = int(pd.to_numeric(df["stage_m"], errors="coerce").notna().sum())
        meta.at[i, "area_days"] = int(pd.to_numeric(df["area_m2"], errors="coerce").notna().sum())
        meta.at[i, "volume_days"] = int(pd.to_numeric(df["volume_m3"], errors="coerce").notna().sum())
        meta.at[i, "depth_days"] = int(pd.to_numeric(df["depth_m"], errors="coerce").notna().sum())
        meta.at[i, "observed_av_days"] = int((df["qflag"] == "O").sum())
        meta.at[i, "ffill_days"] = int(df["qflag"].isin(["M", "R"]).sum())
        if "is_mixed_source" in df.columns:
            meta.at[i, "mixed_source_days"] = int(df["is_mixed_source"].astype(str).str.lower().isin(["true", "1"]).sum())
        latest = df.iloc[-1]
        for col, mcol, dig in (("area_m2", "latest_area_m2", 2), ("volume_m3", "latest_volume_m3", 2), ("depth_m", "latest_depth_m", 3)):
            v = pd.to_numeric(latest.get(col), errors="coerce")
            meta.at[i, mcol] = round(float(v), dig) if pd.notna(v) and np.isfinite(v) else np.nan
        changed += 1
    if changed and not dry_run:
        store.write("reservoirs_metadata.csv", meta.to_csv(index=False, lineterminator="\n"))
    return changed > 0


# ============================================================================
# Core Orchestrator: update()
# ============================================================================

def update(
    store: Any,
    mode: str = "daily",
    days: int = DAILY_DAYS,
    max_catchup_days: int = MAX_CATCHUP_DAYS,
    stale_ffill_days: int = STALE_FFILL_DAYS,
    start: Optional[str] = None,
    end: Optional[str] = None,
    dry_run: bool = False,
    only: Optional[list[str]] = None,
    group: Optional[str] = None,
    workers: int = 10,
    today: Optional[dt.date] = None,
    skip_by_date: bool = False,
) -> dict[str, Any]:
    t0 = time.time()
    today = today or dt.datetime.now(TZ).date()
    process_date = today.isoformat()

    if mode == "daily":
        w1_default = today
        w0_default = today - dt.timedelta(days=int(days))
        catchup_floor = today - dt.timedelta(days=max(int(days), int(max_catchup_days)))
    elif mode == "backfill":
        if not (start and end):
            raise ValueError("backfill mode requires start and end (YYYYMMDD)")
        w0_default = dt.datetime.strptime(start, "%Y%m%d").date()
        w1_default = min(dt.datetime.strptime(end, "%Y%m%d").date(), today)
        catchup_floor = w0_default
    else:
        raise ValueError(f"unknown mode: {mode}")

    if w0_default > w1_default:
        raise ValueError(f"window start {w0_default} is after end {w1_default}")

    # 1. Load & filter reservoir config
    res = owen.load_reservoirs()
    if only:
        want = {s.strip().upper() for s in only if s.strip()}
        res = res[res["res_id"].str.upper().isin(want) | res["RES_NAME"].str.upper().isin(want)].reset_index(drop=True)
    if group:
        g = group.strip().upper()
        if g not in ("TWDB", "RECLAMATION", "USACE"):
            raise ValueError(f"group must be TWDB, RECLAMATION, or USACE (got {group})")
        res = res[res["reservoir_group"].str.upper() == g].reset_index(drop=True)

    owen.log(
        f"OWEN update: mode={mode} default_window={w0_default}..{w1_default} "
        f"(cap={max_catchup_days}d) reservoirs={len(res)} group={group or 'ALL'} "
        f"store={store.name} dry_run={dry_run}"
    )

    # 2. Read existing by_reservoir files in parallel to seed forward-fills & determine smart catchup windows
    res_ids = res["res_id"].tolist()

    def _load_existing(rid: str) -> tuple[str, Optional[pd.DataFrame]]:
        txt = store.read(res_path(rid))
        return rid, (read_res_csv(txt) if txt else None)

    with ThreadPoolExecutor(IO_WORKERS) as pool:
        existing_map = dict(pool.map(_load_existing, res_ids))

    windows: dict[str, tuple[dt.date, dt.date]] = {}
    for rid in res_ids:
        w0, w1 = w0_default, w1_default
        if mode == "daily":
            ex = existing_map.get(rid)
            if ex is not None and not ex.empty:
                obs = ex[ex["qflag"].isin(["O", "P", "E"])]
                if not obs.empty:
                    try:
                        last_o = dt.date.fromisoformat(str(obs["date"].max())[:10])
                        widened = last_o - dt.timedelta(days=int(days))
                        w0 = max(catchup_floor, min(w0_default, widened))
                    except ValueError:
                        pass
        windows[rid] = (w0, w1)

    # 3. Fetch, screen, merge, and forward-fill concurrently
    updated_windows, report = owen.run(
        res,
        windows,
        existing_map,
        workers=workers,
        process_date=process_date,
        stale_ffill_days=stale_ffill_days,
    )

    # 4a. Write updated by_reservoir/<RES_ID>.csv files
    updated_full: dict[str, pd.DataFrame] = {}
    res_counts: dict[str, tuple[int, int]] = {}

    def _write_one_res(rid: str) -> tuple[str, int, int, pd.DataFrame]:
        w0, w1 = windows[rid]
        old = existing_map.get(rid)
        merged = merge_reservoir_frame(old, updated_windows[rid], w0.isoformat(), w1.isoformat())
        if not dry_run:
            store.write(res_path(rid), merged.to_csv(index=False, lineterminator="\n"))
        return rid, (len(old) if old is not None else 0), len(merged), merged

    with ThreadPoolExecutor(IO_WORKERS) as pool:
        for rid, n_before, n_after, full_df in pool.map(_write_one_res, list(updated_windows.keys())):
            res_counts[rid] = (n_before, n_after)
            updated_full[rid] = full_df

    # 4b. Write updated by_date/YYYY/MM/res_YYYYMMDD.csv snapshots
    day_out_count = 0
    if not skip_by_date and updated_windows:
        day_frames: list[pd.DataFrame] = []
        for rid, wdf in updated_windows.items():
            if wdf.empty:
                continue
            d = wdf.copy()
            d.insert(0, "res_id", rid)
            day_frames.append(d[DAY_COLS])
        if day_frames:
            all_win = pd.concat(day_frames, ignore_index=True)
            by_day = {dstr: grp for dstr, grp in all_win.groupby("date")}

            def _covering(dstr: str) -> set[str]:
                return {
                    rid
                    for rid in updated_windows
                    if windows[rid][0].isoformat() <= dstr <= windows[rid][1].isoformat()
                }

            with ThreadPoolExecutor(IO_WORKERS) as pool:
                list(pool.map(lambda dstr: update_day_file(store, dstr, by_day[dstr], _covering(dstr), dry_run), by_day))
            day_out_count = len(by_day)

    # 4c. Refresh reservoirs_metadata.csv if present in store
    meta_refreshed = refresh_metadata(store, updated_full, dry_run)

    # 5. Write run report
    report["file_rows_before"] = report["res_id"].map({k: v[0] for k, v in res_counts.items()})
    report["file_rows_after"] = report["res_id"].map({k: v[1] for k, v in res_counts.items()})
    report["process_date"] = process_date
    if not dry_run:
        store.write(f"reports/run_{process_date}_{mode}.csv", report.to_csv(index=False, lineterminator="\n"))

    ok_cnt = int((report["status"] == "OK").sum()) if not report.empty else 0
    inactive_cnt = int((report["status"] == "INACTIVE").sum()) if not report.empty else 0
    failed = report[report["status"].str.startswith("FAILED")][["res_id", "RES_NAME", "status"]].to_dict("records") if not report.empty else []

    summary = {
        "mode": mode,
        "window": [min(w[0] for w in windows.values()).isoformat() if windows else w0_default.isoformat(), w1_default.isoformat()],
        "process_date": process_date,
        "dry_run": dry_run,
        "reservoirs_ok": ok_cnt,
        "reservoirs_inactive": inactive_cnt,
        "reservoirs_failed": failed,
        "reservoir_files_updated": len(updated_full),
        "day_files_updated": day_out_count,
        "metadata_refreshed": meta_refreshed,
        "seconds": round(time.time() - t0, 1),
    }
    owen.log("SUMMARY " + json.dumps(summary))
    return summary


# ============================================================================
# Cloud Function Gen 2 HTTP Entry Point
# ============================================================================

def owen_update(request: Any) -> tuple[str, int, dict[str, str]]:
    """HTTP entry point for Google Cloud Functions (`--entry-point=owen_update`)."""
    args = dict(request.args or {})
    body = request.get_json(silent=True) or {}
    args.update(body)
    try:
        summary = update(
            GCSStore(BUCKET, PROJECT),
            mode=args.get("mode", "daily"),
            days=int(args.get("days", DAILY_DAYS)),
            max_catchup_days=int(args.get("max_catchup_days", MAX_CATCHUP_DAYS)),
            stale_ffill_days=int(args.get("stale_ffill_days", STALE_FFILL_DAYS)),
            start=args.get("start"),
            end=args.get("end"),
            dry_run=str(args.get("dry_run", "false")).lower() in ("1", "true", "yes"),
            only=[s.strip() for s in args["only"].split(",")] if args.get("only") else None,
            group=args.get("group"),
            workers=int(args.get("workers", 10)),
            skip_by_date=str(args.get("skip_by_date", "false")).lower() in ("1", "true", "yes"),
        )
    except Exception as ex:
        owen.log(f"ERROR {type(ex).__name__}: {ex}")
        return json.dumps({"error": f"{type(ex).__name__}: {ex}"}), 500, {"Content-Type": "application/json"}
    code = 500 if summary["reservoirs_failed"] else 200
    return json.dumps(summary), code, {"Content-Type": "application/json"}
