#!/usr/bin/env python3
"""
update_curves.py -- Periodic rating-curve checker & historical re-evaluator for OWEN.

Checks two sources for rating-curve additions or revisions against config/curve_manifest.json:
  1. Local BOR/REVAP curves in curves/*.csv (SHA-256 hash comparison)
  2. Live USACE CWMS historical curves via the public CWMS Data API (new effective dates
     or modified curve point counts/bounds on selected rating_ids)

When any curve changes (or when reservoirs are specified via --force-res):
  - Updates config/usace_curves.parquet, config/reservoirs.csv (usace_multi_survey flag),
    and config/curve_manifest.json
  - Re-evaluates affected historical dates directly in by_reservoir/<RES_ID>.csv using the
    updated curves (recomputing area_m2, volume_m3, depth_m, and curve dates)
  - Optionally updates affected by_date/YYYY/MM/res_YYYYMMDD.csv snapshots and refreshes
    reservoirs_metadata.csv
  - Writes a detailed audit report to reports/curve_update_<date>.csv

Usage:
    python update_curves.py --dry-run                      # Check local + CWMS curves without writing
    python update_curves.py --local-only                   # Check only curves/*.csv edits
    python update_curves.py                                # Check & apply changes into D:/usace-reservoirs/merged_data
    python update_curves.py --only ABIQUIU_LAKE LAKE_MEAD  # Check a specific subset
    python update_curves.py --force-res LAKE_TAHOE         # Force historical re-evaluation on a site
    python update_curves.py --gcs --bucket owen-res-aev-data --project dri-owen
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd

OWEN_DIR = Path(__file__).resolve().parent
CONFIG_DIR = OWEN_DIR / "config"
CURVES_DIR = OWEN_DIR / "curves"
MANIFEST_PATH = CONFIG_DIR / "curve_manifest.json"
DEFAULT_LOCAL_DIR = Path(os.environ.get("OWEN_LOCAL_DATA_DIR", r"D:\usace-reservoirs\merged_data"))

if str(OWEN_DIR) not in sys.path:
    sys.path.insert(0, str(OWEN_DIR))

import main as owen_main
import owen


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    h.update(path.read_bytes())
    return h.hexdigest()[:16]


def load_manifest() -> dict[str, Any]:
    if not MANIFEST_PATH.exists():
        return {"local_curves": {}, "usace_curves": {}}
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def save_manifest(manifest: dict[str, Any]) -> None:
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=1), encoding="utf-8")


# ============================================================================
# 1. Detect Local BOR/REVAP Curve Changes
# ============================================================================

def check_local_curves(res_df: pd.DataFrame, manifest: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], set[str]]:
    """Return (new_local_manifest, affected_res_ids) for added or modified owen_code/curves/*.csv files."""
    old_local = manifest.get("local_curves", {})
    new_local: dict[str, dict[str, Any]] = {}
    changed_stems: set[str] = set()

    for f in sorted(CURVES_DIR.glob("*.csv")):
        h = sha256_file(f)
        sz = f.stat().st_size
        new_local[f.name] = {"sha256": h, "size": sz}
        prev = old_local.get(f.name)
        if prev is None or prev.get("sha256") != h:
            changed_stems.add(f.stem)

    affected: set[str] = set()
    if changed_stems:
        mask = res_df["area_curve"].isin(changed_stems) | res_df["volume_curve"].isin(changed_stems)
        affected = set(res_df.loc[mask, "res_id"].tolist())
    return new_local, affected


# ============================================================================
# 2. Check Live USACE CWMS API for New/Revised Historical Rating Curves
# ============================================================================

def _parse_cwms_rating_points(rating_obj: dict[str, Any]) -> tuple[np.ndarray, np.ndarray]:
    pts = rating_obj.get("rating-points", {}).get("point") or []
    if not pts:
        # Alternate CDA JSON format: simple-rating -> rating-points -> point
        sr = rating_obj.get("simple-rating") or {}
        pts = sr.get("rating-points", {}).get("point") or []
    xs, ys = [], []
    for p in pts:
        try:
            xv = float(p["ind"])
            yv = float(p["dep"])
            if np.isfinite(xv) and np.isfinite(yv):
                xs.append(xv)
                ys.append(yv)
        except (KeyError, TypeError, ValueError):
            continue
    if len(xs) < 2:
        return np.array([]), np.array([])
    order = np.argsort(xs)
    return np.asarray(xs, dtype=np.float64)[order], np.asarray(ys, dtype=np.float64)[order]


def _normalize_cwms_curve(
    ind: np.ndarray, dep: np.ndarray, ctype: str, units_str: str
) -> tuple[np.ndarray, np.ndarray]:
    parts = [u.strip().lower() for u in (units_str or "").split(";")]
    ind_u = parts[0] if len(parts) >= 1 else ""
    dep_u = parts[1] if len(parts) >= 2 else ""
    if ind_u in ("m", "meter", "meters"):
        ind = ind * owen.M_TO_FT
    if ctype.endswith(";Area"):
        if dep_u in ("m2", "sq m", "sqm"):
            dep = dep * owen.M2_TO_ACRE
        elif dep_u in ("ft2", "sq ft", "sqft"):
            dep = dep * owen.FT2_TO_ACRE
    elif ctype.endswith(";Stor"):
        if dep_u in ("m3",):
            dep = dep * owen.M3_TO_ACFT
        elif dep_u in ("kaf", "1000 ac-ft"):
            dep = dep * 1000.0
    return ind, dep


def fetch_cwms_rating_versions(office: str, base_loc: str, ctype: str, rating_id: str) -> list[dict[str, Any]]:
    """Query CWMS CDA for all effective-dated versions of one selected rating_id."""
    enc = urllib.parse.quote(rating_id, safe="")
    url = f"{owen.CWMS_BASE}/ratings/{enc}"
    r = owen.http_get(
        url,
        params={"office": office, "method": "EAGER"},
        headers={"Accept": "application/json;version=2"},
        timeout=45,
    )
    payload = r.json()
    ratings = payload.get("ratings", {}).get("simple-rating") or []
    if isinstance(ratings, dict):
        ratings = [ratings]

    versions: list[dict[str, Any]] = []
    for ro in ratings:
        if ro.get("active") is False:
            continue
        eff_raw = ro.get("effective-date") or ""
        try:
            eff_str = str(pd.to_datetime(eff_raw, utc=True).date())
        except Exception:
            eff_str = "1900-01-01"
        units_str = str(ro.get("units-id") or "")
        ind, dep = _parse_cwms_rating_points(ro)
        if len(ind) < 2:
            continue
        ind, dep = _normalize_cwms_curve(ind, dep, ctype, units_str)
        # Guard against placeholder [0, 1] curves
        if float(dep[-1]) <= 1.0 and float(ind[-1]) <= 2.0:
            continue
        versions.append(
            {
                "office": office,
                "base_location": base_loc,
                "curve_type": ctype,
                "rating_id": rating_id,
                "effective_date": eff_str,
                "ind_ft": ind,
                "dep_canonical": dep,
                "vertical_datum": str(ro.get("vertical-datum-info", {}).get("native-datum") or ""),
            }
        )
    return versions


def check_cwms_curves(
    res_df: pd.DataFrame,
    manifest: dict[str, Any],
    workers: int = 8,
) -> tuple[dict[str, dict[str, Any]], dict[str, str], list[dict[str, Any]]]:
    """
    Check CWMS API for all USACE rating_ids linked to res_df.
    Returns (new_usace_manifest_entries, {res_id: earliest_changed_effective_date}, new_curve_point_rows).
    """
    old_usace = manifest.get("usace_curves", {})
    curves_pq = CONFIG_DIR / "usace_curves.parquet"
    existing_curves = pd.read_parquet(curves_pq) if curves_pq.exists() else pd.DataFrame()

    # Map (office, base_location) -> set of res_ids
    ob_to_rids: dict[tuple[str, str], set[str]] = {}
    for _, r in res_df.iterrows():
        if str(r["usace_ignored_twdb_only"]).lower() == "true":
            continue
        for pair in str(r["usace_all_offices"]).split(";"):
            if "/" in pair:
                o, b = pair.split("/", 1)
                ob_to_rids.setdefault((o, b), set()).add(str(r["res_id"]))

    # Collect unique (office, base_location, curve_type, rating_id) to query
    specs = []
    if not existing_curves.empty:
        for (o, b, ct, rid), _ in existing_curves.groupby(["office", "base_location", "curve_type", "rating_id"], sort=False):
            if (str(o), str(b)) in ob_to_rids:
                specs.append((str(o), str(b), str(ct), str(rid)))

    owen.log(f"Checking {len(specs)} USACE CWMS rating specs across {workers} workers...")
    updated_entries = dict(old_usace)
    affected_since: dict[str, str] = {}
    replacement_rows: list[dict[str, Any]] = []
    changed_specs: set[tuple[str, str, str, str]] = set()
    failed = 0

    def _check_one(spec: tuple[str, str, str, str]):
        o, b, ct, rid = spec
        return spec, fetch_cwms_rating_versions(o, b, ct, rid)

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futs = {pool.submit(_check_one, sp): sp for sp in specs}
        for i, fut in enumerate(as_completed(futs), 1):
            sp = futs[fut]
            o, b, ct, rid = sp
            try:
                _, vers = fut.result()
            except Exception as ex:
                failed += 1
                owen.log(f"  WARN CWMS curve check failed for {o}/{rid}: {ex}")
                continue

            spec_changed = False
            earliest_eff = "9999-12-31"
            for v in vers:
                key = f"{o}|{b}|{ct}|{rid}|{v['effective_date']}"
                sig = {
                    "office": o,
                    "base_location": b,
                    "curve_type": ct,
                    "rating_id": rid,
                    "effective_date": v["effective_date"],
                    "num_points": int(len(v["ind_ft"])),
                    "ind_min": round(float(v["ind_ft"][0]), 4),
                    "ind_max": round(float(v["ind_ft"][-1]), 4),
                    "dep_max": round(float(v["dep_canonical"][-1]), 4),
                }
                prev = old_usace.get(key)
                if prev != sig:
                    spec_changed = True
                    earliest_eff = min(earliest_eff, v["effective_date"])
                    updated_entries[key] = sig

            if spec_changed:
                changed_specs.add(sp)
                for res_id in ob_to_rids.get((o, b), set()):
                    affected_since[res_id] = min(affected_since.get(res_id, "9999-12-31"), earliest_eff)
                for v in vers:
                    for idx_pt, (iv, dv) in enumerate(zip(v["ind_ft"], v["dep_canonical"])):
                        replacement_rows.append(
                            {
                                "office": o,
                                "base_location": b,
                                "curve_type": ct,
                                "rating_id": rid,
                                "effective_date": v["effective_date"],
                                "point_order": idx_pt,
                                "ind_ft": float(iv),
                                "dep_canonical": float(dv),
                                "vertical_datum": v["vertical_datum"],
                            }
                        )
            if i % 100 == 0 or i == len(specs):
                owen.log(f"  Checked {i}/{len(specs)} specs ({len(changed_specs)} changed, {failed} errors)")

    # Splice updated specs into usace_curves.parquet (return df to write if not dry-run)
    if changed_specs and replacement_rows:
        if not existing_curves.empty:
            spec_keys = existing_curves[["office", "base_location", "curve_type", "rating_id"]].apply(tuple, axis=1)
            keep_old = existing_curves[~spec_keys.isin(changed_specs)]
            new_df = pd.concat([keep_old, pd.DataFrame(replacement_rows)], ignore_index=True)
        else:
            new_df = pd.DataFrame(replacement_rows)
    else:
        new_df = existing_curves

    return updated_entries, affected_since, new_df


# ============================================================================
# 3. Historical Re-Evaluation for Reservoirs with Updated Curves
# ============================================================================

def reevaluate_reservoir_history(
    res: Any,
    df: pd.DataFrame,
    since_date: str,
    local_changed: bool,
    cwms_changed: bool,
    process_date: str,
) -> tuple[pd.DataFrame, int]:
    """
    Re-evaluate curve-derived historical rows in `df` using freshly loaded curves.
    Never modifies TWDB or directly reported (method == 'reported') rows.
    Returns (updated_df, n_rows_modified).
    """
    if df.empty or str(res.reservoir_group).upper() == "TWDB":
        return df, 0

    out = df.copy()
    dates = out["date"].astype(str).to_numpy()
    ords = np.array([dt.date.fromisoformat(d[:10]).toordinal() for d in dates], dtype=np.int64)
    stage_m = pd.to_numeric(out["stage_m"], errors="coerce").to_numpy(dtype=np.float64)
    elev_ft = stage_m * owen.M_TO_FT

    area_m2 = pd.to_numeric(out["area_m2"], errors="coerce").to_numpy(dtype=np.float64, copy=True)
    vol_m3 = pd.to_numeric(out["volume_m3"], errors="coerce").to_numpy(dtype=np.float64, copy=True)
    a_src = out["area_source"].fillna("").astype(str).to_numpy()
    v_src = out["volume_source"].fillna("").astype(str).to_numpy()
    a_meth = out["area_method"].fillna("").astype(str).to_numpy()
    v_meth = out["volume_method"].fillna("").astype(str).to_numpy()
    a_cd = out["area_curve_date"].fillna("").astype(str).to_numpy(dtype=object, copy=True)
    v_cd = out["volume_curve_date"].fillna("").astype(str).to_numpy(dtype=object, copy=True)

    changed_mask = np.zeros(len(out), dtype=bool)
    in_date = dates >= since_date

    # A. Re-evaluate local REVAP/BOR curves (Table or ACAP32) across entire record where REVAP curve was used
    if local_changed and np.isfinite(elev_ft).any():
        r_cyear = owen._clean_str(res.curve_year)
        a_revap = in_date & np.isin(a_src, ["REVAP_BOR", "HDB_ELEV+REVAP_CURVE"]) & (a_meth != "ffill") & np.isfinite(elev_ft)
        if a_revap.any():
            new_a = owen.lookup_revap_curve(res, elev_ft[a_revap], "area") * owen.ACRE_TO_M2
            ok = np.isfinite(new_a)
            pos = np.flatnonzero(a_revap)[ok]
            if len(pos):
                diff = ~np.isclose(area_m2[pos], new_a[ok], rtol=1e-4, atol=1.0, equal_nan=False)
                area_m2[pos] = new_a[ok]
                a_cd[pos] = r_cyear
                changed_mask[pos[diff]] = True

        v_revap = in_date & np.isin(v_src, ["REVAP_BOR", "HDB_ELEV+REVAP_CURVE"]) & (v_meth != "ffill") & np.isfinite(elev_ft)
        if v_revap.any():
            new_v = owen.lookup_revap_curve(res, elev_ft[v_revap], "volume") * owen.ACFT_TO_M3
            ok = np.isfinite(new_v)
            pos = np.flatnonzero(v_revap)[ok]
            if len(pos):
                diff = ~np.isclose(vol_m3[pos], new_v[ok], rtol=1e-4, atol=1.0, equal_nan=False)
                vol_m3[pos] = new_v[ok]
                v_cd[pos] = r_cyear
                changed_mask[pos[diff]] = True

    # B. Re-evaluate USACE time-varying CWMS curves on all curve-derived USACE rows >= since_date
    if cwms_changed and np.isfinite(elev_ft).any():
        pairs = [tuple(x.split("/", 1)) for x in str(res.usace_all_offices).split(";") if "/" in x]
        for off, bl in pairs:
            tag = f"USACE:{off}"
            t_ea = owen.ASSETS.usace_curves.get((off, bl, "Elev;Area"))
            t_sa = owen.ASSETS.usace_curves.get((off, bl, "Stage;Area"))
            t_es = owen.ASSETS.usace_curves.get((off, bl, "Elev;Stor"))
            t_ss = owen.ASSETS.usace_curves.get((off, bl, "Stage;Stor"))

            # Area re-evaluation
            a_u = in_date & (a_src == tag) & pd.Series(a_meth).str.startswith("derived_").to_numpy() & np.isfinite(elev_ft)
            if a_u.any():
                pos_all = np.flatnonzero(a_u)
                new_a = np.full(len(pos_all), np.nan)
                new_e = np.full(len(pos_all), "", dtype=object)
                for tl, mode in ((t_ea, "interp"), (t_sa, "interp"), (t_es, "dvdh"), (t_ss, "dvdh")):
                    if tl is None:
                        continue
                    need = ~np.isfinite(new_a)
                    if need.any():
                        ad, ed = tl.evaluate(ords[pos_all[need]], elev_ft[pos_all[need]], mode=mode)
                        ok = np.isfinite(ad)
                        loc = np.flatnonzero(need)[ok]
                        new_a[loc] = ad[ok] * owen.ACRE_TO_M2
                        new_e[loc] = ed[ok]
                ok_f = np.isfinite(new_a)
                if ok_f.any():
                    p = pos_all[ok_f]
                    diff = (~np.isclose(area_m2[p], new_a[ok_f], rtol=1e-4, atol=1.0, equal_nan=False)) | (a_cd[p] != new_e[ok_f])
                    area_m2[p] = new_a[ok_f]
                    a_cd[p] = new_e[ok_f]
                    changed_mask[p[diff]] = True

            # Volume re-evaluation
            v_u = in_date & (v_src == tag) & pd.Series(v_meth).str.startswith("derived_").to_numpy() & np.isfinite(elev_ft)
            if v_u.any():
                pos_all = np.flatnonzero(v_u)
                new_v = np.full(len(pos_all), np.nan)
                new_e = np.full(len(pos_all), "", dtype=object)
                for tl in (t_es, t_ss):
                    if tl is None:
                        continue
                    need = ~np.isfinite(new_v)
                    if need.any():
                        vd, ed = tl.evaluate(ords[pos_all[need]], elev_ft[pos_all[need]], mode="interp")
                        ok = np.isfinite(vd)
                        loc = np.flatnonzero(need)[ok]
                        new_v[loc] = vd[ok] * owen.ACFT_TO_M3
                        new_e[loc] = ed[ok]
                ok_f = np.isfinite(new_v)
                if ok_f.any():
                    p = pos_all[ok_f]
                    diff = (~np.isclose(vol_m3[p], new_v[ok_f], rtol=1e-4, atol=1.0, equal_nan=False)) | (v_cd[p] != new_e[ok_f])
                    vol_m3[p] = new_v[ok_f]
                    v_cd[p] = new_e[ok_f]
                    changed_mask[p[diff]] = True

    n_mod = int(changed_mask.sum())
    if n_mod == 0:
        return df, 0

    out["area_m2"] = area_m2
    out["volume_m3"] = vol_m3
    out["area_curve_date"] = a_cd
    out["volume_curve_date"] = v_cd
    valid_d = np.isfinite(area_m2) & np.isfinite(vol_m3) & (area_m2 > owen.MIN_AREA_M2_FOR_DEPTH) & (vol_m3 >= 0.0)
    out["depth_m"] = np.where(valid_d, vol_m3 / np.where(valid_d, area_m2, 1.0), np.nan)
    out.loc[changed_mask, "process_date"] = process_date
    return out, n_mod


# ============================================================================
# Main CLI
# ============================================================================

def main(argv: Optional[list[str]] = None) -> None:
    ap = argparse.ArgumentParser(description="Check for rating-curve updates and rebuild affected historical dates.")
    ap.add_argument("--local-only", action="store_true", help="Only check curves/*.csv (skip live CWMS API check)")
    ap.add_argument("--only", nargs="+", help="Check only specific res_id or RES_NAME values")
    ap.add_argument("--force-res", nargs="+", help="Force historical curve re-evaluation on these res_id/RES_NAME values")
    ap.add_argument("--workers", type=int, default=8, help="Concurrent CWMS API threads (default: 8)")
    ap.add_argument("--skip-by-date", action="store_true", help="Skip rewriting affected by_date/ snapshot files")
    ap.add_argument("--dry-run", action="store_true", help="Check and preview historical changes without writing files")
    ap.add_argument("--local-dir", default=str(DEFAULT_LOCAL_DIR), help=f"Local data store root (default: {DEFAULT_LOCAL_DIR})")
    ap.add_argument("--gcs", action="store_true", help="Read/write GCS bucket instead of local folder")
    ap.add_argument("--bucket", help="GCS bucket override (with --gcs, default: owen-res-aev-data)")
    ap.add_argument("--project", help="GCP project override (with --gcs, default: dri-owen)")
    a = ap.parse_args(argv)

    t0 = time.time()
    process_date = dt.date.today().isoformat()
    res_df = owen.load_reservoirs()
    check_df = res_df
    if a.only:
        want = {s.strip().upper() for s in a.only}
        check_df = res_df[res_df["res_id"].str.upper().isin(want) | res_df["RES_NAME"].str.upper().isin(want)].reset_index(drop=True)

    manifest = load_manifest()
    new_local_manifest, local_affected = check_local_curves(check_df, manifest)
    owen.log(f"Local curves check: {len(local_affected)} reservoir(s) changed -> {sorted(local_affected)[:10]}")

    cwms_affected_since: dict[str, str] = {}
    new_usace_manifest = manifest.get("usace_curves", {})
    new_usace_curves_df: Optional[pd.DataFrame] = None
    if not a.local_only:
        new_usace_manifest, cwms_affected_since, new_usace_curves_df = check_cwms_curves(check_df, manifest, workers=a.workers)
        owen.log(f"CWMS curves check: {len(cwms_affected_since)} reservoir(s) changed")

    forced_rids: set[str] = set()
    if a.force_res:
        fw = {s.strip().upper() for s in a.force_res}
        forced_rids = set(res_df.loc[res_df["res_id"].str.upper().isin(fw) | res_df["RES_NAME"].str.upper().isin(fw), "res_id"])

    all_affected = sorted(local_affected | set(cwms_affected_since.keys()) | forced_rids)
    if not all_affected:
        owen.log(f"All rating curves are up to date (checked in {time.time() - t0:.1f}s). No historical updates needed.")
        return

    # Save updated bundled USACE curves & manifest before reloading ASSETS for historical re-evaluation
    if not a.dry_run:
        if new_usace_curves_df is not None and cwms_affected_since:
            new_usace_curves_df.to_parquet(CONFIG_DIR / "usace_curves.parquet", index=False, compression="zstd")
            # Update usace_multi_survey flag in config/reservoirs.csv if any site crossed >1 survey
            ver_cnts = new_usace_curves_df.groupby(["office", "base_location"])["effective_date"].nunique().to_dict()
            for idx_r, row in res_df.iterrows():
                pairs = [tuple(x.split("/", 1)) for x in str(row["usace_all_offices"]).split(";") if "/" in x]
                if any(ver_cnts.get(p, 0) > 1 for p in pairs):
                    res_df.at[idx_r, "usace_multi_survey"] = "True"
            res_df.to_csv(CONFIG_DIR / "reservoirs.csv", index=False, lineterminator="\n")
        save_manifest({"local_curves": new_local_manifest, "usace_curves": new_usace_manifest})

    # Force reload of ASSETS so re-evaluation uses the updated curves
    owen.ASSETS._loaded = False
    owen.ASSETS._revap_curves.clear()
    owen.ASSETS.ensure_loaded()

    store = owen_main.GCSStore(a.bucket or owen_main.BUCKET, a.project or owen_main.PROJECT) if a.gcs else owen_main.LocalStore(a.local_dir)
    res_by_id = {str(r.res_id): r for r in res_df.itertuples(index=False)}

    report_rows = []
    updated_full: dict[str, pd.DataFrame] = {}
    changed_by_date: dict[str, list[pd.DataFrame]] = {}

    for rid in all_affected:
        res = res_by_id[rid]
        txt = store.read(owen_main.res_path(rid))
        if not txt:
            report_rows.append({"res_id": rid, "status": "no_existing_file", "rows_modified": 0, "since_date": ""})
            continue
        old_df = owen_main.read_res_csv(txt)
        is_loc = (rid in local_affected) or (rid in forced_rids)
        is_cwms = (rid in cwms_affected_since) or (rid in forced_rids)
        since = "1900-01-01" if is_loc else cwms_affected_since.get(rid, "1900-01-01")

        new_df, n_mod = reevaluate_reservoir_history(res, old_df, since, is_loc, is_cwms, process_date)
        report_rows.append(
            {
                "res_id": rid,
                "RES_NAME": res.RES_NAME,
                "local_curve_changed": is_loc,
                "cwms_curve_changed": is_cwms,
                "since_date": since,
                "rows_modified": n_mod,
                "total_rows": len(new_df),
                "status": "updated" if n_mod > 0 else "no_value_change",
            }
        )
        if n_mod > 0:
            updated_full[rid] = new_df
            if not a.dry_run:
                store.write(owen_main.res_path(rid), new_df.to_csv(index=False, lineterminator="\n"))
                if not a.skip_by_date:
                    mod_rows = new_df[new_df["process_date"] == process_date].copy()
                    if not mod_rows.empty:
                        mod_rows.insert(0, "res_id", rid)
                        changed_by_date.setdefault("__ALL__", []).append(mod_rows[owen_main.DAY_COLS])

    # Update affected by_date/ snapshots if they already exist in store
    day_files_touched = 0
    if not a.skip_by_date and changed_by_date.get("__ALL__") and not a.dry_run:
        all_mod = pd.concat(changed_by_date["__ALL__"], ignore_index=True)
        for dstr, grp in all_mod.groupby("date", sort=False):
            if store.read(owen_main.day_path(str(dstr))) is not None:
                owen_main.update_day_file(store, str(dstr), grp, set(grp["res_id"].unique()), dry_run=False)
                day_files_touched += 1

    meta_ok = owen_main.refresh_metadata(store, updated_full, a.dry_run)
    rep_df = pd.DataFrame(report_rows)
    if not a.dry_run:
        store.write(f"reports/curve_update_{process_date}.csv", rep_df.to_csv(index=False, lineterminator="\n"))

    owen.log(
        f"Curve update complete in {time.time() - t0:.1f}s | checked={len(check_df)} "
        f"affected={len(all_affected)} updated_files={len(updated_full)} "
        f"by_date_updated={day_files_touched} meta_refreshed={meta_ok} dry_run={a.dry_run}"
    )
    print(rep_df.to_string(index=False))


if __name__ == "__main__":
    main()
