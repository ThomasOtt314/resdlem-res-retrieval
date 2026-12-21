#!/usr/bin/env python3
"""
Build the self-contained owen_code/config/ bundle from workspace metadata,
HDB data dictionary, REVAP reservoirs.csv, and USACE active/historical curves.

Run once after historical builds (or whenever new reservoirs are added):
    python tools/build_config_bundle.py
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

OWEN_DIR = Path(__file__).resolve().parent.parent
WORKSPACE = Path(os.environ.get("OWEN_WORKSPACE_DIR", r"D:\usace-reservoirs"))
CONFIG_DIR = OWEN_DIR / "config"
CURVES_DIR = OWEN_DIR / "curves"

if str(WORKSPACE) not in sys.path:
    sys.path.insert(0, str(WORKSPACE))

from daily_engine import (
    compute_reservoir_envelope,
    fit_empirical_ev_curve,
    load_best_curves,
    physical_bounds_mask,
    screen_daily_isolated_spikes,
)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    h.update(path.read_bytes())
    return h.hexdigest()[:16]


def main() -> None:
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Build unified reservoirs.csv (854 rows) combining merged_data/reservoirs_metadata.csv + legacy revap reservoirs.csv
    meta = pd.read_csv(WORKSPACE / "merged_data" / "reservoirs_metadata.csv", dtype=str).fillna("")
    revap_cfg = pd.read_csv(OWEN_DIR / "reservoirs.csv", dtype=str).fillna("")
    rc_map = {r["RES_NAME"]: r for _, r in revap_cfg.iterrows()}

    # Also grab USACE multi-survey flags from data/daily/daily_summary.csv
    usace_sum = pd.read_csv(WORKSPACE / "data" / "daily" / "daily_summary.csv")
    usace_multi_map = {}
    for _, r in usace_sum.iterrows():
        k = f"{r['office']}/{r['base_location']}"
        has_ms = (
            (pd.notna(r.get("area_curve_versions_used")) and float(r["area_curve_versions_used"]) > 1)
            or (pd.notna(r.get("volume_curve_versions_used")) and float(r["volume_curve_versions_used"]) > 1)
        )
        usace_multi_map[k] = bool(has_ms)

    cfg_rows = []
    for _, m in meta.iterrows():
        rname = m["revap_name"]
        rcr = rc_map.get(rname, {})
        all_offs = [s for s in m["usace_all_offices"].split(";") if s]
        u_multi = any(usace_multi_map.get(k, False) for k in all_offs)

        def rget(col: str) -> str:
            return str(rcr[col]) if len(rcr) and col in rcr else ""

        cfg_rows.append(
            {
                "res_id": m["res_id"],
                "RES_NAME": m["RES_NAME"],
                "reservoir_group": m["reservoir_group"],
                "latitude": m["latitude"],
                "longitude": m["longitude"],
                "state": m["state"],
                "nidid": m["nidid"],
                "project_owner": m["project_owner"],
                "owen_id": m["owen_id"],
                "in_revap": m["in_revap"],
                "revap_name": m["revap_name"],
                "revap_source": rget("source"),
                "revap_site": rget("site"),
                "revap_param": rget("param"),
                "revap_stat": rget("stat"),
                "revap_tz": rget("tz"),
                "start_year": rget("start_year"),
                "curve_type": rget("curve_type"),
                "area_curve": rget("area_curve"),
                "volume_curve": rget("volume_curve"),
                "curve_source": rget("curve_source"),
                "curve_year": rget("curve_year"),
                "elev_offset_ft": rget("elev_offset_ft"),
                "in_hdb": m["in_hdb"],
                "hdb_site_id": m["hdb_site_id"],
                "hdb_site_name": m["hdb_site_name"],
                "hdb_active_storage_revap_primary": m["hdb_active_storage_revap_primary"],
                "in_usace": m["in_usace"],
                "usace_office": m["usace_office"],
                "usace_base_location": m["usace_base_location"],
                "usace_all_offices": m["usace_all_offices"],
                "usace_multi_survey": str(u_multi),
                "usace_ignored_twdb_only": m["usace_ignored_twdb_only"],
            }
        )
    cfg_df = pd.DataFrame(cfg_rows)
    cfg_df.to_csv(CONFIG_DIR / "reservoirs.csv", index=False)
    print(f"Wrote config/reservoirs.csv ({len(cfg_df)} rows)")

    # 2. Compact HDB SDI map (only elevation, storage, area columns needed for daily updates)
    dd = pd.read_csv(WORKSPACE / "historical_data" / "res_param_files" / "hdb" / "data_dictionary.csv", dtype=str).fillna("")
    dd_keep = dd[dd["column"].isin(["pool_elevation_ft", "storage_af", "area_acres"])].copy()
    dd_keep = dd_keep[["site_id", "site_name", "column", "sdi", "datatype_id", "unit", "hdb_server"]].drop_duplicates(
        subset=["site_id", "column"]
    )
    dd_keep.to_csv(CONFIG_DIR / "hdb_sdi_map.csv", index=False)
    print(f"Wrote config/hdb_sdi_map.csv ({len(dd_keep)} series across {dd_keep['site_id'].nunique()} sites)")

    # 3. Fit & save empirical Elev->Area dV/dh curves for HDB-only sites without area_acres
    hdb_dir = WORKSPACE / "historical_data" / "res_param_files" / "hdb"
    hdb_files = {int(f.name.split("_", 1)[0]): f for f in hdb_dir.glob("*.csv") if f.name[0].isdigit()}
    hdb_emp_rows = []
    hdb_only = cfg_df[(cfg_df["in_hdb"] == "True") & (cfg_df["in_revap"] != "True") & (cfg_df["in_usace"] != "True")]
    for _, row in hdb_only.iterrows():
        sid = int(row["hdb_site_id"])
        p = hdb_files.get(sid)
        if not p:
            continue
        df = pd.read_csv(p, low_memory=False)
        if "area_acres" in df.columns and df["area_acres"].notna().any():
            continue
        if "pool_elevation_ft" not in df.columns or "storage_af" not in df.columns:
            continue
        df["date_dt"] = pd.to_datetime(df["date"], errors="coerce")
        df = df.dropna(subset=["date_dt"]).sort_values("date_dt")
        piv = pd.DataFrame({"date": df["date_dt"].dt.date})
        for sc, dc, prm in (("pool_elevation_ft", "elev_reported_ft", "Elev"), ("storage_af", "volume_reported_acft", "Stor")):
            vals = pd.to_numeric(df[sc], errors="coerce").to_numpy(dtype=np.float64)
            ok, clean = physical_bounds_mask(vals, prm)
            if prm == "Elev" and ok.any():
                env = compute_reservoir_envelope(clean[ok], "Elev")
                if env is not None:
                    ok &= (clean >= env[1]) & (clean <= env[2])
            clean[~ok] = np.nan
            piv[dc] = clean
        piv_clean, _ = screen_daily_isolated_spikes(piv)
        fit = fit_empirical_ev_curve(
            "HDB",
            row["res_id"],
            piv_clean["elev_reported_ft"].to_numpy(dtype=np.float64),
            piv_clean["volume_reported_acft"].to_numpy(dtype=np.float64),
        )
        if fit is not None:
            _, pts_rows = fit
            for pr in pts_rows:
                pr["hdb_site_id"] = str(sid)
                pr["res_id"] = row["res_id"]
                hdb_emp_rows.append(pr)
    hdb_emp_df = pd.DataFrame(hdb_emp_rows)
    hdb_emp_df.to_parquet(CONFIG_DIR / "hdb_empirical_curves.parquet", index=False)
    print(f"Wrote config/hdb_empirical_curves.parquet ({len(hdb_emp_df)} pts across {hdb_emp_df['res_id'].nunique() if len(hdb_emp_df) else 0} sites)")

    # 4. Copy USACE series registry, QC bounds, and empirical curves
    daily_dir = WORKSPACE / "data" / "daily"
    reg = pd.read_parquet(daily_dir / "daily_series_registry.parquet")
    reg.to_parquet(CONFIG_DIR / "usace_series_registry.parquet", index=False)
    print(f"Wrote config/usace_series_registry.parquet ({len(reg)} series)")

    qc = pd.read_parquet(daily_dir / "qc_bounds.parquet")
    qc.to_parquet(CONFIG_DIR / "usace_qc_bounds.parquet", index=False)
    print(f"Wrote config/usace_qc_bounds.parquet ({len(qc)} bounds)")

    u_emp = pd.read_parquet(daily_dir / "empirical_curves.parquet")
    u_emp.to_parquet(CONFIG_DIR / "usace_empirical_curves.parquet", index=False)
    print(f"Wrote config/usace_empirical_curves.parquet ({len(u_emp)} pts)")

    # 5. Export normalized USACE selected curves (all historical effective dates for selected specs, canonical ft/acre/ac-ft)
    cdir = WORKSPACE / "data" / "curves"
    timelines, sel_meta = load_best_curves(
        cdir / "rating_curves_history_metadata.parquet",
        cdir / "rating_curves_history_points.parquet",
    )
    curve_rows = []
    usace_manifest = {}
    for (off, base_loc, ctype), tl in sorted(timelines.items()):
        for c in tl.curves:
            # Downsample extreme dense curves (>800 pts) slightly if needed while keeping endpoints exact
            ind = c.ind_ft
            dep = c.dep_canonical
            key = f"{off}|{base_loc}|{ctype}|{c.rating_id}|{c.effective_date_str}"
            usace_manifest[key] = {
                "office": off,
                "base_location": base_loc,
                "curve_type": ctype,
                "rating_id": c.rating_id,
                "effective_date": c.effective_date_str,
                "num_points": int(len(ind)),
                "ind_min": round(float(ind[0]), 4),
                "ind_max": round(float(ind[-1]), 4),
                "dep_max": round(float(dep[-1]), 4),
            }
            for idx_pt, (iv, dv) in enumerate(zip(ind, dep)):
                curve_rows.append(
                    {
                        "office": off,
                        "base_location": base_loc,
                        "curve_type": ctype,
                        "rating_id": c.rating_id,
                        "effective_date": c.effective_date_str,
                        "point_order": idx_pt,
                        "ind_ft": float(iv),
                        "dep_canonical": float(dv),
                        "vertical_datum": c.vertical_datum or "",
                    }
                )
    u_curves_df = pd.DataFrame(curve_rows)
    u_curves_df.to_parquet(CONFIG_DIR / "usace_curves.parquet", index=False, compression="zstd")
    print(f"Wrote config/usace_curves.parquet ({len(u_curves_df):,} pts, {(CONFIG_DIR / 'usace_curves.parquet').stat().st_size / 1e6:.2f} MB)")

    # 6. Build curve_manifest.json (tracks hashes of owen_code/curves/*.csv + USACE curve signatures)
    local_curves_manifest = {}
    for f in sorted(CURVES_DIR.glob("*.csv")):
        local_curves_manifest[f.name] = {
            "sha256": sha256_file(f),
            "size": f.stat().st_size,
        }
    manifest = {
        "local_curves": local_curves_manifest,
        "usace_curves": usace_manifest,
    }
    (CONFIG_DIR / "curve_manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    print(f"Wrote config/curve_manifest.json ({len(local_curves_manifest)} local curves, {len(usace_manifest)} USACE curves)")

    # Report total owen_code/ size
    tot_bytes = sum(f.stat().st_size for f in OWEN_DIR.rglob("*") if f.is_file())
    print(f"\nTotal owen_code/ bundle size: {tot_bytes / 1e6:.2f} MB")


if __name__ == "__main__":
    main()
