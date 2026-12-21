"""
owen.py -- Unified daily reservoir pipeline (TWDB + Reclamation/REVAP + HDB + USACE)

Self-contained core module used by main.py (Cloud Function & local runner) and
update_curves.py. Everything it needs sits inside owen_code/:
    config/reservoirs.csv             Master 854-reservoir config & crosswalk
    config/hdb_sdi_map.csv            USBR HDB SDI lookup (elev, stor, area)
    config/hdb_empirical_curves.parquet  Empirical dV/dh area curves for HDB-only sites
    config/usace_series_registry.parquet Authoritative CWMS ts_ids
    config/usace_curves.parquet       Normalized active + historical USACE curves
    config/usace_empirical_curves.parquet USACE empirical dV/dh area curves
    config/usace_qc_bounds.parquet    Per-reservoir USACE QA/QC envelopes
    curves/                           BOR/REVAP Table & ACAP32 rating curves

Output columns (SI units, blank/NaN for missing, matching merged_data/by_reservoir/):
    RES_NAME, date, stage_m, area_m2, volume_m3, depth_m,
    qflag, stage_qflag, area_qflag, volume_qflag,
    source, stage_source, area_source, volume_source, depth_source,
    area_method, volume_method, area_curve_date, volume_curve_date,
    is_mixed_source, process_date
"""
from __future__ import annotations

import csv
import datetime as dt
import os
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

HERE = Path(__file__).resolve().parent
CONFIG_DIR = HERE / "config"
CURVES_DIR = HERE / "curves"

TIMEOUT = 60
TRIES = 3
CONTEXT_DAYS = 45  # Trailing days fetched before window_start for rolling QA/QC & ffill seed

# Exact SI conversion factors
FT_TO_M = 0.3048
M_TO_FT = 1.0 / FT_TO_M
ACRE_TO_M2 = 4046.8564224
M2_TO_ACRE = 1.0 / ACRE_TO_M2
FT2_TO_ACRE = 1.0 / 43560.0
ACFT_TO_M3 = 1233.48183754752
M3_TO_ACFT = 1.0 / ACFT_TO_M3
MIN_AREA_M2_FOR_DEPTH = 0.1 * ACRE_TO_M2  # ~404.7 m2 (0.1 acre)

CWMS_BASE = "https://cwms-data.usace.army.mil/cwms-data"
HDB_URL = "https://www.usbr.gov/pn-bin/hdb/hdb.pl"
CWMS_QC_DROP_MASK = 4 | 16  # MISSING (bit 2) | REJECTED (bit 4)

OUT_COLS = [
    "RES_NAME",
    "date",
    "stage_m",
    "area_m2",
    "volume_m3",
    "depth_m",
    "qflag",
    "stage_qflag",
    "area_qflag",
    "volume_qflag",
    "source",
    "stage_source",
    "area_source",
    "volume_source",
    "depth_source",
    "area_method",
    "volume_method",
    "area_curve_date",
    "volume_curve_date",
    "is_mixed_source",
    "process_date",
]

# TWDB reservoirs capped at max published area when water_level exceeds curve top
AREA_CAP_RESERVOIRS = {"COMANCHE CREEK RESERVOIR"}

# BOR/REVAP 3-step outlier thresholds (matching original revap.py)
RANGE_ABOVE_FT = 100.0
RANGE_BELOW_FT = 50.0
GROSS_WINDOW = 31
GROSS_FT = 100.0
SPIKE_K = 5.0
SPIKE_FLOOR_FT = 3.0
NOISE_WINDOW = 31
SPIKE_MAX_LEN = 2
SPIKE_MAX_GAP = 3

_lock = threading.Lock()
_thread_local = threading.local()


def log(msg: str) -> None:
    with _lock:
        print(f"{dt.datetime.now():%H:%M:%S} {msg}", flush=True)


def _session() -> requests.Session:
    s = getattr(_thread_local, "session", None)
    if s is None:
        s = requests.Session()
        s.headers["User-Agent"] = "owen-reservoirs/1.0 (python-requests)"
        retry = Retry(
            total=3,
            backoff_factor=0.8,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",),
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=16, pool_maxsize=16)
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        _thread_local.session = s
    return s


def http_get(url: str, timeout: int = TIMEOUT, **kw: Any) -> requests.Response:
    r = _session().get(url, timeout=timeout, **kw)
    r.raise_for_status()
    return r


def num(values: Any) -> pd.Series:
    s = pd.Series(values, dtype="object").astype(str).str.strip()
    return pd.to_numeric(s.replace({"": np.nan, "nan": np.nan, "None": np.nan}), errors="coerce")


def _as_bool(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in ("true", "1", "yes")


def _clean_str(v: Any) -> str:
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return ""
    s = str(v).strip()
    return "" if s.lower() == "nan" else s


# ============================================================================
# Static Assets Loader (curves, registries, QC bounds)
# ============================================================================

@dataclass
class CurveVersion:
    effective_date: dt.date
    effective_date_str: str
    rating_id: str
    ind_ft: np.ndarray
    dep_canonical: np.ndarray  # acres (Area) or ac-ft (Stor)

    def interpolate(self, x: np.ndarray, tol_ft: float = 0.05) -> np.ndarray:
        out = np.full(len(x), np.nan, dtype=np.float64)
        if len(self.ind_ft) < 2:
            return out
        lo, hi = float(self.ind_ft[0]), float(self.ind_ft[-1])
        ok = np.isfinite(x) & (x >= lo - tol_ft) & (x <= hi + tol_ft)
        if ok.any():
            out[ok] = np.interp(np.clip(x[ok], lo, hi), self.ind_ft, self.dep_canonical)
        return out

    def inverse_interpolate(self, y: np.ndarray) -> np.ndarray:
        out = np.full(len(y), np.nan, dtype=np.float64)
        if len(self.dep_canonical) < 2:
            return out
        order = np.argsort(self.dep_canonical)
        ys, xs = self.dep_canonical[order], self.ind_ft[order]
        keep = np.concatenate(([True], np.diff(ys) > 0))
        yu, xu = ys[keep], xs[keep]
        if len(yu) < 2:
            return out
        ok = np.isfinite(y) & (y >= float(yu[0])) & (y <= float(yu[-1]))
        if ok.any():
            out[ok] = np.interp(y[ok], yu, xu)
        return out

    def derivative_area_acres(self, x: np.ndarray, tol_ft: float = 0.05) -> np.ndarray:
        out = np.full(len(x), np.nan, dtype=np.float64)
        if len(self.ind_ft) < 2:
            return out
        dh = np.diff(self.ind_ft)
        dv = np.diff(self.dep_canonical)
        ok_seg = dh > 1e-6
        if not ok_seg.any():
            return out
        mids = 0.5 * (self.ind_ft[:-1][ok_seg] + self.ind_ft[1:][ok_seg])
        slopes = np.maximum(0.0, dv[ok_seg] / dh[ok_seg])
        lo, hi = float(self.ind_ft[0]), float(self.ind_ft[-1])
        ok = np.isfinite(x) & (x >= lo - tol_ft) & (x <= hi + tol_ft)
        if ok.any():
            out[ok] = np.interp(np.clip(x[ok], float(mids[0]), float(mids[-1])), mids, slopes)
        return out


class CurveTimeline:
    def __init__(self, versions: list[CurveVersion]) -> None:
        self.versions = sorted(versions, key=lambda c: c.effective_date)
        self.eff_ords = np.array([c.effective_date.toordinal() for c in self.versions], dtype=np.int64)

    def evaluate(self, date_ords: np.ndarray, vals: np.ndarray, mode: str = "interp") -> tuple[np.ndarray, np.ndarray]:
        n = len(vals)
        out_v = np.full(n, np.nan, dtype=np.float64)
        out_e = np.full(n, "", dtype=object)
        if not self.versions or n == 0:
            return out_v, out_e
        if len(self.versions) == 1:
            c = self.versions[0]
            if mode == "interp":
                out_v = c.interpolate(vals)
            elif mode == "dvdh":
                out_v = c.derivative_area_acres(vals)
            else:
                out_v = c.inverse_interpolate(vals)
            out_e[np.isfinite(out_v)] = c.effective_date_str
            return out_v, out_e

        idx = np.clip(np.searchsorted(self.eff_ords, date_ords, side="right") - 1, 0, len(self.versions) - 1)
        for ci in np.unique(idx):
            mask = idx == ci
            c = self.versions[int(ci)]
            sub = vals[mask]
            if mode == "interp":
                res = c.interpolate(sub)
            elif mode == "dvdh":
                res = c.derivative_area_acres(sub)
            else:
                res = c.inverse_interpolate(sub)
            out_v[mask] = res
            ok_loc = np.isfinite(res)
            if ok_loc.any():
                pos = np.flatnonzero(mask)[ok_loc]
                out_e[pos] = c.effective_date_str
        return out_v, out_e


class Assets:
    """Thread-safe lazy cache for bundled config tables and rating curves."""

    def __init__(self) -> None:
        self._loaded = False
        self.hdb_sdis: dict[str, list[dict[str, str]]] = {}
        self.hdb_emp: dict[str, CurveTimeline] = {}
        self.usace_reg: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self.usace_qc: dict[tuple[str, str, str], tuple[float, float]] = {}
        self.usace_curves: dict[tuple[str, str, str], CurveTimeline] = {}
        self._revap_curves: dict[tuple[str, Optional[str]], Optional[pd.DataFrame]] = {}

    def ensure_loaded(self) -> None:
        with _lock:
            if self._loaded:
                return
            # 1. HDB SDI map
            hp = CONFIG_DIR / "hdb_sdi_map.csv"
            if hp.exists():
                df = pd.read_csv(hp, dtype=str).fillna("")
                for r in df.to_dict(orient="records"):
                    self.hdb_sdis.setdefault(r["site_id"], []).append(r)

            # 2. HDB empirical curves
            hep = CONFIG_DIR / "hdb_empirical_curves.parquet"
            if hep.exists():
                df = pd.read_parquet(hep)
                if not df.empty:
                    for rid, grp in df.groupby("res_id", sort=False):
                        g = grp.sort_values("elev_ft")
                        cv = CurveVersion(
                            effective_date=dt.date(1900, 1, 1),
                            effective_date_str="empirical",
                            rating_id=f"{rid}.Empirical",
                            ind_ft=g["elev_ft"].to_numpy(dtype=np.float64),
                            dep_canonical=g["area_acres"].to_numpy(dtype=np.float64),
                        )
                        self.hdb_emp[str(rid)] = CurveTimeline([cv])

            # 3. USACE series registry
            rp = CONFIG_DIR / "usace_series_registry.parquet"
            if rp.exists():
                df = pd.read_parquet(rp)
                for r in df.to_dict(orient="records"):
                    self.usace_reg.setdefault((str(r["office"]), str(r["reservoir_base_location"])), []).append(r)

            # 4. USACE QC bounds
            qp = CONFIG_DIR / "usace_qc_bounds.parquet"
            if qp.exists():
                df = pd.read_parquet(qp)
                for r in df.to_dict(orient="records"):
                    self.usace_qc[(str(r["office"]), str(r["reservoir_base_location"]), str(r["base_parameter"]))] = (
                        float(r["min_valid"]),
                        float(r["max_valid"]),
                    )

            # 5. USACE active + historical normalized curves
            cp = CONFIG_DIR / "usace_curves.parquet"
            if cp.exists():
                df = pd.read_parquet(cp)
                if not df.empty:
                    grouped: dict[tuple[str, str, str], list[CurveVersion]] = {}
                    for (off, bl, ctype, rid, eff), grp in df.groupby(
                        ["office", "base_location", "curve_type", "rating_id", "effective_date"], sort=False
                    ):
                        g = grp.sort_values("point_order")
                        eff_s = str(eff)
                        try:
                            eff_d = dt.date.fromisoformat(eff_s[:10])
                        except ValueError:
                            eff_d = dt.date(1900, 1, 1)
                        grouped.setdefault((str(off), str(bl), str(ctype)), []).append(
                            CurveVersion(
                                effective_date=eff_d,
                                effective_date_str=eff_s,
                                rating_id=str(rid),
                                ind_ft=g["ind_ft"].to_numpy(dtype=np.float64),
                                dep_canonical=g["dep_canonical"].to_numpy(dtype=np.float64),
                            )
                        )
                    for k, vers in grouped.items():
                        self.usace_curves[k] = CurveTimeline(vers)

            # 6. USACE empirical curves
            uep = CONFIG_DIR / "usace_empirical_curves.parquet"
            if uep.exists():
                df = pd.read_parquet(uep)
                if not df.empty:
                    for (off, bl), grp in df.groupby(["office", "reservoir_base_location"], sort=False):
                        g = grp.sort_values("elev_ft")
                        cv = CurveVersion(
                            effective_date=dt.date(1900, 1, 1),
                            effective_date_str="empirical",
                            rating_id=f"{bl}.Empirical",
                            ind_ft=g["elev_ft"].to_numpy(dtype=np.float64),
                            dep_canonical=g["area_acres"].to_numpy(dtype=np.float64),
                        )
                        self.usace_curves[(str(off), str(bl), "Elev;Area_Empirical")] = CurveTimeline([cv])

            self._loaded = True

    def revap_curve(self, name: str, value_col: Optional[str] = None) -> Optional[pd.DataFrame]:
        if not name:
            return None
        key = (name, value_col)
        with _lock:
            if key not in self._revap_curves:
                p = CURVES_DIR / f"{name}.csv"
                if not p.exists():
                    self._revap_curves[key] = None
                else:
                    t = pd.read_csv(p, thousands=",")
                    self._revap_curves[key] = t.dropna(subset=["Elevation", value_col]) if value_col else t
            return self._revap_curves[key]


ASSETS = Assets()


def load_reservoirs(path: Path = CONFIG_DIR / "reservoirs.csv") -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str).fillna("")
    if df["res_id"].duplicated().any():
        raise ValueError(f"Duplicate res_id in {path}")
    return df


# ============================================================================
# REVAP/BOR Curve Evaluation & Outlier Removal
# ============================================================================

def acap32(tbl: pd.DataFrame, elev: np.ndarray, kind: str) -> np.ndarray:
    order = np.argsort(tbl["Elev_Base"].to_numpy(), kind="stable")
    base, a1, a2, a3 = (tbl[c].to_numpy()[order].astype(float) for c in ("Elev_Base", "A1", "A2", "A3"))
    out = np.full(elev.shape, np.nan, dtype=np.float64)
    ok = np.isfinite(elev)
    idx = np.full(elev.shape, -1, dtype=np.int64)
    idx[ok] = np.searchsorted(base, elev[ok], side="right") - 1
    ok &= idx >= 0
    if ok.any():
        k = np.searchsorted(base, base[idx[ok]], side="left")
        d = elev[ok] - base[k]
        val = 2.0 * a3[k] * d + a2[k] if kind == "area" else a3[k] * d ** 2 + a2[k] * d + a1[k]
        out[ok] = np.where(val >= 0.0, val, np.nan)
    return out


def lookup_revap_curve(res: Any, elev: np.ndarray, kind: str, strict: bool = False) -> np.ndarray:
    cname = _clean_str(res.area_curve if kind == "area" else res.volume_curve)
    ctype = _clean_str(res.curve_type)
    if not cname or not ctype:
        return np.full(len(elev), np.nan, dtype=np.float64)
    if ctype == "ACAP32":
        tbl = ASSETS.revap_curve(cname)
        if tbl is None or tbl.empty:
            return np.full(len(elev), np.nan, dtype=np.float64)
        return acap32(tbl, elev, kind)
    col = "Area" if kind == "area" else "Capacity"
    tbl = ASSETS.revap_curve(cname, col)
    if tbl is None or len(tbl) < 2:
        return np.full(len(elev), np.nan, dtype=np.float64)
    ex = tbl["Elevation"].to_numpy(dtype=np.float64)
    ey = tbl[col].to_numpy(dtype=np.float64)
    order = np.argsort(ex)
    ex, ey = ex[order], ey[order]
    if strict:
        out = np.full(len(elev), np.nan, dtype=np.float64)
        ok = np.isfinite(elev) & (elev >= ex[0] - 0.5) & (elev <= ex[-1] + 0.5)
        if ok.any():
            out[ok] = np.interp(np.clip(elev[ok], ex[0], ex[-1]), ex, ey)
        return out
    v = np.interp(elev, ex, ey)
    return np.where(np.isfinite(elev), v, np.nan)


def revap_curve_limits(res: Any) -> Optional[tuple[float, float]]:
    ctype = _clean_str(res.curve_type)
    ac, vc = _clean_str(res.area_curve), _clean_str(res.volume_curve)
    if not ctype or not (ac and vc):
        return None
    lims = []
    for cname, col in ((ac, "Area"), (vc, "Capacity")):
        if ctype == "ACAP32":
            tbl = ASSETS.revap_curve(cname)
            if tbl is None or tbl.empty:
                return None
            base = np.sort(tbl["Elev_Base"].astype(float).unique())
            step = float(base[-1] - base[-2]) if len(base) > 1 else 0.0
            lims.append((float(base[0]), float(base[-1]) + step))
        else:
            tbl = ASSETS.revap_curve(cname, col)
            if tbl is None or tbl.empty:
                return None
            el = tbl["Elevation"].astype(float)
            lims.append((float(el.min()), float(el.max())))
    return max(l[0] for l in lims), min(l[1] for l in lims)


def _revap_spikes(day: np.ndarray, x: np.ndarray) -> np.ndarray:
    n = len(x)
    flag = np.zeros(n, bool)
    step = np.r_[np.nan, np.abs(np.diff(x))]
    noise = pd.Series(step).rolling(NOISE_WINDOW, center=True, min_periods=5).median().to_numpy()
    thr = np.maximum(SPIKE_FLOOR_FT, SPIKE_K * np.nan_to_num(noise, nan=0.0))
    for L in range(1, SPIKE_MAX_LEN + 1):
        for t in range(1, n - L):
            if day[t] - day[t - 1] > SPIKE_MAX_GAP or day[t + L] - day[t + L - 1] > SPIKE_MAX_GAP:
                continue
            b, a, seg, th = x[t - 1], x[t + L], x[t : t + L], thr[t]
            beyond = max(float((seg - max(a, b)).min()), float((min(a, b) - seg).min()))
            if beyond > th and abs(a - b) < th:
                flag[t : t + L] = True
    return flag


def flag_revap_outliers(dates: pd.Series, elev: np.ndarray, bot: float, top: float) -> np.ndarray:
    x = np.asarray(elev, dtype=np.float64)
    day = pd.to_datetime(dates).to_numpy("datetime64[D]").astype(np.int64)
    flag = (x > top + RANGE_ABOVE_FT) | (x < bot - RANGE_BELOW_FT)
    keep = np.flatnonzero(~flag)
    if len(keep):
        med = pd.Series(x[keep]).rolling(GROSS_WINDOW, center=True, min_periods=GROSS_WINDOW // 4 + 1).median().to_numpy()
        flag[keep[np.abs(x[keep] - med) > GROSS_FT]] = True
    keep = np.flatnonzero(~flag)
    if len(keep) > 2:
        flag[keep[_revap_spikes(day[keep], x[keep])]] = True
    return flag


# ============================================================================
# Shared Physical Bounds & Daily Spike QA/QC (HDB & USACE)
# ============================================================================

def physical_bounds_mask(values: np.ndarray, base_param: str) -> tuple[np.ndarray, np.ndarray]:
    v = values.astype(np.float64, copy=True)
    keep = np.isfinite(v)
    if base_param == "Elev":
        keep &= (v >= -300.0) & (v <= 15000.0)
    elif base_param == "Stage":
        keep &= (v >= -50.0) & (v <= 600.0)
    elif base_param == "Area":
        keep &= (v >= -0.5) & (v <= 1_000_000.0)
        v[(v >= -0.5) & (v < 0.0)] = 0.0
    elif base_param == "Stor":
        keep &= (v >= -1.0) & (v <= 60_000_000.0)
        v[(v >= -1.0) & (v < 0.0)] = 0.0
    return keep, v


def screen_daily_spikes(df: pd.DataFrame) -> pd.DataFrame:
    """QA/QC v2 daily Hampel + zero-dropout + isolated 1-day snap-back filter."""
    if len(df) < 3:
        return df
    out = df.sort_values("date").drop_duplicates(subset=["date"], keep="last").reset_index(drop=True)
    dt_idx = pd.to_datetime(out["date"])
    ords = np.array([d.date().toordinal() for d in dt_idx], dtype=np.int64)
    use_grid = (int((dt_idx.iloc[-1] - dt_idx.iloc[0]).days) <= 60000) and len(out) >= 5

    def _ctx(arr: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        s = pd.Series(arr, index=dt_idx).asfreq("D") if use_grid else pd.Series(arr)
        rm = s.rolling(31, center=True, min_periods=5).median()
        mad = (s - rm).abs().rolling(61, center=True, min_periods=10).median()
        mb = s.shift(1).rolling(14, min_periods=2).median()
        ma = s.iloc[::-1].shift(1).rolling(14, min_periods=2).median().iloc[::-1]
        if use_grid:
            return tuple(x.reindex(dt_idx).to_numpy(dtype=np.float64) for x in (rm, mad, mb, ma))  # type: ignore
        return tuple(x.to_numpy(dtype=np.float64) for x in (rm, mad, mb, ma))  # type: ignore

    for col in ("elev_reported_ft", "stage_ft"):
        if col not in out.columns:
            continue
        arr = pd.to_numeric(out[col], errors="coerce").to_numpy(dtype=np.float64, copy=True)
        fin = np.isfinite(arr)
        if int(fin.sum()) < 3:
            continue
        bad = np.zeros(len(arr), dtype=bool)
        if int(fin.sum()) >= 7:
            rm, mad, mb, ma = _ctx(arr)
            mad_s = np.where(np.isfinite(mad), mad, 0.0)
            omed = float(np.median(arr[fin]))
            bad |= fin & (arr == 0.0) & ((np.isfinite(rm) & (rm > 20.0)) | (omed > 20.0))
            tol = np.maximum(12.0, 10.0 * mad_s)
            bad |= fin & np.isfinite(rm) & np.isfinite(mb) & np.isfinite(ma) & (np.abs(arr - rm) > tol) & (np.abs(arr - mb) > 0.75 * tol) & (np.abs(arr - ma) > 0.75 * tol)
            bad |= fin & np.isfinite(mb) & (~np.isfinite(ma)) & (np.abs(arr - mb) > np.maximum(25.0, 15.0 * mad_s))
        vi = np.flatnonzero(fin & ~bad)
        if len(vi) >= 3:
            v, ov = arr[vi], ords[vi]
            iso = ((ov[1:-1] - ov[:-2]) <= 3) & ((ov[2:] - ov[1:-1]) <= 3) & (np.abs(v[1:-1] - v[:-2]) > 15.0) & (np.abs(v[1:-1] - v[2:]) > 15.0) & (np.abs(v[:-2] - v[2:]) < 5.0)
            if iso.any():
                bad[vi[1:-1][iso]] = True
        if bad.any():
            arr[bad] = np.nan
            out[col] = arr

    for col, min_base, zero_base in (("volume_reported_acft", 200.0, 500.0), ("area_reported_acres", 50.0, 50.0)):
        if col not in out.columns:
            continue
        arr = pd.to_numeric(out[col], errors="coerce").to_numpy(dtype=np.float64, copy=True)
        fin = np.isfinite(arr)
        if int(fin.sum()) < 3:
            continue
        bad = np.zeros(len(arr), dtype=bool)
        if int(fin.sum()) >= 7:
            rm, mad, mb, ma = _ctx(arr)
            mad_s = np.where(np.isfinite(mad), mad, 0.0)
            bad |= fin & (arr == 0.0) & np.isfinite(rm) & (rm > zero_base)
            tol = np.maximum(0.35 * np.maximum(rm, 0.0), 12.0 * mad_s)
            bad |= fin & np.isfinite(rm) & (rm > min_base) & np.isfinite(mb) & (mb > min_base) & np.isfinite(ma) & (ma > min_base) & (np.abs(arr - rm) > tol) & (np.abs(arr - mb) > 0.25 * mb) & (np.abs(arr - ma) > 0.25 * ma)
            bad |= fin & np.isfinite(mb) & (mb > min_base) & (~np.isfinite(ma)) & (np.abs(arr - mb) > np.maximum(0.60 * mb, 15.0 * mad_s))
        vi = np.flatnonzero(fin & ~bad)
        if len(vi) >= 3:
            v, ov = arr[vi], ords[vi]
            vp, vm, vn = v[:-2], v[1:-1], v[2:]
            iso = ((ov[1:-1] - ov[:-2]) <= 3) & ((ov[2:] - ov[1:-1]) <= 3) & (vp > min_base) & (vn > min_base) & (np.abs(vp - vn) < 0.15 * np.maximum(vp, vn)) & (np.abs(vm - vp) > 0.35 * vp) & (np.abs(vm - vn) > 0.35 * vn)
            if iso.any():
                bad[vi[1:-1][iso]] = True
        if bad.any():
            arr[bad] = np.nan
            out[col] = arr
    return out


# ============================================================================
# Live API Fetchers
# ============================================================================

def fetch_rise(res: Any, s: dt.date, e: dt.date) -> pd.DataFrame:
    heads = {"Accept": "application/vnd.api+json"}
    page = http_get(
        "https://data.usbr.gov/rise/api/result",
        headers=heads,
        params={
            "itemId": int(res.revap_site),
            "dateTime[before]": (e + dt.timedelta(days=1)).isoformat(),
            "dateTime[after]": s.isoformat(),
            "itemsPerPage": 10000,
        },
    ).json()
    recs = [d["attributes"] for d in page.get("data", [])]
    while "next" in page.get("links", {}):
        page = http_get("https://data.usbr.gov" + page["links"]["next"], headers=heads).json()
        recs += [d["attributes"] for d in page.get("data", [])]
    if not recs:
        return pd.DataFrame(columns=["Date", "Value"])
    df = pd.DataFrame(recs)
    return pd.DataFrame({"Date": df["dateTime"].astype(str).str.split("T").str[0], "Value": df["result"]})


def fetch_cdec(res: Any, s: dt.date, e: dt.date) -> pd.DataFrame:
    recs = http_get(
        "https://cdec.water.ca.gov/dynamicapp/req/JSONDataServlet",
        params={
            "Stations": res.revap_site,
            "SensorNums": str(int(float(res.revap_param))),
            "dur_code": res.revap_stat,
            "Start": s.isoformat(),
            "End": e.isoformat(),
        },
    ).json()
    if not recs:
        return pd.DataFrame(columns=["Date", "Value"])
    df = pd.DataFrame(recs)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df[df["value"] >= 0]
    d = pd.to_datetime(df["date"], format="%Y-%m-%d %H:%M", errors="coerce")
    df = df.assign(Date=d.dt.strftime("%Y-%m-%d"))[(d.dt.date >= s) & (d.dt.date <= e)]
    return df.groupby("Date")["value"].mean().rename("Value").reset_index()


def fetch_cpn(res: Any, s: dt.date, e: dt.date) -> pd.DataFrame:
    url = (
        f"https://www.usbr.gov/pn-bin/daily.pl?station={res.revap_site}&format=csv"
        f"&year={s.year}&month={s.month}&day={s.day}&year={e.year}&month={e.month}&day={e.day}"
        f"&pcode={res.revap_param}"
    )
    text = http_get(url).text
    lines = [ln for ln in text.split("\n")[1:] if "," in ln]
    if not lines:
        return pd.DataFrame(columns=["Date", "Value"])
    return pd.DataFrame([ln.split(",")[:2] for ln in lines], columns=["Date", "Value"])


def fetch_mb(res: Any, s: dt.date, e: dt.date) -> pd.DataFrame:
    url = (
        f"https://www.usbr.gov/gp-bin/webarccsv.pl?parameter={res.revap_site}%20{res.revap_param}"
        f"&syer={s.year}&smnth={s.month}&sdy={s.day}&eyer={e.year}&emnth={e.month}&edy={e.day}&format=2"
    )
    text = http_get(url).text
    lines = [ln for ln in text.replace("\r\n", "\n").split("\n") if re_mb_date(ln)]
    if not lines:
        return pd.DataFrame(columns=["Date", "Value"])
    df = pd.DataFrame([ln.split(",")[:2] for ln in lines], columns=["Date", "Value"])
    df["Date"] = pd.to_datetime(df["Date"], format="%m/%d/%Y", errors="coerce").dt.strftime("%Y-%m-%d")
    return df.dropna(subset=["Date"])


def re_mb_date(line: str) -> bool:
    parts = line.split(",")
    return len(parts) >= 2 and len(parts[0]) == 10 and parts[0][2] == "/" and parts[0][5] == "/"


def fetch_usgs(res: Any, s: dt.date, e: dt.date) -> pd.DataFrame:
    import dataretrieval.waterdata as wd

    loc = f"USGS-{int(res.revap_site):08d}"
    pcode = f"{int(res.revap_param):05d}"
    stat = _clean_str(res.revap_stat)
    if stat:
        df, _ = wd.get_daily(
            monitoring_location_id=loc,
            parameter_code=pcode,
            statistic_id=f"{int(float(stat)):05d}",
            time=f"{s:%Y-%m-%d}/{e:%Y-%m-%d}",
            skip_geometry=True,
        )
        if df is None or len(df) == 0:
            return pd.DataFrame(columns=["Date", "Value"])
        return pd.DataFrame(
            {"Date": pd.to_datetime(df["time"]).dt.strftime("%Y-%m-%d").values, "Value": df["value"].values}
        )

    # 15-min continuous averaged per local day (chunked by calendar year)
    a = dt.datetime.combine(s - dt.timedelta(days=1), dt.time())
    stop = dt.datetime.combine(e + dt.timedelta(days=2), dt.time())
    parts = []
    while a < stop:
        b = min(dt.datetime(a.year + 1, 1, 1), stop)
        df, _ = wd.get_continuous(
            monitoring_location_id=loc, parameter_code=pcode, time=f"{a:%Y-%m-%d}/{b:%Y-%m-%d}"
        )
        if df is not None and len(df):
            parts.append(df[["time", "value"]])
        a = b
    if not parts:
        return pd.DataFrame(columns=["Date", "Value"])
    df = pd.concat(parts).drop_duplicates()
    day = pd.to_datetime(df["time"], utc=True).dt.tz_convert(_clean_str(res.revap_tz) or "UTC").dt.strftime("%Y-%m-%d")
    out = pd.to_numeric(df["value"], errors="coerce").groupby(day.values).mean()
    return pd.DataFrame({"Date": out.index, "Value": out.values})


def fetch_twdb(res: Any, s: dt.date, e: dt.date) -> pd.DataFrame:
    text = http_get(
        f"https://www.waterdatafortexas.org/reservoirs/individual/{res.revap_site}.csv"
    ).content.decode("utf-8")
    rows = [r for r in csv.reader(text.splitlines()) if r and not r[0].startswith("#")]
    i = next((k for k, r in enumerate(rows) if r[0].strip() == "date"), None)
    if i is None:
        raise ValueError(f"TWDB {res.revap_site}: no header starting with 'date'")
    header = [c.strip() for c in rows[i]]
    need = ["date", "surface_area", "reservoir_storage"]
    missing = [c for c in need if c not in header]
    if missing:
        raise ValueError(f"TWDB {res.revap_site}: missing columns {missing}")
    body = [r for r in rows[i + 1 :] if len(r) == len(header)]
    keep = need + (["water_level"] if "water_level" in header else [])
    return pd.DataFrame(body, columns=header)[keep]


REVAP_FETCH = {
    "RISE": fetch_rise,
    "CDEC": fetch_cdec,
    "CPN_HYDROMET": fetch_cpn,
    "MB_HYDROMET": fetch_mb,
    "USGS": fetch_usgs,
    "TWDB": fetch_twdb,
}


def fetch_hdb(site_id: str, s: dt.date, e: dt.date) -> pd.DataFrame:
    """Fetch daily pool_elevation_ft, storage_af, area_acres from USBR HDB (uchdb2)."""
    sdi_rows = ASSETS.hdb_sdis.get(str(site_id), [])
    if not sdi_rows:
        return pd.DataFrame(columns=["date"])
    col_of = {r["sdi"]: r["column"] for r in sdi_rows}
    svr = sdi_rows[0].get("hdb_server") or "uchdb2"
    sdis = list(col_of.keys())

    # Chunk in 10-year spans if backfill is long
    pieces: dict[str, list[pd.Series]] = {}
    cur = s
    while cur <= e:
        nxt = min(dt.date(cur.year + 10, cur.month, 1) - dt.timedelta(days=1), e)
        payload = http_get(
            HDB_URL,
            params={
                "svr": svr,
                "sdi": ",".join(sdis),
                "tstp": "DY",
                "t1": f"{cur:%Y-%m-%d}T00:00",
                "t2": f"{nxt:%Y-%m-%d}T00:00",
                "table": "R",
                "mrid": "0",
                "format": "json",
            },
            timeout=90,
        ).json()
        for ser_obj in payload.get("Series", []) or []:
            sdi = str(ser_obj.get("SDI", "")).strip()
            pts = ser_obj.get("Data") or []
            if not pts or sdi not in col_of:
                continue
            pdf = pd.DataFrame(pts)
            if "t" not in pdf or "v" not in pdf:
                continue
            t = pd.to_datetime(pdf["t"], format="%m/%d/%Y %I:%M:%S %p", errors="coerce")
            bad_t = t.isna()
            if bad_t.any():
                t[bad_t] = pd.to_datetime(pdf.loc[bad_t, "t"], errors="coerce")
            v = pd.to_numeric(pdf["v"], errors="coerce")
            ser = pd.Series(v.values, index=t.dt.strftime("%Y-%m-%d")).dropna()
            ser = ser[ser.index.notna()]
            pieces.setdefault(col_of[sdi], []).append(ser)
        cur = nxt + dt.timedelta(days=1)

    if not pieces:
        return pd.DataFrame(columns=["date"])
    cols = {}
    for cname, parts in pieces.items():
        cat = pd.concat(parts)
        cols[cname] = cat[~cat.index.duplicated(keep="last")].sort_index()
    out = pd.DataFrame(cols)
    out.index.name = "date"
    return out.reset_index()


def _cwms_unit_to_canonical(vals: np.ndarray, base_param: str, unit: Optional[str]) -> np.ndarray:
    u = (unit or "").strip().lower()
    if base_param in ("Elev", "Stage"):
        return vals * M_TO_FT if u in ("m", "meter", "meters") else vals
    if base_param == "Area":
        if u in ("m2", "sq m", "sqm"):
            return vals * M2_TO_ACRE
        if u in ("ft2", "sq ft", "sqft"):
            return vals * FT2_TO_ACRE
        return vals
    if base_param == "Stor":
        if u in ("m3",):
            return vals * M3_TO_ACFT
        if u in ("kaf", "1000 ac-ft"):
            return vals * 1000.0
        return vals
    return vals


def fetch_usace_one_office(office: str, base_loc: str, s: dt.date, e: dt.date) -> pd.DataFrame:
    """Fetch CWMS daily means for one (office, base_location), screen, and evaluate active curves."""
    series_rows = ASSETS.usace_reg.get((office, base_loc), [])
    if not series_rows:
        return pd.DataFrame(columns=["date"])

    begin_iso = f"{s:%Y-%m-%d}T00:00:00Z"
    end_iso = f"{e:%Y-%m-%d}T23:59:59Z"
    param_col = {"Elev": "elev_reported_ft", "Stage": "stage_ft", "Area": "area_reported_acres", "Stor": "volume_reported_acft"}

    daily_cols: dict[str, pd.Series] = {}
    for row in series_rows:
        bp = str(row["base_parameter"])
        if bp not in param_col:
            continue
        ts_id = str(row["ts_id"])
        ts_ms: list[int] = []
        vals: list[float] = []
        qcs: list[int] = []
        units_seen: Optional[str] = None
        cursor: Optional[str] = None
        for _ in range(15):
            params: dict[str, Any] = {
                "office": office,
                "name": ts_id,
                "begin": begin_iso,
                "end": end_iso,
                "unit": "EN",
                "trim": "true",
                "page-size": 50000,
            }
            if cursor:
                params["page"] = cursor
            r = http_get(f"{CWMS_BASE}/timeseries", params=params, headers={"Accept": "application/json;version=2"})
            data = r.json()
            if not data:
                break
            if units_seen is None and data.get("units"):
                units_seen = str(data["units"])
            for pt in data.get("values") or []:
                if pt is None or len(pt) < 2 or pt[1] is None:
                    continue
                ts_ms.append(int(pt[0]))
                vals.append(float(pt[1]))
                qcs.append(int(pt[2]) if len(pt) >= 3 and pt[2] is not None else 0)
            cursor = data.get("next-page")
            if not cursor:
                break
        if not vals:
            continue

        arr = _cwms_unit_to_canonical(np.asarray(vals, dtype=np.float64), bp, units_seen)
        qc_arr = np.asarray(qcs, dtype=np.int64)
        dates_arr = np.asarray(pd.to_datetime(ts_ms, unit="ms", utc=True).strftime("%Y-%m-%d"))

        keep = (qc_arr & CWMS_QC_DROP_MASK) == 0
        phys_ok, arr = physical_bounds_mask(arr, bp)
        keep &= phys_ok
        env = ASSETS.usace_qc.get((office, base_loc, bp))
        if env is not None and bp in ("Elev", "Stage"):
            keep &= (arr >= env[0]) & (arr <= env[1])
        df_s, vf = dates_arr[keep], arr[keep]
        if len(vf) >= 3:
            ser_v = pd.Series(vf)
            grp = ser_v.groupby(df_s, sort=False)
            cnt = grp.transform("size").to_numpy()
            med = grp.transform("median").to_numpy()
            if bp in ("Elev", "Stage"):
                sp = (cnt >= 3) & (np.abs(vf - med) > 25.0)
            else:
                sp = (cnt >= 3) & (med > 100.0) & ((vf > 3.0 * med) | (vf < 0.2 * med))
            df_s, vf = df_s[~sp], vf[~sp]
        if len(vf):
            daily_cols[param_col[bp]] = pd.Series(vf).groupby(df_s).mean()

    if not daily_cols:
        return pd.DataFrame(columns=["date"])

    piv = pd.DataFrame(daily_cols)
    piv.index.name = "date"
    piv = piv.reset_index().sort_values("date").reset_index(drop=True)
    for col in param_col.values():
        if col not in piv.columns:
            piv[col] = np.nan
    piv = screen_daily_spikes(piv)

    # Derive volume & area using time-varying CWMS curves (exact daily_engine logic)
    n = len(piv)
    ords = np.array([dt.date.fromisoformat(d).toordinal() for d in piv["date"]], dtype=np.int64)
    elev_rep = piv["elev_reported_ft"].to_numpy(dtype=np.float64)
    stage_rep = piv["stage_ft"].to_numpy(dtype=np.float64)
    area_rep = piv["area_reported_acres"].to_numpy(dtype=np.float64)
    vol_rep = piv["volume_reported_acft"].to_numpy(dtype=np.float64)

    t_es = ASSETS.usace_curves.get((office, base_loc, "Elev;Stor"))
    t_ss = ASSETS.usace_curves.get((office, base_loc, "Stage;Stor"))
    t_ea = ASSETS.usace_curves.get((office, base_loc, "Elev;Area"))
    t_sa = ASSETS.usace_curves.get((office, base_loc, "Stage;Area"))
    t_emp = ASSETS.usace_curves.get((office, base_loc, "Elev;Area_Empirical"))

    elev_best = elev_rep.copy()
    if t_es is not None and np.isfinite(vol_rep).any():
        need = ~np.isfinite(elev_best) & np.isfinite(vol_rep)
        if need.any():
            inv, _ = t_es.evaluate(ords[need], vol_rep[need], mode="inverse")
            elev_best[need] = inv

    # Volume derived
    vol_der = np.full(n, np.nan, dtype=np.float64)
    vol_der_m = np.full(n, "", dtype=object)
    vol_der_e = np.full(n, "", dtype=object)
    if t_es is not None and np.isfinite(elev_best).any():
        vd, ed = t_es.evaluate(ords, elev_best, mode="interp")
        ok = np.isfinite(vd)
        vol_der[ok], vol_der_m[ok], vol_der_e[ok] = vd[ok], "derived_elev_stor_curve", ed[ok]
    if t_ss is not None and np.isfinite(stage_rep).any():
        need = ~np.isfinite(vol_der) & np.isfinite(stage_rep)
        if need.any():
            vd, ed = t_ss.evaluate(ords, stage_rep, mode="interp")
            ok = need & np.isfinite(vd)
            vol_der[ok], vol_der_m[ok], vol_der_e[ok] = vd[ok], "derived_stage_stor_curve", ed[ok]
    if np.isfinite(vol_der).any():
        bad_vx = np.isfinite(vol_rep) & np.isfinite(vol_der) & (vol_der > 500.0) & ((vol_rep > 4.0 * vol_der) | (vol_rep < 0.25 * vol_der))
        if bad_vx.any():
            vol_rep = vol_rep.copy()
            vol_rep[bad_vx] = np.nan
    vol_best = np.where(np.isfinite(vol_rep), vol_rep, vol_der)
    vol_best = np.where(vol_best >= 0.0, vol_best, np.nan)
    vol_meth = np.where(np.isfinite(vol_rep) & np.isfinite(vol_best), "reported", np.where(np.isfinite(vol_best), vol_der_m, ""))
    vol_cdate = np.where(np.isfinite(vol_best), vol_der_e, "")

    # Area derived
    area_der = np.full(n, np.nan, dtype=np.float64)
    area_der_m = np.full(n, "", dtype=object)
    area_der_e = np.full(n, "", dtype=object)
    for tl, inp, mode, label in (
        (t_ea, elev_best, "interp", "derived_elev_area_curve"),
        (t_sa, stage_rep, "interp", "derived_stage_area_curve"),
        (t_es, elev_best, "dvdh", "derived_elev_stor_dvdh"),
        (t_ss, stage_rep, "dvdh", "derived_stage_stor_dvdh"),
        (t_emp, elev_best, "interp", "derived_empirical_ev_dvdh"),
    ):
        if tl is None:
            continue
        need = ~np.isfinite(area_der) & np.isfinite(inp)
        if need.any():
            ad, ed = tl.evaluate(ords, inp, mode=mode)
            ok = need & np.isfinite(ad)
            area_der[ok], area_der_m[ok], area_der_e[ok] = ad[ok], label, ed[ok]
    if t_ea is not None and np.isfinite(area_der).any():
        bad_ax = np.isfinite(area_rep) & np.isfinite(area_der) & (area_der > 50.0) & ((area_rep > 4.0 * area_der) | (area_rep < 0.25 * area_der))
        if bad_ax.any():
            area_rep = area_rep.copy()
            area_rep[bad_ax] = np.nan
    area_best = np.where(np.isfinite(area_rep), area_rep, area_der)
    area_best = np.where(area_best >= 0.0, area_best, np.nan)
    area_meth = np.where(np.isfinite(area_rep) & np.isfinite(area_best), "reported", np.where(np.isfinite(area_best), area_der_m, ""))
    area_cdate = np.where(np.isfinite(area_best), area_der_e, "")

    stage_best = np.where(np.isfinite(elev_best), elev_best, stage_rep)
    stage_src = np.where(np.isfinite(elev_best), f"USACE:{office}", np.where(np.isfinite(stage_rep), f"USACE:{office}:stage", ""))

    return pd.DataFrame(
        {
            "date": piv["date"].values,
            "u_stage_m": stage_best * FT_TO_M,
            "u_area_m2": area_best * ACRE_TO_M2,
            "u_vol_m3": vol_best * ACFT_TO_M3,
            "u_stage_src": stage_src,
            "u_area_src": np.where(np.isfinite(area_best), f"USACE:{office}", ""),
            "u_vol_src": np.where(np.isfinite(vol_best), f"USACE:{office}", ""),
            "u_area_meth": area_meth,
            "u_vol_meth": vol_meth,
            "u_area_cdate": area_cdate,
            "u_vol_cdate": vol_cdate,
        }
    )


def fetch_usace_cluster(usace_all_offices: str, s: dt.date, e: dt.date) -> pd.DataFrame:
    """Fetch and coalesce one or more deduplicated USACE offices (best-first order)."""
    pairs = [tuple(x.split("/", 1)) for x in usace_all_offices.split(";") if "/" in x]
    if not pairs:
        return pd.DataFrame(columns=["date"])
    frames = []
    for off, bl in pairs:
        df = fetch_usace_one_office(off, bl, s, e)
        if not df.empty:
            frames.append(df)
    if not frames:
        return pd.DataFrame(columns=["date"])
    if len(frames) == 1:
        return frames[0]

    all_dates = sorted(set().union(*(set(f["date"]) for f in frames)))
    n = len(all_dates)
    idx_map = {d: i for i, d in enumerate(all_dates)}
    res = {
        "date": all_dates,
        "u_stage_m": np.full(n, np.nan),
        "u_area_m2": np.full(n, np.nan),
        "u_vol_m3": np.full(n, np.nan),
        "u_stage_src": np.full(n, "", dtype=object),
        "u_area_src": np.full(n, "", dtype=object),
        "u_vol_src": np.full(n, "", dtype=object),
        "u_area_meth": np.full(n, "", dtype=object),
        "u_vol_meth": np.full(n, "", dtype=object),
        "u_area_cdate": np.full(n, "", dtype=object),
        "u_vol_cdate": np.full(n, "", dtype=object),
    }
    for f in frames:
        pos = np.array([idx_map[d] for d in f["date"]], dtype=np.int64)
        for vcol, extras in (
            ("u_stage_m", ("u_stage_src",)),
            ("u_area_m2", ("u_area_src", "u_area_meth", "u_area_cdate")),
            ("u_vol_m3", ("u_vol_src", "u_vol_meth", "u_vol_cdate")),
        ):
            vals = f[vcol].to_numpy(dtype=np.float64)
            take = ~np.isfinite(res[vcol][pos]) & np.isfinite(vals)
            if take.any():
                p = pos[take]
                res[vcol][p] = vals[take]
                for ex in extras:
                    res[ex][p] = f[ex].to_numpy()[take]
    return pd.DataFrame(res)


# ============================================================================
# Per-Group Processors (TWDB, RECLAMATION Hybrid, USACE) with Forward-Fill
# ============================================================================

def _cap_twdb_area_above_curve(area: pd.Series, level: pd.Series, volume: pd.Series) -> pd.Series:
    area = area.copy()
    have = area.notna() & level.notna()
    if not have.any():
        return area
    top = level[have].max()
    cap = area.isna() & volume.notna() & level.notna() & (level > top)
    area[cap] = area[have].max()
    return area


def process_twdb(res: Any, w0: dt.date, w1: dt.date, process_date: str) -> tuple[pd.DataFrame, int]:
    raw = fetch_twdb(res, w0, w1)
    level = num(raw["water_level"]) if "water_level" in raw else pd.Series(np.nan, index=raw.index)
    df = pd.DataFrame(
        {
            "date": pd.to_datetime(raw["date"], errors="coerce"),
            "area_m2": num(raw["surface_area"]).values * ACRE_TO_M2,
            "volume_m3": num(raw["reservoir_storage"]).values * ACFT_TO_M3,
            "level_ft": level.values,
        }
    )
    df = df.dropna(subset=["date"]).drop_duplicates("date", keep="last").sort_values("date")
    if res.RES_NAME in AREA_CAP_RESERVOIRS:
        df["area_m2"] = _cap_twdb_area_above_curve(df["area_m2"], df["level_ft"], df["volume_m3"])
    df["qflag"] = np.where(df["area_m2"].notna() & df["volume_m3"].notna(), "O", "M")
    with np.errstate(divide="ignore", invalid="ignore"):
        df["depth_m"] = np.where(df["area_m2"] > MIN_AREA_M2_FOR_DEPTH, df["volume_m3"] / df["area_m2"], np.nan)
    days = pd.DataFrame({"date": pd.date_range(df["date"].min(), max(df["date"].max(), pd.Timestamp(w1)))})
    df = days.merge(df, on="date", how="left")
    df["qflag"] = df["qflag"].fillna("M")
    df[["area_m2", "volume_m3", "depth_m"]] = df[["area_m2", "volume_m3", "depth_m"]].ffill()
    start_yr = _clean_str(res.start_year)
    if start_yr:
        df = df[df["date"] >= f"{int(float(start_yr))}-01-01"]
    df = df[(df["date"] >= pd.Timestamp(w0)) & (df["date"] <= pd.Timestamp(w1))].reset_index(drop=True)

    qf = df["qflag"].to_numpy()
    has_a = np.isfinite(df["area_m2"].to_numpy(dtype=np.float64))
    has_v = np.isfinite(df["volume_m3"].to_numpy(dtype=np.float64))
    has_d = np.isfinite(df["depth_m"].to_numpy(dtype=np.float64))
    out = pd.DataFrame(
        {
            "RES_NAME": res.RES_NAME,
            "date": df["date"].dt.strftime("%Y-%m-%d").values,
            "stage_m": np.nan,
            "area_m2": df["area_m2"].values,
            "volume_m3": df["volume_m3"].values,
            "depth_m": df["depth_m"].values,
            "qflag": qf,
            "stage_qflag": "",
            "area_qflag": np.where(has_a, qf, ""),
            "volume_qflag": np.where(has_v, qf, ""),
            "source": "TWDB",
            "stage_source": "",
            "area_source": np.where(has_a, "TWDB", ""),
            "volume_source": np.where(has_v, "TWDB", ""),
            "depth_source": np.where(has_d, "TWDB", ""),
            "area_method": np.where(has_a, np.where(qf == "M", "ffill", "reported"), ""),
            "volume_method": np.where(has_v, np.where(qf == "M", "ffill", "reported"), ""),
            "area_curve_date": "",
            "volume_curve_date": "",
            "is_mixed_source": False,
            "process_date": process_date,
        }
    )
    return out[OUT_COLS], len(raw)


def _apply_window_ffill(
    df: pd.DataFrame,
    seed_row: Optional[dict[str, Any]],
    removed_stage_mask: Optional[np.ndarray] = None,
) -> pd.DataFrame:
    """
    Forward-fill missing days across a complete daily grid [min_date .. max_date]
    for stage_m, area_m2, and volume_m3, updating qflags and methods cleanly.
    """
    out = df.copy()
    n = len(out)
    if n == 0:
        return out

    for vcol, scol, qcol, mcol, cdcol in (
        ("stage_m", "stage_source", "stage_qflag", None, None),
        ("area_m2", "area_source", "area_qflag", "area_method", "area_curve_date"),
        ("volume_m3", "volume_source", "volume_qflag", "volume_method", "volume_curve_date"),
    ):
        vals = out[vcol].to_numpy(dtype=np.float64, copy=True)
        srcs = out[scol].fillna("").astype(str).to_numpy(dtype=object, copy=True)
        qfs = out[qcol].fillna("").astype(str).to_numpy(dtype=object, copy=True)
        meths = out[mcol].fillna("").astype(str).to_numpy(dtype=object, copy=True) if mcol else None
        cds = out[cdcol].fillna("").astype(str).to_numpy(dtype=object, copy=True) if cdcol else None

        last_v = np.nan
        last_s = ""
        last_cd = ""
        if seed_row is not None and pd.notna(seed_row.get(vcol)):
            try:
                last_v = float(seed_row[vcol])
                last_s = _clean_str(seed_row.get(scol))
                last_cd = _clean_str(seed_row.get(cdcol)) if cdcol else ""
            except (TypeError, ValueError):
                last_v = np.nan

        for i in range(n):
            if np.isfinite(vals[i]):
                last_v = vals[i]
                last_s = srcs[i]
                if cds is not None:
                    last_cd = cds[i]
            elif np.isfinite(last_v):
                vals[i] = last_v
                srcs[i] = last_s
                is_rem = bool(removed_stage_mask[i]) if removed_stage_mask is not None else False
                qfs[i] = "R" if is_rem else "M"
                if meths is not None:
                    meths[i] = "ffill"
                if cds is not None:
                    cds[i] = last_cd

        out[vcol] = vals
        out[scol] = srcs
        out[qcol] = qfs
        if mcol and meths is not None:
            out[mcol] = meths
        if cdcol and cds is not None:
            out[cdcol] = cds

    # Recompute depth, mixed flag, row qflag, and row source
    a = out["area_m2"].to_numpy(dtype=np.float64)
    v = out["volume_m3"].to_numpy(dtype=np.float64)
    s = out["stage_m"].to_numpy(dtype=np.float64)
    has_a, has_v, has_s = np.isfinite(a), np.isfinite(v), np.isfinite(s)
    valid_d = has_a & has_v & (a > MIN_AREA_M2_FOR_DEPTH) & (v >= 0.0)
    out["depth_m"] = np.where(valid_d, v / np.where(valid_d, a, 1.0), np.nan)

    a_src = out["area_source"].to_numpy()
    v_src = out["volume_source"].to_numpy()
    s_src = out["stage_source"].to_numpy()
    a_qf = out["area_qflag"].to_numpy()
    v_qf = out["volume_qflag"].to_numpy()
    s_qf = out["stage_qflag"].to_numpy()

    mixed = has_a & has_v & (a_src != v_src)
    out["is_mixed_source"] = mixed
    out["source"] = np.where(mixed, "MIXED", np.where(has_a, a_src, np.where(has_v, v_src, s_src)))
    out["depth_source"] = np.where(~valid_d, "", np.where(mixed, a_src + "+" + v_src, a_src))

    both_obs = has_a & has_v & np.isin(a_qf, ["O", "C"]) & np.isin(v_qf, ["O", "C"])
    any_rem = (a_qf == "R") | (v_qf == "R") | (s_qf == "R")
    both_fill = (a_qf == "M") & (v_qf == "M")
    stage_only_obs = (~has_a) & (~has_v) & has_s & np.isin(s_qf, ["O", "C"])
    stage_only_fill = (~has_a) & (~has_v) & has_s & (s_qf == "M")
    out["qflag"] = np.where(
        both_obs,
        "O",
        np.where(
            any_rem & ~both_obs,
            "R",
            np.where(
                both_fill | stage_only_fill,
                "M",
                np.where(has_a | has_v, "P", np.where(stage_only_obs, "E", "M")),
            ),
        ),
    )
    return out


def _seed_from_existing(existing_df: Optional[pd.DataFrame], before_date: str) -> Optional[dict[str, Any]]:
    """Extract last non-null value per variable from existing reservoir CSV prior to before_date."""
    if existing_df is None or existing_df.empty:
        return None
    sub = existing_df[existing_df["date"] < before_date]
    if sub.empty:
        return None
    seed: dict[str, Any] = {}
    for vcol, scol, cdcol in (
        ("stage_m", "stage_source", None),
        ("area_m2", "area_source", "area_curve_date"),
        ("volume_m3", "volume_source", "volume_curve_date"),
    ):
        vals = pd.to_numeric(sub[vcol], errors="coerce")
        ok = vals.notna()
        if ok.any():
            r = sub.loc[ok].iloc[-1]
            seed[vcol] = float(vals.loc[ok].iloc[-1])
            seed[scol] = _clean_str(r.get(scol))
            if cdcol:
                seed[cdcol] = _clean_str(r.get(cdcol))
    return seed if seed else None


def _process_reclamation(
    res: Any,
    w0: dt.date,
    w1: dt.date,
    process_date: str,
    existing_df: Optional[pd.DataFrame],
) -> tuple[pd.DataFrame, int]:
    fetch_start = w0 - dt.timedelta(days=CONTEXT_DAYS)
    raw_count = 0

    # 1. Fetch REVAP live elevation feed (if configured)
    r_df = pd.DataFrame(columns=["date", "r_stage_m", "r_area_m2", "r_vol_m3", "r_obs", "r_rem"])
    revap_src = _clean_str(res.revap_source).upper()
    if _as_bool(res.in_revap) and revap_src in REVAP_FETCH and revap_src != "TWDB":
        try:
            raw_r = REVAP_FETCH[revap_src](res, fetch_start, w1)
            raw_count += len(raw_r)
            if not raw_r.empty:
                df_r = raw_r.drop_duplicates(subset="Date", keep="last").copy()
                off_v = num([res.elev_offset_ft]).iloc[0]
                offset = 0.0 if pd.isna(off_v) else float(off_v)
                df_r["elev_ft"] = num(df_r["Value"]).values + offset
                df_r = df_r[pd.to_datetime(df_r["Date"], format="%Y-%m-%d", errors="coerce").notna()]
                df_r = df_r.dropna(subset=["elev_ft"]).sort_values("Date").reset_index(drop=True)
                if not df_r.empty:
                    lims = revap_curve_limits(res)
                    bad = flag_revap_outliers(df_r["Date"], df_r["elev_ft"].to_numpy(), lims[0], lims[1]) if lims else np.zeros(len(df_r), bool)
                    elev_ok = np.where(bad, np.nan, df_r["elev_ft"].to_numpy(dtype=np.float64))
                    r_df = pd.DataFrame(
                        {
                            "date": df_r["Date"].values,
                            "r_stage_m": elev_ok * FT_TO_M,
                            "r_area_m2": lookup_revap_curve(res, elev_ok, "area") * ACRE_TO_M2,
                            "r_vol_m3": lookup_revap_curve(res, elev_ok, "volume") * ACFT_TO_M3,
                            "r_obs": ~bad & np.isfinite(elev_ok),
                            "r_rem": bad,
                        }
                    )
        except Exception as ex:
            log(f"  WARN {res.RES_NAME} REVAP({revap_src}) fetch failed: {ex}")

    # 2. Fetch HDB (if linked)
    h_df = pd.DataFrame(columns=["date", "h_stage_m", "h_area_m2", "h_vol_m3", "h_area_rc", "h_vol_rc", "h_area_emp"])
    if _as_bool(res.in_hdb) and _clean_str(res.hdb_site_id):
        try:
            raw_h = fetch_hdb(res.hdb_site_id, fetch_start, w1)
            raw_count += len(raw_h)
            if not raw_h.empty:
                piv = pd.DataFrame({"date": raw_h["date"]})
                for sc, dc, bp in (
                    ("pool_elevation_ft", "elev_reported_ft", "Elev"),
                    ("storage_af", "volume_reported_acft", "Stor"),
                    ("area_acres", "area_reported_acres", "Area"),
                ):
                    if sc in raw_h.columns:
                        vals = pd.to_numeric(raw_h[sc], errors="coerce").to_numpy(dtype=np.float64)
                        ok, clean = physical_bounds_mask(vals, bp)
                        clean[~ok] = np.nan
                        piv[dc] = clean
                    else:
                        piv[dc] = np.nan
                piv = screen_daily_spikes(piv)
                el_ft = piv["elev_reported_ft"].to_numpy(dtype=np.float64)
                vo_af = piv["volume_reported_acft"].to_numpy(dtype=np.float64)
                ar_ac = piv["area_reported_acres"].to_numpy(dtype=np.float64)
                ar_rc = lookup_revap_curve(res, el_ft, "area", strict=True) if _clean_str(res.area_curve) else np.full(len(piv), np.nan)
                vo_rc = lookup_revap_curve(res, el_ft, "volume", strict=True) if _clean_str(res.volume_curve) else np.full(len(piv), np.nan)
                ar_emp = np.full(len(piv), np.nan)
                tl_emp = ASSETS.hdb_emp.get(str(res.res_id))
                if tl_emp is not None and np.isfinite(el_ft).any():
                    ords = np.array([dt.date.fromisoformat(d).toordinal() for d in piv["date"]], dtype=np.int64)
                    ar_emp, _ = tl_emp.evaluate(ords, el_ft, mode="interp")
                h_df = pd.DataFrame(
                    {
                        "date": piv["date"].values,
                        "h_stage_m": el_ft * FT_TO_M,
                        "h_area_m2": np.where(ar_ac >= 0, ar_ac, np.nan) * ACRE_TO_M2,
                        "h_vol_m3": np.where(vo_af >= 0, vo_af, np.nan) * ACFT_TO_M3,
                        "h_area_rc": ar_rc * ACRE_TO_M2,
                        "h_vol_rc": vo_rc * ACFT_TO_M3,
                        "h_area_emp": ar_emp * ACRE_TO_M2,
                    }
                )
        except Exception as ex:
            log(f"  WARN {res.RES_NAME} HDB({res.hdb_site_id}) fetch failed: {ex}")

    # 3. Fetch USACE (if linked)
    u_df = pd.DataFrame(columns=["date"])
    if _as_bool(res.in_usace) and _clean_str(res.usace_all_offices):
        try:
            u_df = fetch_usace_cluster(res.usace_all_offices, fetch_start, w1)
            raw_count += len(u_df)
        except Exception as ex:
            log(f"  WARN {res.RES_NAME} USACE({res.usace_all_offices}) fetch failed: {ex}")

    # Build complete daily grid over [w0, w1]
    grid_dates = pd.date_range(w0, w1).strftime("%Y-%m-%d").tolist()
    base = pd.DataFrame({"date": grid_dates})
    base = base.merge(r_df, on="date", how="left")
    base = base.merge(h_df, on="date", how="left")
    if not u_df.empty:
        base = base.merge(u_df, on="date", how="left")
    else:
        for c in ("u_stage_m", "u_area_m2", "u_vol_m3"):
            base[c] = np.nan
        for c in ("u_stage_src", "u_area_src", "u_vol_src", "u_area_meth", "u_vol_meth", "u_area_cdate", "u_vol_cdate"):
            base[c] = ""

    n = len(base)
    ones = np.ones(n, dtype=bool)
    const = lambda txt: np.full(n, txt, dtype=object)

    r_obs = base["r_obs"].fillna(False).to_numpy(dtype=bool)
    r_rem = base["r_rem"].fillna(False).to_numpy(dtype=bool)
    r_stage = base["r_stage_m"].to_numpy(dtype=np.float64)
    r_area = base["r_area_m2"].to_numpy(dtype=np.float64)
    r_vol = base["r_vol_m3"].to_numpy(dtype=np.float64)
    r_meth = f"revap_curve_{_clean_str(res.curve_type) or 'Table'}"
    r_cyear = _clean_str(res.curve_year)

    h_stage = base["h_stage_m"].to_numpy(dtype=np.float64)
    h_area = base["h_area_m2"].to_numpy(dtype=np.float64)
    h_vol = base["h_vol_m3"].to_numpy(dtype=np.float64)
    h_area_rc = base["h_area_rc"].to_numpy(dtype=np.float64)
    h_vol_rc = base["h_vol_rc"].to_numpy(dtype=np.float64)
    h_area_emp = base["h_area_emp"].to_numpy(dtype=np.float64)

    u_stage = base["u_stage_m"].to_numpy(dtype=np.float64)
    u_area = base["u_area_m2"].to_numpy(dtype=np.float64)
    u_vol = base["u_vol_m3"].to_numpy(dtype=np.float64)
    u_s_src = base["u_stage_src"].fillna("").astype(str).to_numpy()
    u_a_src = base["u_area_src"].fillna("").astype(str).to_numpy()
    u_v_src = base["u_vol_src"].fillna("").astype(str).to_numpy()
    u_a_meth = base["u_area_meth"].fillna("").astype(str).to_numpy()
    u_v_meth = base["u_vol_meth"].fillna("").astype(str).to_numpy()
    u_a_cd = base["u_area_cdate"].fillna("").astype(str).to_numpy()
    u_v_cd = base["u_vol_cdate"].fillna("").astype(str).to_numpy()
    u_multi = _as_bool(res.usace_multi_survey)
    u_a_multi = np.full(n, u_multi, dtype=bool) & (u_a_meth != "derived_empirical_ev_dvdh")
    u_v_multi = np.full(n, u_multi, dtype=bool)
    u_a_qf = np.where(u_a_meth == "reported", "O", "C")
    u_v_qf = np.where(u_v_meth == "reported", "O", "C")

    def coalesce(cands):
        val = np.full(n, np.nan, dtype=np.float64)
        src = np.full(n, "", dtype=object)
        qf = np.full(n, "", dtype=object)
        meth = np.full(n, "", dtype=object)
        cd = np.full(n, "", dtype=object)
        for mask, va, sa, qa, ma, ca in cands:
            take = ~np.isfinite(val) & mask & np.isfinite(va)
            if take.any():
                val[take], src[take], qf[take], meth[take], cd[take] = va[take], sa[take], qa[take], ma[take], ca[take]
        return val, src, qf, meth, cd

    use_revap_primary = _as_bool(res.hdb_active_storage_revap_primary)

    # Stage priority
    stage_m, stage_src, stage_qf, _, _ = coalesce(
        [
            (r_obs if use_revap_primary else ones, r_stage if use_revap_primary else h_stage, const("REVAP_BOR" if use_revap_primary else "HDB"), const("O"), const("reported"), const("")),
            (ones if use_revap_primary else r_obs, h_stage if use_revap_primary else r_stage, const("HDB" if use_revap_primary else "REVAP_BOR"), const("O"), const("reported"), const("")),
            (ones, u_stage, u_s_src, const("O"), const("reported"), const("")),
        ]
    )

    if use_revap_primary:
        vol_m3, vol_src, vol_qf, vol_meth, vol_cd = coalesce(
            [
                (r_obs, r_vol, const("REVAP_BOR"), const("O"), const(r_meth), const(r_cyear)),
                (u_v_multi, u_vol, u_v_src, u_v_qf, u_v_meth, u_v_cd),
                (ones, h_vol_rc, const("HDB_ELEV+REVAP_CURVE"), const("C"), const(r_meth), const(r_cyear)),
                (ones, u_vol, u_v_src, u_v_qf, u_v_meth, u_v_cd),
                (ones, h_vol, const("HDB"), const("O"), const("reported"), const("HDB_historical")),
            ]
        )
        area_m2, area_src, area_qf, area_meth, area_cd = coalesce(
            [
                (r_obs, r_area, const("REVAP_BOR"), const("O"), const(r_meth), const(r_cyear)),
                (u_a_multi, u_area, u_a_src, u_a_qf, u_a_meth, u_a_cd),
                (ones, h_area_rc, const("HDB_ELEV+REVAP_CURVE"), const("C"), const(r_meth), const(r_cyear)),
                (ones, h_area, const("HDB"), const("O"), const("reported"), const("HDB_historical")),
                (ones, u_area, u_a_src, u_a_qf, u_a_meth, u_a_cd),
            ]
        )
    else:
        vol_m3, vol_src, vol_qf, vol_meth, vol_cd = coalesce(
            [
                (ones, h_vol, const("HDB"), const("O"), const("reported"), const("HDB_historical")),
                (u_v_multi, u_vol, u_v_src, u_v_qf, u_v_meth, u_v_cd),
                (r_obs, r_vol, const("REVAP_BOR"), const("O"), const(r_meth), const(r_cyear)),
                (ones, u_vol, u_v_src, u_v_qf, u_v_meth, u_v_cd),
            ]
        )
        area_m2, area_src, area_qf, area_meth, area_cd = coalesce(
            [
                (ones, h_area, const("HDB"), const("O"), const("reported"), const("HDB_historical")),
                (u_a_multi, u_area, u_a_src, u_a_qf, u_a_meth, u_a_cd),
                (r_obs, r_area, const("REVAP_BOR"), const("O"), const(r_meth), const(r_cyear)),
                (ones, h_area_rc, const("HDB_ELEV+REVAP_CURVE"), const("C"), const(r_meth), const(r_cyear)),
                (ones, u_area, u_a_src, u_a_qf, u_a_meth, u_a_cd),
                (ones, h_area_emp, const("HDB_EMPIRICAL_DVDH"), const("C"), const("derived_empirical_ev_dvdh"), const("empirical")),
            ]
        )

    out = pd.DataFrame(
        {
            "RES_NAME": res.RES_NAME,
            "date": grid_dates,
            "stage_m": stage_m,
            "area_m2": area_m2,
            "volume_m3": vol_m3,
            "depth_m": np.nan,
            "qflag": "",
            "stage_qflag": stage_qf,
            "area_qflag": area_qf,
            "volume_qflag": vol_qf,
            "source": "",
            "stage_source": stage_src,
            "area_source": area_src,
            "volume_source": vol_src,
            "depth_source": "",
            "area_method": area_meth,
            "volume_method": vol_meth,
            "area_curve_date": area_cd,
            "volume_curve_date": vol_cd,
            "is_mixed_source": False,
            "process_date": process_date,
        }
    )

    # Seed forward-fill from existing history prior to w0 (or pre-window context fetched above)
    seed = _seed_from_existing(existing_df, w0.isoformat())
    if seed is None:
        # Fallback seed from pre-window fetched data (< w0)
        pre_s = r_df[r_df["date"] < w0.isoformat()] if not r_df.empty else pd.DataFrame()
        if not pre_s.empty and pre_s["r_obs"].any():
            last_r = pre_s[pre_s["r_obs"]].iloc[-1]
            seed = {
                "stage_m": last_r["r_stage_m"], "stage_source": "REVAP_BOR",
                "area_m2": last_r["r_area_m2"], "area_source": "REVAP_BOR", "area_curve_date": r_cyear,
                "volume_m3": last_r["r_vol_m3"], "volume_source": "REVAP_BOR", "volume_curve_date": r_cyear,
            }
    out = _apply_window_ffill(out, seed, removed_stage_mask=r_rem)
    return out[OUT_COLS], raw_count


def _process_usace(
    res: Any,
    w0: dt.date,
    w1: dt.date,
    process_date: str,
    existing_df: Optional[pd.DataFrame],
    stale_ffill_days: int = 90,
) -> tuple[pd.DataFrame, int, bool]:
    """Process a USACE-only reservoir with forward-fill for active gages."""
    fetch_start = w0 - dt.timedelta(days=CONTEXT_DAYS)
    u_df = fetch_usace_cluster(res.usace_all_offices, fetch_start, w1)
    raw_count = len(u_df)

    # Guard against forward-filling long-discontinued historical gages (no data in fetch window & last obs > stale_ffill_days old)
    if u_df.empty:
        is_recent = False
        if existing_df is not None and not existing_df.empty:
            obs_rows = existing_df[existing_df["qflag"].isin(["O", "P", "E"])]
            if not obs_rows.empty:
                last_obs_dt = dt.date.fromisoformat(str(obs_rows["date"].max())[:10])
                if (w1 - last_obs_dt).days <= stale_ffill_days:
                    is_recent = True
        if not is_recent:
            return pd.DataFrame(columns=OUT_COLS), 0, True  # inactive

    grid_dates = pd.date_range(w0, w1).strftime("%Y-%m-%d").tolist()
    base = pd.DataFrame({"date": grid_dates})
    if not u_df.empty:
        base = base.merge(u_df, on="date", how="left")
    else:
        for c in ("u_stage_m", "u_area_m2", "u_vol_m3"):
            base[c] = np.nan
        for c in ("u_stage_src", "u_area_src", "u_vol_src", "u_area_meth", "u_vol_meth", "u_area_cdate", "u_vol_cdate"):
            base[c] = ""

    a = base["u_area_m2"].to_numpy(dtype=np.float64)
    v = base["u_vol_m3"].to_numpy(dtype=np.float64)
    s = base["u_stage_m"].to_numpy(dtype=np.float64)
    am = base["u_area_meth"].fillna("").astype(str).to_numpy()
    vm = base["u_vol_meth"].fillna("").astype(str).to_numpy()

    out = pd.DataFrame(
        {
            "RES_NAME": res.RES_NAME,
            "date": grid_dates,
            "stage_m": s,
            "area_m2": a,
            "volume_m3": v,
            "depth_m": np.nan,
            "qflag": "",
            "stage_qflag": np.where(np.isfinite(s), "O", ""),
            "area_qflag": np.where(~np.isfinite(a), "", np.where(am == "reported", "O", "C")),
            "volume_qflag": np.where(~np.isfinite(v), "", np.where(vm == "reported", "O", "C")),
            "source": "",
            "stage_source": base["u_stage_src"].fillna("").astype(str).values,
            "area_source": base["u_area_src"].fillna("").astype(str).values,
            "volume_source": base["u_vol_src"].fillna("").astype(str).values,
            "depth_source": "",
            "area_method": am,
            "volume_method": vm,
            "area_curve_date": base["u_area_cdate"].fillna("").astype(str).values,
            "volume_curve_date": base["u_vol_cdate"].fillna("").astype(str).values,
            "is_mixed_source": False,
            "process_date": process_date,
        }
    )

    seed = _seed_from_existing(existing_df, w0.isoformat())
    if seed is None and not u_df.empty:
        pre = u_df[u_df["date"] < w0.isoformat()]
        if not pre.empty:
            seed = {}
            for vc, sc, cc, out_v, out_s, out_c in (
                ("u_stage_m", "u_stage_src", None, "stage_m", "stage_source", None),
                ("u_area_m2", "u_area_src", "u_area_cdate", "area_m2", "area_source", "area_curve_date"),
                ("u_vol_m3", "u_vol_src", "u_vol_cdate", "volume_m3", "volume_source", "volume_curve_date"),
            ):
                ok = pre[vc].notna()
                if ok.any():
                    r = pre.loc[ok].iloc[-1]
                    seed[out_v] = float(r[vc])
                    seed[out_s] = str(r[sc])
                    if cc and out_c:
                        seed[out_c] = str(r[cc])
    out = _apply_window_ffill(out, seed)
    # Drop completely empty rows if neither seed nor fetch produced any value
    has_any = out["stage_m"].notna() | out["area_m2"].notna() | out["volume_m3"].notna()
    out = out[has_any].reset_index(drop=True)
    return out[OUT_COLS], raw_count, False


# ============================================================================
# Public Entry Point: run()
# ============================================================================

def run_one(
    res: Any,
    w0: dt.date,
    w1: dt.date,
    process_date: str,
    existing_df: Optional[pd.DataFrame] = None,
    stale_ffill_days: int = 90,
) -> tuple[pd.DataFrame, int, str]:
    """Fetch, screen, merge, and forward-fill [w0, w1] for one reservoir. Returns (df, raw_rows, status)."""
    ASSETS.ensure_loaded()
    grp = _clean_str(res.reservoir_group).upper()
    for attempt in range(1, TRIES + 1):
        try:
            if grp == "TWDB":
                df, n_raw = process_twdb(res, w0, w1, process_date)
                return df, n_raw, "OK"
            if grp == "RECLAMATION":
                df, n_raw = _process_reclamation(res, w0, w1, process_date, existing_df)
                return df, n_raw, "OK"
            df, n_raw, inactive = _process_usace(res, w0, w1, process_date, existing_df, stale_ffill_days)
            return df, n_raw, ("INACTIVE" if inactive else "OK")
        except Exception as ex:
            if attempt == TRIES:
                raise
            log(f"  {res.res_id}: attempt {attempt} failed ({type(ex).__name__}: {str(ex)[:100]}); retrying")
            time.sleep(3 * attempt)
    return pd.DataFrame(columns=OUT_COLS), 0, "FAILED"


def run(
    reservoirs: pd.DataFrame,
    windows: dict[str, tuple[dt.date, dt.date]],
    existing_map: dict[str, Optional[pd.DataFrame]],
    workers: int = 10,
    process_date: Optional[str] = None,
    stale_ffill_days: int = 90,
) -> tuple[dict[str, pd.DataFrame], pd.DataFrame]:
    """Run all reservoirs concurrently; returns ({res_id: window_df}, report_df)."""
    ASSETS.ensure_loaded()
    process_date = process_date or dt.date.today().isoformat()
    log(f"owen.run: {len(reservoirs)} reservoirs, {workers} workers, process_date={process_date}")

    results_map: dict[str, pd.DataFrame] = {}
    report: list[dict[str, Any]] = []

    def job(res: Any) -> tuple[str, Optional[pd.DataFrame], dict[str, Any]]:
        t0 = time.time()
        rid = str(res.res_id)
        w0, w1 = windows[rid]
        rec: dict[str, Any] = {
            "res_id": rid,
            "RES_NAME": res.RES_NAME,
            "reservoir_group": res.reservoir_group,
            "window_start": w0.isoformat(),
            "window_end": w1.isoformat(),
        }
        try:
            df, n_raw, status = run_one(
                res, w0, w1, process_date, existing_map.get(rid), stale_ffill_days=stale_ffill_days
            )
            q = df["qflag"].value_counts() if not df.empty else pd.Series(dtype=int)
            rec.update(
                status=status,
                raw_rows=n_raw,
                rows=len(df),
                first=df["date"].min() if not df.empty else "",
                last=df["date"].max() if not df.empty else "",
                n_O=int(q.get("O", 0)),
                n_P=int(q.get("P", 0)),
                n_M=int(q.get("M", 0)),
                n_R=int(q.get("R", 0)),
                n_E=int(q.get("E", 0)),
                n_nan_area=int(df["area_m2"].isna().sum()) if not df.empty else 0,
                n_nan_volume=int(df["volume_m3"].isna().sum()) if not df.empty else 0,
            )
        except Exception as ex:
            df = None
            rec["status"] = f"FAILED {type(ex).__name__}: {str(ex)[:200]}"
            traceback.print_exc()
        rec["seconds"] = round(time.time() - t0, 2)
        return rid, df, rec

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futs = [pool.submit(job, r) for r in reservoirs.itertuples(index=False)]
        done_cnt = 0
        for fut in as_completed(futs):
            rid, df, rec = fut.result()
            report.append(rec)
            if df is not None and rec["status"] == "OK":
                results_map[rid] = df
            done_cnt += 1
            if done_cnt % 50 == 0 or done_cnt == len(futs) or str(rec["status"]).startswith("FAILED"):
                log(f"  [{done_cnt:3d}/{len(futs)}] {rec['reservoir_group']:<11} {rid:<32} {rec['seconds']:5.1f}s {rec['status'][:50]}")

    rep_df = pd.DataFrame(report).sort_values(["reservoir_group", "res_id"], ignore_index=True)
    return results_map, rep_df
