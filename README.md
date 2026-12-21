# OWEN Reservoir Daily Update Pipeline (`resdlem-res-retrieval`)

Daily SI stage (`stage_m`), surface area (`area_m2`), storage volume (`volume_m3`), and mean depth (`depth_m`) updater for **854 physical reservoirs** across **TWDB (111)**, **Reclamation (170)**, and **USACE CWMS (573)**, with full per-variable source provenance, quality flags, and curve-effective-date tracking.

Designed to run identically **locally** (CLI / Task Scheduler writing to `D:\usace-reservoirs\merged_data`) or as a **Google Cloud Function (Gen 2)** writing to a GCS bucket (temporary placeholder `BUCKET` / `GCP_PROJECT` defaults in `main.py` — override via env vars once provisioned).

---

## Folder Layout

| Path | Purpose |
| --- | --- |
| `main.py` | Orchestrator, `GCSStore` / `LocalStore`, Cloud Function entry point (`owen_update`), `by_reservoir/` + `by_date/` + `reports/` + metadata refresh |
| `owen.py` | Live API fetchers (`RISE`, `CDEC`, `CPN_Hydromet`, `MB_Hydromet`, `USGS`, `TWDB`, `HDB uchdb2`, `USACE CWMS`), QA/QC screening, Hybrid merge engine, and forward-fill |
| `update_curves.py` | Periodic curve checker (local `curves/*.csv` SHA-256 hashes + live USACE CWMS ratings) that automatically re-evaluates affected historical dates when curves change |
| `config/` | Compact self-contained tables (~12 MB): `reservoirs.csv`, `hdb_sdi_map.csv`, `hdb_empirical_curves.parquet`, `usace_series_registry.parquet`, `usace_curves.parquet`, `usace_empirical_curves.parquet`, `usace_qc_bounds.parquet`, `curve_manifest.json` |
| `curves/` | BOR/REVAP `Table` and `ACAP32` elevation–area / elevation–capacity curves |
| `tools/` | `run_local.py` (local CLI runner), `call_function.py` (signed HTTP trigger), `build_config_bundle.py` (regenerates `config/` from workspace) |
| `requirements.txt` | Cloud Function & local dependencies |

---

## Output Layout (Both Formats — Same Structure as REVAP)

| Path (Local or GCS) | Contents |
| --- | --- |
| `by_reservoir/<RES_ID>.csv` | Full historical + daily SI record per reservoir (`21` columns, missing values = blank/`NaN`) |
| `by_date/YYYY/MM/res_YYYYMMDD.csv` | All updated reservoirs for one calendar day (`res_id` + `21` columns) |
| `reports/run_<process_date>_<mode>.csv` | Per-reservoir status, row counts, `qflag` breakdown, and window |
| `reservoirs_metadata.csv` | Automatically refreshed coverage and latest-value columns when present in store |

---

## Merge, Curve & Forward-Fill Rules

- **TWDB (`111` sites):** TWDB-only (`waterdatafortexas.org`), never mixed with HDB or USACE. Forward-fills missing days (`qflag = 'M'`) through today; missing `stage_m` is `NaN`.
- **Reclamation (`170` sites — Hybrid Rule):**
  - On the **13 active-storage-only HDB sites** (`hdb_active_storage_revap_primary = True`: Moon Lake, Lake Mead, Willard Bay, Steinaker, Hyrum, Causey, Eden, Meeks Cabin, East Canyon, Deer Creek, Rockport, Big Sandy, Stateline): `REVAP_BOR (O)` → `USACE multi-survey` → `HDB_ELEV+REVAP_CURVE` (total storage including dead pool) → `USACE` → `HDB` → forward-fill (`M`/`R`).
  - On all **other Reclamation sites**: `HDB` (captures historical time-varying curves & sedimentation) → `USACE multi-survey` (13 sites where USACE has >1 historical survey) → `REVAP_BOR (O)` → `HDB_ELEV+REVAP_CURVE` → `USACE` → `HDB_EMPIRICAL_DVDH` → forward-fill (`M`/`R`).
- **USACE-only (`573` sites):** Deduplicated across offices, QA/QC v2 screened, evaluated against active/historical CWMS & empirical curves, converted to SI, and forward-filled (`qflag = 'M'`) across missing/unposted days for active gages (discontinued historical gages older than `--stale-ffill-days`, default `90`, are skipped cleanly).
- **Windowing:** Daily runs always overwrite the past **`--days 30`** days (adjustable) to capture late postings and QA revisions, widening back to `days` before a stale gage's last observed day capped at **`--max-catchup-days 90`**. `--mode backfill --start YYYYMMDD --end YYYYMMDD` runs arbitrary date spans with no cap.

---

## Running Locally

From `D:\resdlem-res-retrieval` (local data defaults to `D:\usace-reservoirs\merged_data`, overridable via `--local-dir` or `OWEN_LOCAL_DATA_DIR`):

```powershell
# Normal 30-day rolling daily update into D:\usace-reservoirs\merged_data
D:\usace-reservoirs\.venv\Scripts\python.exe tools\run_local.py

# Dry-run preview (fetches live APIs, computes everything, writes nothing)
D:\usace-reservoirs\.venv\Scripts\python.exe tools\run_local.py --dry-run --only ABIQUIU_LAKE BELTON_LAKE FOSS_RESERVOIR OAHE_DAM_RESERVOIR

# Custom 14-day rolling window for Reclamation sites only
D:\usace-reservoirs\.venv\Scripts\python.exe tools\run_local.py --days 14 --group RECLAMATION

# Explicit historical backfill
D:\usace-reservoirs\.venv\Scripts\python.exe tools\run_local.py --mode backfill --start 20261101 --end 20261221 --only LAKE_POWELL

# Write directly to GCS (once bucket/project are provisioned)
D:\usace-reservoirs\.venv\Scripts\python.exe tools\run_local.py --gcs --bucket YOUR_BUCKET --project YOUR_PROJECT
```

---

## Periodic Rating-Curve Updates & Historical Refresh

Run `update_curves.py` periodically (e.g., monthly or after editing a file in `curves/`) to check for new or revised rating curves and automatically re-evaluate affected historical dates:

```powershell
# Preview local + live USACE CWMS curve changes (no writes)
D:\usace-reservoirs\.venv\Scripts\python.exe update_curves.py --dry-run

# Check only edits in curves/*.csv
D:\usace-reservoirs\.venv\Scripts\python.exe update_curves.py --local-only

# Apply detected curve updates & refresh historical records in D:\usace-reservoirs\merged_data
D:\usace-reservoirs\.venv\Scripts\python.exe update_curves.py
```

---

## Google Cloud Function Deployment (Once GCP Project & Bucket Are Ready)

Replace `YOUR_PROJECT` and `YOUR_BUCKET` below (and optionally update defaults in `main.py` and `tools/call_function.py`):

```bash
gcloud functions deploy owen-update \
  --gen2 \
  --project=YOUR_PROJECT \
  --region=us-central1 \
  --runtime=python312 \
  --source=. \
  --entry-point=owen_update \
  --trigger-http \
  --timeout=3600s \
  --memory=2Gi \
  --set-env-vars=BUCKET=YOUR_BUCKET,GCP_PROJECT=YOUR_PROJECT
```
