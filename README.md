# REVAP reservoir update — README

Daily stage, area, volume and mean depth for 261 operational reservoirs (150 BOR-style elevation sources, 111 TWDB), written to `gs://operevap-res-retrieval-elevation` (project `nasa-revap`).

## Files

| Repo file | Purpose |
| --- | --- |
| `main.py` | Entry point; decides the write window and updates the bucket |
| `revap.py` | Downloads, outlier checks, gap filling, curves, unit conversion |
| `reservoirs.csv` | One row per reservoir (see Adding a reservoir) |
| `curves/` | BOR elevation–area and elevation–capacity curves |
| `requirements.txt` | Dependencies |
| `.gcloudignore` | Deploys only the files above |

| Bucket path | Contents |
| --- | --- |
| `by_reservoir/<NAME>.csv` | Full record of one reservoir (non-alphanumerics → `_`, e.g. `LAKE_MEAD.csv`) |
| `by_date/YYYY/MM/res_YYYYMMDD.csv` | All reservoirs for one day |
| `reports/run_<process_date>_<mode>.csv` | One line per reservoir per run: status, rows, qflag counts, window |

| Column | Unit / format |
| --- | --- |
| `RES_NAME` | as in `reservoirs.csv` |
| `date` | YYYY-MM-DD |
| `stage_m` | m (`-9999` for TWDB: elevation not stored) |
| `area_m2` | m² |
| `volume_m3` | m³ |
| `depth_m` | m, mean depth = volume ÷ area |
| `qflag` | see QA/QC |
| `source` | `BOR` or `TWDB` |
| `process_date` | YYYY-MM-DD, date of the run that wrote this row |

## What a run does

1. Downloads the full record (1979 → today) of every reservoir in the run (it is not too heavy).
2. BOR: one elevation (ft) per day → outlier checks → fill gaps (forward fill) → area and volume from the curves.
3. TWDB: area and storage as published → fill gaps (forward fill) → convert.
4. Keeps rows from `start_year` onward. It is the instilation year of reservoir.
5. Rewrites only the rows inside each reservoir's write window, in both copies. Everything else in the bucket is left as is. A reservoir that fails keeps its old rows.

| Mode | Write window |
| --- | --- |
| Daily (scheduled) | From 30 days before the reservoir's last observed (`O`) day — or 30 days before today, if that is earlier — through today |
| Backfill | `start` … `end`, the same for every reservoir |

A reservoir reporting normally gets about 30 days; one that stopped reporting gets everything since shortly before its last reading.

## Outlier removal (BOR only)

`flag_outliers` in `revap.py`; the settings are constants in the code. Three steps over the whole record, each on the readings the previous step kept:

| Step | Flags a reading when | Catches |
| --- | --- | --- |
| 1. range | > 100 ft above the curve's top, or > 50 ft below its bottom | long runs of impossible values, placeholders (0, 5000, 998877) |
| 2. gross | > 100 ft from the median of the surrounding 31 readings | single wild readings |
| 3. spike | a 1–2 reading jump away from both neighbours that comes back, larger than max(3 ft, 5 × local day-to-day noise); only where neighbours are ≤ 3 days away | short bad readings, typos |

Curve range = elevations covered by both curves (Table: first/last `Elevation`; ACAP32: first `Elev_Base` … last `Elev_Base` + last step). A rejected reading is replaced as in QA/QC below.

Tested on all 117 BOR records (Nov 2026): 826 days flagged; real drawdowns were not flagged; some 3–5 ft one-day flags on noisy forebays (Marys, Pinewood, Flatiron) may be real.

## QA/QC

| `qflag` | Source | Meaning | Value written |
| --- | --- | --- | --- |
| `O` | BOR, TWDB | Observed. TWDB: both area and storage published that day | as reported |
| `M` | BOR, TWDB | Missing. BOR: no reading that day (including today, before the source posts it). TWDB: area or storage not published that day | BOR: previous day's value (next day's at the start of a record). TWDB: each missing column carries its last published value; published columns are real |
| `R` | BOR | Removed by the outlier checks | previous day's value (next day's at the start of a record) |
| `S` | archive | Static value, from the seeded historical archive; never written by this code | as in the archive |

- **Curves:** Table curves clamp to the first/last row outside their range. ACAP32: below the first `Elev_Base` → blank area/volume; above the last → the last segment is extended.
- **Depth:** volume ÷ area. TWDB: computed on days with both values, then carried forward.

## Running the function by hand

Use `call_function.py` from the tools folder. It sends the same signed POST the scheduler sends (your gcloud login), waits for the run, prints the JSON summary, and exits 1 on an error.

| Task | Command |
| --- | --- |
| Normal daily run | `python3 call_function.py` |
| Daily run, nothing written | `python3 call_function.py --dry-run` |
| One reservoir | `python3 call_function.py --only "GRASSY LAKE"` |
| A batch of reservoirs | `python3 call_function.py --only "GRASSY LAKE" "LAKE MEAD" "PINEWOOD LAKE"` |
| All BOR or all TWDB | `python3 call_function.py --source BOR` |
| A date range | `python3 call_function.py --mode backfill --start 20260101 --end 20260331` |
| A single date | `python3 call_function.py --mode backfill --start 20261105 --end 20261105` |
| One reservoir, date range | `python3 call_function.py --mode backfill --start 20260101 --end 20261110 --only "GRASSY LAKE"` |
| One reservoir, full history | `python3 call_function.py --mode backfill --start 19790101 --end 20261110 --only "GRASSY LAKE"` |
| From other Python code | `from call_function import call` then `call(mode='backfill', start='20261105', end='20261105', only=['GRASSY LAKE'])` |

| Option | Default | Meaning |
| --- | --- | --- |
| `--mode` | `daily` | `daily` or `backfill` |
| `--days` | `30` | daily: days back from the last observed day |
| `--start`, `--end` | – | backfill, `YYYYMMDD` |
| `--only` | all | reservoir names exactly as in `reservoirs.csv`, each in quotes |
| `--source` | all | `BOR` or `TWDB` |
| `--dry-run` | off | compute everything, write nothing |

Options combine freely. The function returns HTTP 200, or 500 if any reservoir failed; the others are still written.

Logs:

```bash
gcloud functions logs read revap-update --gen2 --region=us-central1 --project=nasa-revap --limit=100
```

Long backfills can exceed the function's 60-min limit (the full BOR history took ~15 min locally). Run them locally with `run_local.py` from the tools folder — same code, same parameters:

```bash
python3 run_local.py --function-dir <function folder> --mode backfill --start 19790101 --end 20261110 --source BOR
```

## Deploy

Run from the function folder:

```bash
gcloud functions deploy revap-update --gen2 --project=nasa-revap --region=us-central1 --runtime=python314 --source=. --entry-point=revap_update --trigger-http --timeout=3600s
```

## Schedule

The job posts `{"mode":"daily"}` as service account `revap-scheduler@nasa-revap.iam.gserviceaccount.com` (invoker on the function), with a 30-min deadline and 2 retries 10 min apart.

| Task | Command |
| --- | --- |
| Show the job | `gcloud scheduler jobs describe revap-update-daily --location=us-central1 --project=nasa-revap` |
| Run it now | `gcloud scheduler jobs run revap-update-daily --location=us-central1 --project=nasa-revap` |
| Pause | `gcloud scheduler jobs pause revap-update-daily --location=us-central1 --project=nasa-revap` |
| Resume | `gcloud scheduler jobs resume revap-update-daily --location=us-central1 --project=nasa-revap` |
| Change the time | `gcloud scheduler jobs update http revap-update-daily --location=us-central1 --project=nasa-revap --schedule="0 0 * * *" --time-zone="America/Los_Angeles"` |

## Adding a reservoir

1. **Find the source codes** and check the data comes in feet (BOR) or acres / acre-ft (TWDB). Note the elevation datum of both the data and the curve; they must match (or set `elev_offset_ft`).
2. **BOR only — add the curve file(s) to `curves/`**, named `<NAME>-…csv` (formats in the first table below).
3. **Add a row to `reservoirs.csv`** (columns in the second table below). TWDB check: `https://www.waterdatafortexas.org/reservoirs/individual/<site>.csv` must open. HydroData check: `https://www.usbr.gov/uc/water/hydrodata/reservoir_data/<site>/csv/<param>.csv` must open and start with `datetime,`.
4. **Deploy** (command above).
5. **Test without writing:** `python3 call_function.py --dry-run --only "NEW RESERVOIR"` — the response must show `reservoirs_ok: 1`. Before deploying, the same test runs locally: `python3 run_local.py --function-dir <function folder> --only "NEW RESERVOIR" --dry-run`.
6. **Load its history** (the daily run only covers recent days): `python3 call_function.py --mode backfill --start 19790101 --end <today YYYYMMDD> --only "NEW RESERVOIR"`
7. **Check:** `gcloud storage cat gs://operevap-res-retrieval-elevation/by_reservoir/NEW_RESERVOIR.csv | tail`
8. **Monitoring dashboard:** add the reservoir to the dashboard's own `reservoirs.csv` (`RES_NAME`, `source`, `LAT`, `LON`) and redeploy the dashboard.

**Curve files (BOR)**

| `curve_type` | Files | Columns | Units |
| --- | --- | --- | --- |
| `Table` | `<NAME>-ELEVATION_AREA.csv` and `<NAME>-ELEVATION_CAPACITY.csv` | `Elevation,Area` / `Elevation,Capacity` | ft, acres / ft, acre-ft |
| `ACAP32` | one file, used for both | `Eqn_No,Elev_Base,Cap_Base,A1,A2,A3` | ft, acres, acre-ft |

**`reservoirs.csv` columns by source**

| Column | RISE | CDEC | CPN_Hydromet | MB_Hydromet | USGS | HydroData | TWDB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `RES_NAME` | upper-case name | same | same | same | same | same | same |
| `source` | `RISE` | `CDEC` | `CPN_Hydromet` | `MB_Hydromet` | `USGS` | `HydroData` | `TWDB` |
| `site` | RISE item id of the daily elevation series, e.g. `114` | station, e.g. `CMN` | station, e.g. `aga` | station, e.g. `BONC` | site number, e.g. `10344490` | BOR Upper Colorado HydroData site id, e.g. `2729` | page name, e.g. `comanche-creek` |
| `param` | – | sensor, e.g. `6` | pcode, e.g. `fb` | pcode, e.g. `FB` | parameter code, e.g. `62614` | series id, `49` = pool elevation (ft) | – |
| `stat` | – | duration, e.g. `D` | – | – | statistic id for daily values, e.g. `32400`; blank = 15-min data averaged per local day | – | – |
| `tz` | – | – | – | – | needed when `stat` is blank, e.g. `America/Denver` | – | – |
| `start_year` | first year to keep | same | same | same | same | same | impoundment year |
| `curve_type` | `Table` or `ACAP32` | same | same | same | same | same | – |
| `area_curve`, `volume_curve` | curve file names without `.csv` | same | same | same | same | same | – |
