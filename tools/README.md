# tools/

Scripts for running and checking the revap-update Cloud Function by hand.
None of them is part of the deployed function (.gcloudignore leaves tools/ out).

| Script | What it does |
| --- | --- |
| `call_function.py` | Sends a signed POST to the deployed function (your gcloud login), waits, prints the JSON summary, exits 1 on any failure. `--print-only` shows the request without sending it. |
| `run_local.py` | Runs the same `main.update()` on your machine, writing to the bucket (or `--local-dir`). No 60-min limit; use it for long backfills. |
| `qa_reservoir_record.py` | Data-quality report for one downloaded `by_reservoir` file: gaps, duplicates, flags, area/volume vs the curves, stage jumps, flat stretches; optional comparison with an older copy. |
| `test_abiquiu.py` | Runs Abiquiu Lake through `revap.py` on real BOR HydroData without writing, and compares pipeline volume with BOR storage per year. |
| `build_tahoe_area_curve.py` | How `curves/LAKE_TAHOE-ELEVATION_AREA.csv` was built (Dec 2026): area = slope of the TROA storage table over +-0.5 ft, removing 10-AF rounding dips. |

Examples (from the repo root, where main.py lives):

```bash
python3 tools/call_function.py --dry-run
python3 tools/call_function.py --mode backfill --start 19790101 --end 20261216 --only "ABIQUIU LAKE"
python3 tools/run_local.py --function-dir . --mode backfill --start 19790101 --end 20261216 --only "ABIQUIU LAKE"
python3 tools/test_abiquiu.py --function-dir .
python3 tools/qa_reservoir_record.py ABIQUIU_LAKE_after.csv curves/ABIQUIU_LAKE-ELEVATION_AREA.csv curves/ABIQUIU_LAKE-ELEVATION_CAPACITY.csv
```

Needs: `requests` and gcloud (call_function.py); pandas, numpy, requests,
dataretrieval, google-cloud-storage and `gcloud auth application-default login`
(run_local.py, bucket target); pandas, numpy (the rest).
