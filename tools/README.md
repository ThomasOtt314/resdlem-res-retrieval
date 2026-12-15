# tools/

Scripts for running the revap-update Cloud Function by hand. They are not part
of the deployed function.

| Script | What it does |
| --- | --- |
| `call_function.py` | Sends a signed POST to the deployed function (your gcloud login), waits, prints the JSON summary, exits 1 on any failure. `--print-only` shows the request without sending it. |
| `run_local.py` | Runs the same `main.update()` on your machine, writing to the bucket (or `--local-dir`). No 60-min limit; use it for long backfills. |

Examples (from the repo root, where main.py lives):

```bash
python3 tools/call_function.py --dry-run
python3 tools/call_function.py --mode backfill --start 19790101 --end 20261215 --only "LAKE TAHOE"
python3 tools/run_local.py --function-dir . --mode backfill --start 19790101 --end 20261215 --only "LAKE TAHOE"
```

Needs: `requests` and gcloud (call_function.py); pandas, numpy, requests,
dataretrieval, google-cloud-storage and `gcloud auth application-default login`
(run_local.py, bucket target).
