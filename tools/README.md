# owen_code/tools/

Operational helper scripts (excluded from Cloud Function deployments via `.gcloudignore`).

| Script | Purpose |
| --- | --- |
| `run_local.py` | Runs `main.update()` locally, writing to `../merged_data` (default) or `--gcs` |
| `call_function.py` | Sends a signed POST to the deployed `owen-update` Cloud Function |
| `build_config_bundle.py` | Rebuilds `owen_code/config/` from workspace `merged_data/`, `data/`, and `historical_data/` |

Examples (from `owen_code/`):

```powershell
..\.venv\Scripts\python.exe tools\run_local.py --dry-run --only ABIQUIU_LAKE BELTON_LAKE
..\.venv\Scripts\python.exe tools\run_local.py --mode backfill --start 20261101 --end 20261221 --only LAKE_POWELL
..\.venv\Scripts\python.exe tools\call_function.py --print-only --days 30
```
