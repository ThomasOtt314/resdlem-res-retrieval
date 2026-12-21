# tools/

Operational helper scripts (excluded from Cloud Function deployments via `.gcloudignore`).

| Script | Purpose |
| --- | --- |
| `run_local.py` | Runs `main.update()` locally, writing to `D:\usace-reservoirs\merged_data` (default) or `--gcs` |
| `call_function.py` | Sends a signed POST to the deployed `owen-update` Cloud Function |
| `build_config_bundle.py` | Rebuilds `config/` from `D:\usace-reservoirs` (`merged_data/`, `data/`, and `historical_data/`) |

Examples (from `D:\resdlem-res-retrieval`):

```powershell
D:\usace-reservoirs\.venv\Scripts\python.exe tools\run_local.py --dry-run --only ABIQUIU_LAKE BELTON_LAKE
D:\usace-reservoirs\.venv\Scripts\python.exe tools\run_local.py --mode backfill --start 20261101 --end 20261221 --only LAKE_POWELL
D:\usace-reservoirs\.venv\Scripts\python.exe tools\call_function.py --print-only --days 30
```
