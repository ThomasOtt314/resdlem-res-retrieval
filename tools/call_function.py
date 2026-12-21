"""
call_function.py -- invoke the deployed owen-update Cloud Function by hand.

Sends the same signed POST that Cloud Scheduler sends (using `gcloud auth print-identity-token`),
waits for completion, prints the JSON summary, and exits 1 if the call or any reservoir failed.

Update URL (or pass --url / set OWEN_FUNCTION_URL) once the new GCP project is provisioned.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess

import requests

# Temporary placeholder URL — replace once new GCP project/region is deployed
URL = os.environ.get("OWEN_FUNCTION_URL", "https://us-central1-owen-reservoirs-TODO.cloudfunctions.net/owen-update")
TIMEOUT = 3700


def build_body(
    mode: str = "daily",
    days: int | None = None,
    max_catchup_days: int | None = None,
    start: str | None = None,
    end: str | None = None,
    only: list[str] | str | None = None,
    group: str | None = None,
    dry_run: bool = False,
) -> dict:
    body: dict = {"mode": mode}
    if days is not None:
        body["days"] = int(days)
    if max_catchup_days is not None:
        body["max_catchup_days"] = int(max_catchup_days)
    if start:
        body["start"] = str(start)
    if end:
        body["end"] = str(end)
    if only:
        body["only"] = ",".join(only) if isinstance(only, (list, tuple)) else str(only)
    if group:
        body["group"] = group
    if dry_run:
        body["dry_run"] = "true"
    return body


def identity_token() -> str:
    try:
        out = subprocess.run(["gcloud", "auth", "print-identity-token"], capture_output=True, text=True, check=True)
    except FileNotFoundError:
        raise SystemExit("gcloud not found on PATH")
    except subprocess.CalledProcessError as ex:
        raise SystemExit(f"gcloud auth print-identity-token failed:\n{ex.stderr.strip()}")
    return out.stdout.strip()


def call(url: str = URL, **kw) -> dict:
    body = build_body(**kw)
    r = requests.post(url, json=body, timeout=TIMEOUT, headers={"Authorization": f"Bearer {identity_token()}"})
    try:
        summary = r.json()
    except ValueError:
        r.raise_for_status()
        raise RuntimeError(f"HTTP {r.status_code}, response is not JSON: {r.text[:300]}")
    summary["_http_status"] = r.status_code
    return summary


def main() -> None:
    ap = argparse.ArgumentParser(description="Run the owen-update Cloud Function by hand.")
    ap.add_argument("--mode", default="daily", choices=["daily", "backfill"])
    ap.add_argument("--days", type=int, help="daily rolling lookback days (function default 30)")
    ap.add_argument("--max-catchup-days", type=int, help="cap automatic catchup days (function default 90)")
    ap.add_argument("--start", help="backfill start YYYYMMDD")
    ap.add_argument("--end", help="backfill end YYYYMMDD")
    ap.add_argument("--only", nargs="+", help="res_id or RES_NAME values")
    ap.add_argument("--group", choices=["TWDB", "RECLAMATION", "USACE"])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--url", default=URL)
    ap.add_argument("--print-only", action="store_true", help="print the request payload without sending")
    a = ap.parse_args()
    if a.mode == "backfill" and not (a.start and a.end):
        ap.error("backfill requires --start and --end")

    kw = dict(
        mode=a.mode,
        days=a.days,
        max_catchup_days=a.max_catchup_days,
        start=a.start,
        end=a.end,
        only=a.only,
        group=a.group,
        dry_run=a.dry_run,
    )
    if a.print_only:
        print("POST", a.url)
        print(json.dumps(build_body(**kw), indent=2))
        return

    print(f"POST {a.url} {json.dumps(build_body(**kw))} -- waiting...", flush=True)
    summary = call(a.url, **kw)
    print(json.dumps(summary, indent=2))
    bad = summary["_http_status"] != 200 or summary.get("error") or summary.get("reservoirs_failed")
    raise SystemExit(1 if bad else 0)


if __name__ == "__main__":
    main()
