"""
call_function.py -- run the deployed revap-update Cloud Function by hand.

Sends the same signed POST the scheduler sends, using your own gcloud login
(gcloud auth print-identity-token), waits for the run, prints the JSON summary,
and exits 1 if the call failed or any reservoir failed.

Your account needs the Cloud Functions / Cloud Run invoker role on revap-update.

Usage:
  python3 call_function.py                                   # normal daily run
  python3 call_function.py --dry-run                         # compute, write nothing
  python3 call_function.py --only "GRASSY LAKE" "LAKE MEAD"
  python3 call_function.py --source BOR
  python3 call_function.py --mode backfill --start 20260101 --end 20260331
  python3 call_function.py --mode backfill --start 19790101 --end 20261215 --only "LAKE TAHOE"
  python3 call_function.py --print-only ...                  # show the request, send nothing

From other Python code:
  from call_function import call
  summary = call(mode='backfill', start='20261105', end='20261105', only=['GRASSY LAKE'])
"""
import argparse
import json
import subprocess
import sys

import requests

URL = 'https://us-central1-nasa-revap.cloudfunctions.net/revap-update'
TIMEOUT = 3700            # seconds; the function's own limit is 3600


def build_body(mode='daily', days=None, start=None, end=None, only=None,
               source=None, dry_run=False):
    """The JSON body main.revap_update reads (same keys as its query string)."""
    body = {'mode': mode}
    if days is not None:
        body['days'] = int(days)
    if start:
        body['start'] = str(start)
    if end:
        body['end'] = str(end)
    if only:                                   # main.py splits this on commas
        body['only'] = ','.join(only) if isinstance(only, (list, tuple)) else str(only)
    if source:
        body['source'] = source
    if dry_run:
        body['dry_run'] = 'true'
    return body


def identity_token():
    """ID token for your gcloud user login."""
    try:
        out = subprocess.run(['gcloud', 'auth', 'print-identity-token'],
                             capture_output=True, text=True, check=True)
    except FileNotFoundError:
        raise SystemExit('gcloud not found on PATH')
    except subprocess.CalledProcessError as ex:
        raise SystemExit(f'gcloud auth print-identity-token failed:\n{ex.stderr.strip()}')
    return out.stdout.strip()


def call(url=URL, **kw):
    """Run the function; returns the parsed JSON summary. Raises on HTTP errors
    other than the function's own 500 (which still carries a JSON summary)."""
    body = build_body(**kw)
    r = requests.post(url, json=body, timeout=TIMEOUT,
                      headers={'Authorization': f'Bearer {identity_token()}'})
    try:
        summary = r.json()
    except ValueError:
        r.raise_for_status()                       # e.g. 401/403 HTML page
        raise RuntimeError(f'HTTP {r.status_code}, response is not JSON: {r.text[:300]}')
    summary['_http_status'] = r.status_code
    return summary


def main():
    ap = argparse.ArgumentParser(description='Run the revap-update Cloud Function by hand.')
    ap.add_argument('--mode', default='daily', choices=['daily', 'backfill'])
    ap.add_argument('--days', type=int, help='daily: days back from the last observed day (function default 30)')
    ap.add_argument('--start', help='backfill start YYYYMMDD')
    ap.add_argument('--end', help='backfill end YYYYMMDD')
    ap.add_argument('--only', nargs='+', help='reservoir names exactly as in reservoirs.csv')
    ap.add_argument('--source', choices=['BOR', 'TWDB'])
    ap.add_argument('--dry-run', action='store_true', help='compute everything, write nothing')
    ap.add_argument('--url', default=URL)
    ap.add_argument('--print-only', action='store_true', help='print the request and exit')
    a = ap.parse_args()
    if a.mode == 'backfill' and not (a.start and a.end):
        ap.error('backfill needs --start and --end')

    kw = dict(mode=a.mode, days=a.days, start=a.start, end=a.end, only=a.only,
              source=a.source, dry_run=a.dry_run)
    if a.print_only:
        print('POST', a.url)
        print(json.dumps(build_body(**kw), indent=1))
        return

    print(f'POST {a.url} {json.dumps(build_body(**kw))} -- waiting (up to {TIMEOUT // 60} min)...',
          flush=True)
    summary = call(a.url, **kw)
    print(json.dumps(summary, indent=1))
    bad = summary['_http_status'] != 200 or summary.get('error') or summary.get('reservoirs_failed')
    raise SystemExit(1 if bad else 0)


if __name__ == '__main__':
    main()
