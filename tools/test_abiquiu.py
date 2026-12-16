"""
test_abiquiu.py -- run Abiquiu Lake through the pipeline code on REAL HydroData,
write nothing, and compare the result with BOR's own published storage.

Uses revap.py from the function folder (same code the Cloud Function runs).

Usage (from the repo root):
  python3 tools/test_abiquiu.py --function-dir .

Checks printed:
  1. HydroData pool-elevation CSV downloads and parses (rows, date range, blanks)
  2. revap.run_one result: rows, qflag counts, removed (R) days, stage range vs curve range
  3. pipeline volume vs BOR storage series (HydroData series 17), per year:
     median and max difference. Small differences = same datum and similar table;
     a step change between years = BOR switched area-capacity tables then.
"""
import argparse
import datetime as dt
import io
import os
import sys

import numpy as np
import pandas as pd

NAME = 'ABIQUIU LAKE'
STORAGE_URL = 'https://www.usbr.gov/uc/water/hydrodata/reservoir_data/2729/csv/17.csv'
AF = 1233.48

ap = argparse.ArgumentParser()
ap.add_argument('--function-dir', required=True)
ap.add_argument('--start', default='1979-01-01')
a = ap.parse_args()
sys.path.insert(0, os.path.abspath(a.function_dir))
import revap                                                    # noqa: E402

res_all = revap.load_reservoirs()
row = res_all[res_all['RES_NAME'] == NAME]
assert len(row) == 1, f'{NAME} not found once in reservoirs.csv'
res = next(row.itertuples(index=False))
s = dt.datetime.strptime(a.start, '%Y-%m-%d')
e = dt.datetime.combine(dt.date.today(), dt.time())

print('=== 1. raw HydroData pool elevation')
raw = revap.FETCH[res.source.upper()](res, s, e)
v = revap.num(raw['Value'])
print(f'rows {len(raw)}, {raw.Date.min()} .. {raw.Date.max()}, blank/unparseable {int(v.isna().sum())}, '
      f'elev {v.min():.2f} .. {v.max():.2f} ft')

print('\n=== 2. pipeline result (revap.run_one)')
df, n_raw = revap.run_one(res, s, e)
ft = df['stage_m'] / revap.FT_TO_M
bot, top = revap.curve_limits(res)
print(f'rows {len(df)}, {df.date.min()} .. {df.date.max()}, qflag {df.qflag.value_counts().to_dict()}')
print(f'stage {ft.min():.2f} .. {ft.max():.2f} ft; curve covers {bot} .. {top} ft; '
      f'days below/above curve: {(ft < bot).sum()} / {(ft > top).sum()}')
print('NaN area/volume days:', int(df.area_m2.isna().sum()), int(df.volume_m3.isna().sum()))
r = df[df.qflag == 'R']
print(f'removed (R) days: {len(r)}', r['date'].tolist()[:30])
mlong = df.qflag.eq('M').astype(int).groupby(df.qflag.ne('M').cumsum()).sum().max()
print('longest run of M days:', int(mlong))

print('\n=== 3. pipeline volume vs BOR storage (series 17)')
st = pd.read_csv(io.StringIO(revap.get(STORAGE_URL).text), dtype=str)
st = pd.DataFrame({'date': pd.to_datetime(st.iloc[:, 0].str.strip(), errors='coerce').dt.strftime('%Y-%m-%d'),
                   'bor_af': revap.num(st.iloc[:, 1]).values}).dropna()
m = df[df.qflag == 'O'].merge(st, on='date')
m['diff_af'] = m.volume_m3 / AF - m.bor_af
m['pct'] = 100 * m.diff_af / m.bor_af
yr = m.groupby(m.date.str[:4]).agg(days=('diff_af', 'size'), median_diff_af=('diff_af', 'median'),
                                   max_abs_diff_af=('diff_af', lambda x: x.abs().max()),
                                   median_pct=('pct', 'median'))
print(yr.round(1).to_string())
print('\nlast 5 observed days:')
print(m.tail(5).assign(ft=lambda q: (q.stage_m / revap.FT_TO_M).round(2),
                       pipe_af=lambda q: (q.volume_m3 / AF).round(0))[['date', 'ft', 'pipe_af', 'bor_af', 'diff_af']]
      .round(1).to_string(index=False))
