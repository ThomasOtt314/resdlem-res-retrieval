"""
qa_reservoir_record.py -- data-quality report for one by_reservoir file (any BOR-style reservoir
with a Table curve: stage, area and volume checked against its curves/ files).

Usage:
  python3 tools/qa_reservoir_record.py RECORD.csv AREA_CURVE.csv CAPACITY_CURVE.csv [OLD_RECORD.csv]
"""
import sys
import numpy as np
import pandas as pd

FT, AC, AF = 0.3048, 4046.86, 1233.48
rec_f, area_f, cap_f = sys.argv[1:4]
old_f = sys.argv[4] if len(sys.argv) > 4 else None
d = pd.read_csv(rec_f, dtype={'date': str, 'process_date': str, 'qflag': str})
a, c = pd.read_csv(area_f), pd.read_csv(cap_f)
ft = d['stage_m'] / FT

print('=== structure')
print(f'rows {len(d)}, dates {d.date.min()} .. {d.date.max()}, columns {list(d.columns)}')
dt_ = pd.to_datetime(d['date'])
full = pd.date_range(dt_.min(), dt_.max())
print(f'missing calendar days: {len(full) - dt_.nunique()}, duplicate dates: {d.date.duplicated().sum()}, '
      f'sorted: {dt_.is_monotonic_increasing}')
print('NaN per column:', {k: int(v) for k, v in d.isna().sum().items() if v})
print('RES_NAME:', d.RES_NAME.unique().tolist(), '| source:', d.source.unique().tolist(),
      '| process_date:', d.process_date.value_counts().to_dict())

print('\n=== flags')
print(d.qflag.value_counts().to_dict())
for f in ('M', 'R'):
    s = d[d.qflag == f]
    if len(s):
        print(f'  {f} days: {s.date.tolist()[:20]}{" ..." if len(s) > 20 else ""}')

print('\n=== internal consistency (against the curves in curves/)')
ea = np.interp(ft, a.Elevation, a.Area) * AC
ev = np.interp(ft, c.Elevation, c.Capacity) * AF
print(f'area_m2  vs area curve(stage):     max |diff| {np.abs(d.area_m2 - ea).max():.3f} m2')
print(f'volume_m3 vs capacity curve(stage): max |diff| {np.abs(d.volume_m3 - ev).max():.3f} m3')
print(f'depth_m == volume/area: {np.allclose(d.depth_m, d.volume_m3 / d.area_m2)}')
print(f'stage {ft.min():.2f} .. {ft.max():.2f} ft (curves cover {max(a.Elevation.min(), c.Elevation.min())} '
      f'.. {min(a.Elevation.max(), c.Elevation.max())} ft)')
print(f'area {d.area_m2.min()/1e6:.3f} .. {d.area_m2.max()/1e6:.3f} km2, '
      f'volume {d.volume_m3.min()/1e9:.3f} .. {d.volume_m3.max()/1e9:.3f} km3, '
      f'depth {d.depth_m.min():.2f} .. {d.depth_m.max():.2f} m')
sgn = np.sign(d.stage_m.diff())
print('days where area / volume move opposite to stage:',
      int((sgn * np.sign(d.area_m2.diff()) < 0).sum()), '/', int((sgn * np.sign(d.volume_m3.diff()) < 0).sum()))

print('\n=== stage behaviour')
ds = ft.diff()
print(f'day-to-day change (ft): median |d| {ds.abs().median():.3f}, 99.9th pct {ds.abs().quantile(.999):.3f}, '
      f'max rise {ds.max():.3f}, max fall {ds.min():.3f}')
big = d.loc[ds.abs() > 0.15, ['date']].assign(change_ft=ds[ds.abs() > 0.15].round(3),
                                               stage_ft=ft[ds.abs() > 0.15].round(2))
print(f'days with |change| > 0.15 ft: {len(big)}')
if len(big):
    print(big.head(40).to_string(index=False), '...' if len(big) > 40 else '')
# runs of identical stage (filled values or a stuck gauge)
same = (ds == 0).astype(int)
run_id = (same == 0).cumsum()
runs = same.groupby(run_id).sum()
print(f'longest run of identical stage: {runs.max() + 1} days; runs >= 7 days: {(runs >= 6).sum()}')
for rid in runs[runs >= 6].index[:10]:
    idx = run_id[run_id == rid].index
    print(f'  {d.date[idx[0]]} .. {d.date[idx[-1]]} ({len(idx)} days) at {ft[idx[0]]:.2f} ft, '
          f'flags {d.qflag[idx].value_counts().to_dict()}')

yr = d.assign(y=d.date.str[:4], ft=ft).groupby('y')['ft'].agg(['min', 'max', 'count'])
print('\nyears with < 365 days:', yr[yr['count'] < 365]['count'].to_dict())
print(f'record low {ft.min():.2f} ft on {d.date[ft.idxmin()]}, record high {ft.max():.2f} ft on {d.date[ft.idxmax()]}')
print('NaN area / volume days:', int(d.area_m2.isna().sum()), int(d.volume_m3.isna().sum()))

if old_f:
    print('\n=== compared with the earlier file')
    o = pd.read_csv(old_f, dtype={'date': str})
    m = d.merge(o, on='date', suffixes=('', '_old'))
    for col in ('stage_m', 'volume_m3', 'qflag'):
        n = (m[col] != m[col + '_old']).sum()
        print(f'{col}: {n} days differ')
    dA = (m.area_m2 - m.area_m2_old) / 1e6
    print(f'area_m2: max |diff| {dA.abs().max():.3f} km2, mean {dA.mean():+.4f} km2; '
          f'depth max |diff| {(m.depth_m - m.depth_m_old).abs().max():.3f} m')
    print('dates only in new file:', sorted(set(d.date) - set(o.date)))
