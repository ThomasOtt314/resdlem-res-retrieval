"""
preview_tahoe_new_area.py -- apply a new area curve to the existing Lake Tahoe
output (stage is unchanged, so only area_m2 and depth_m change) and compare.
Uses the same lookup as revap.py: np.interp on the Table curve, x 4046.86.
This is a PREVIEW only; the real update is a backfill run of the pipeline.

Usage:
  python3 preview_tahoe_new_area.py LAKE_TAHOE.csv OLD_AREA.csv NEW_AREA.csv PREVIEW_OUT.csv
"""
import sys
import numpy as np
import pandas as pd

AC_TO_M2, FT_TO_M = 4046.86, 0.3048
data_f, old_f, new_f, out_f = sys.argv[1:5]
d = pd.read_csv(data_f)
old, new = pd.read_csv(old_f), pd.read_csv(new_f)
ft = d['stage_m'] / FT_TO_M

# 1. the existing file really was made with the old curve
a_old = np.interp(ft, old['Elevation'], old['Area']) * AC_TO_M2
print(f'existing area_m2 vs old curve: max |diff| {np.abs(a_old - d["area_m2"]).max():.3f} m2')

# 2. new area and depth
a_new = np.interp(ft, new['Elevation'], new['Area']) * AC_TO_M2
p = d.copy()
p['area_m2'] = a_new
p['depth_m'] = p['volume_m3'] / p['area_m2']
p.to_csv(out_f, index=False)

dA = (a_new - d['area_m2']) / 1e6
print(f'area change: max |{np.abs(dA).max():.3f}| km2, mean {dA.mean():+.4f} km2')
print(f'depth change: max |{np.abs(p["depth_m"] - d["depth_m"]).max():.3f}| m')

def opposite(area):
    s = np.sign(d['stage_m'].diff()) * np.sign(pd.Series(area).diff())
    return int((s < 0).sum())
print('days area and stage move opposite: old', opposite(d['area_m2'].to_numpy()),
      '| new', opposite(a_new))

# 3. where the curves differ most
e = np.round(np.arange(6219.5, 6230.11, 0.05), 2)
diff = np.interp(e, new['Elevation'], new['Area']) - np.interp(e, old['Elevation'], old['Area'])
top = np.argsort(-np.abs(diff))[:6]
print('largest curve differences (new - old):',
      ', '.join(f'{e[k]} ft {diff[k]:+.0f} ac' for k in sorted(top)))
