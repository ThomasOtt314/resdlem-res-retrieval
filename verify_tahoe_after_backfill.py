"""
verify_tahoe_after_backfill.py -- check the Lake Tahoe file in the bucket after
the backfill: was it rewritten, does it use the new area curve, and are the
area dips gone?

Download first:
  gcloud storage cp gs://operevap-res-retrieval-elevation/by_reservoir/LAKE_TAHOE.csv LAKE_TAHOE_after.csv
Then:
  python3 verify_tahoe_after_backfill.py LAKE_TAHOE_after.csv LAKE_TAHOE-ELEVATION_AREA.csv
(the second file = the NEW curve)
"""
import sys
import numpy as np
import pandas as pd

AC_TO_M2, FT_TO_M = 4046.86, 0.3048
d = pd.read_csv(sys.argv[1])
new = pd.read_csv(sys.argv[2])
ft = d['stage_m'] / FT_TO_M

print('rows:', len(d), '| dates', d['date'].min(), '..', d['date'].max())
print('process_date values:', d['process_date'].value_counts().sort_index().to_dict())

expect = np.interp(ft, new['Elevation'], new['Area']) * AC_TO_M2
print(f'area_m2 vs NEW curve: max |diff| {np.nanmax(np.abs(d["area_m2"] - expect)):.3f} m2  (expect ~0)')

s = np.sign(d['stage_m'].diff()) * np.sign(d['area_m2'].diff())
print('days area and stage move opposite:', int((s < 0).sum()), ' (expect 0)')
print('duplicate dates:', int(d['date'].duplicated().sum()), ' (expect 0)')
print('depth_m == volume/area:',
      bool(np.allclose(d['depth_m'], d['volume_m3'] / d['area_m2'], equal_nan=True)))
