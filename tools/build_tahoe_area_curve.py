"""
build_tahoe_area_curve.py -- rebuild LAKE_TAHOE-ELEVATION_AREA.csv from the
capacity curve without the 10-AF rounding noise.

Why: the capacity table's real data is one storage value every 0.1 ft rounded
to 10 AF (the 0.01-ft rows are straight-line fills). Area taken as the storage
step over 0.1 ft is therefore off by up to +-100 ac, which makes the curve dip.

Method: area at each 0.1-ft elevation E = slope at E of a least-squares
quadratic fitted to storage over the 11 real 0.1-ft rows E-0.5 .. E+0.5 ft
(AF per ft = acres). At the two ends of the table the 11-row window is shifted
inward so it stays inside the data; the slope is still taken at E. Below 6220.0 ft the table has one row (6219.0), so the single
point 6219.5 ft = (S(6220.0) - S(6219.0)) / 1 ft is kept as is.

Usage:
  python3 build_tahoe_area_curve.py CAPACITY.csv OLD_AREA.csv NEW_AREA.csv
"""
import sys
import numpy as np
import pandas as pd

HALF = 5                       # rows each side -> 11 rows = 1.0 ft window

cap_f, old_f, out_f = sys.argv[1:4]
c = pd.read_csv(cap_f)
c['E'] = c['Elevation'].round(2)

# the real data: rows on whole tenths of a foot, from 6220.0 up
tenth = c[((c['E'] * 10).round(6) % 1 == 0) & (c['E'] >= 6220.0)].reset_index(drop=True)
assert (tenth['Capacity'] % 10 == 0).all(), '0.1-ft rows are not all multiples of 10 AF'
assert np.allclose(np.diff(tenth['E']), 0.1), '0.1-ft rows are not evenly spaced'
E = tenth['E'].to_numpy()
S = tenth['Capacity'].to_numpy(float)
n = len(E)

area = np.empty(n)
for i in range(n):
    lo = min(max(i - HALF, 0), n - (2 * HALF + 1))      # shift window inward at the ends
    x, y = E[lo:lo + 2 * HALF + 1] - E[i], S[lo:lo + 2 * HALF + 1]
    # quadratic least squares, slope taken AT E (x = 0). For a centred window
    # this equals the straight-line slope; for the shifted end windows it
    # avoids assigning the slope of the window's middle to the edge point.
    area[i] = np.polyfit(x, y, 2)[1]                     # AF/ft = acres

# keep the lone point below 6220.0 (only one capacity row exists there)
s6219 = c.loc[c['E'] == 6219.0, 'Capacity'].iloc[0]
s6220 = c.loc[c['E'] == 6220.0, 'Capacity'].iloc[0]
new = pd.DataFrame({'Elevation': np.r_[6219.5, E],
                    'Area': np.r_[(s6220 - s6219) / 1.0, area].round(1)})
new.to_csv(out_f, index=False)

# ---------------------------------------------------------------- checks
old = pd.read_csv(old_f)
print(f'rows: old {len(old)}, new {len(new)}; elevation {new.Elevation.min()} .. {new.Elevation.max()} ft')
print('steps where area falls: old', int((old['Area'].diff() < 0).sum()),
      '| new', int((new['Area'].diff() < 0).sum()))
d = new['Area'].diff()
print(f'new area change per 0.1 ft (6220.0+): min {d.iloc[2:].min():.1f}, max {d.iloc[2:].max():.1f} ac')

# Does the new area integrate back to the capacity table? (trapezoid from 6220.0)
integ = S[0] + np.r_[0, np.cumsum((area[1:] + area[:-1]) / 2 * 0.1)]
print(f'capacity rebuilt from new area vs table (0.1-ft rows): max |diff| {np.abs(integ - S).max():.0f} AF '
      f'(table rounding is +-5 AF; total storage ~1.2e8 AF)')

# new vs old area at the old curve's elevations
o = np.interp(old['Elevation'], new['Elevation'], new['Area'])
print(f'new - old at old elevations: max |diff| {np.abs(o - old["Area"]).max():.0f} ac, '
      f'mean {np.mean(o - old["Area"]):.1f} ac')
