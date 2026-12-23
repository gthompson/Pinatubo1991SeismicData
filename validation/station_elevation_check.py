"""Station elevations against modern terrain (GMT earth_relief 3-arcsec tile N15E120, SRTM-based, heights above EGM96).

Usage: python validation/station_elevation_check.py N15E120.earth_relief_03s_g.nc <network_history folder> [out.csv]

The folder is step 70's output: pinatubo_stations.csv (WGS84 positions, map elevations) and alternative_coordinates.csv. For each station and
each alternative with an elevation, the output gives the terrain height at the position and its range within 100 and
250 m. Alternatives are on the Luzon 1911 datum and are shifted like their station. The terrain was surveyed in 2000,
after the eruption, so differences of a few tens of metres near the volcano mean little.
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

tile, folder = sys.argv[1], Path(sys.argv[2])
out = Path(sys.argv[3]) if len(sys.argv) > 3 else Path(__file__).with_suffix('.csv')
g = xr.open_dataset(tile)
g = g[list(g.data_vars)[0]].load().transpose('lat', 'lon')
LAT, LON = np.meshgrid(g.lat, g.lon, indexing='ij')


def row(code, source, lat, lon, elev):
    d = 111.2e3 * np.hypot(LAT - lat, (LON - lon) * np.cos(np.radians(lat)))
    at = float(g.interp(lat=lat, lon=lon))
    near, wide = g.values[d <= 100], g.values[d <= 250]
    return dict(station=code, source=source, latitude=round(lat, 6), longitude=round(lon, 6), elevation_m=elev,
                terrain_m=round(at), elevation_minus_terrain_m=round(elev - at),
                terrain_100m_min=round(float(near.min())), terrain_100m_max=round(float(near.max())),
                terrain_250m_min=round(float(wide.min())), terrain_250m_max=round(float(wide.max())))


rows = []
other = pd.read_csv(folder / 'alternative_coordinates.csv')
for s in pd.read_csv(folder / 'pinatubo_stations.csv').to_dict('records'):
    if pd.notna(s['elevation_m']):
        rows.append(row(s['code'], 'used', s['latitude'], s['longitude'], s['elevation_m']))
    for a in other[(other.station == s['code']) & other.elevation_m.notna()].to_dict('records'):
        rows.append(row(s['code'], a['source'], a['latitude'] + s['latitude'] - s['map_latitude'],
                        a['longitude'] + s['longitude'] - s['map_longitude'], a['elevation_m']))
frame = pd.DataFrame(rows)
frame.to_csv(out, index=False)
print(frame.to_string(index=False))
