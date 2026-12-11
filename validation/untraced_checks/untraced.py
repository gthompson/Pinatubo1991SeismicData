"""Check for the untraced-numbers review (validation/UNTRACED_NUMBERS_2026-12-10.md), run on the
release build on 11 December 2026. Set PINATUBO_V2 to the folder holding build/ and LEGACY/."""
import os
V2 = os.environ['PINATUBO_V2']
import pandas as pd, numpy as np, glob
U=V2+'/build/utc'; T=U+'/pipeline_tmp'; L=V2+'/LEGACY'
def km(lat,lon,la0=15.13,lo0=120.35):
    R=6371; p=np.radians; a=np.sin(p(lat-la0)/2)**2+np.cos(p(la0))*np.cos(p(lat))*np.sin(p(lon-lo0)/2)**2; return 2*R*np.arcsin(np.sqrt(a))
from obspy import read_inventory
inv=read_inventory(U+'/FAIR/metadata/network_history/pinatubo_provisional.xml')
rows=[(s.code,s.latitude,s.longitude,str(s.start_date)[:10],str(s.end_date)[:10]) for n in inv for s in n]
st=pd.DataFrame(rows,columns=['sta','lat','lon','start','end']); st['km']=km(st.lat,st.lon).round(1); print(st.sort_values('start').to_string())
w=pd.read_csv(T+'/10_waveform_index.csv',low_memory=False)
d=(pd.to_datetime(w.endtime,format='ISO8601')-pd.to_datetime(w.starttime,format='ISO8601')).dt.total_seconds()
print('record s: median',d.median(),'q25',d.quantile(.25),'q75',d.quantile(.75),'p95',d.quantile(.95),'p99',d.quantile(.99),'max',d.max(),'>120',(d>120).sum(),'>130',(d>130).sum())
tr=pd.read_csv(U+'/FAIR/BOB/tilt/tilt_records.csv',nrows=200000,low_memory=False); print('tilt cols',tr.columns.tolist()[:12])
tc=[c for c in tr.columns if 'time' in c.lower() and 'utc' in c.lower()] or [c for c in tr.columns if 'time' in c.lower()]
for s,g in tr.groupby(tr.columns[tr.columns.str.contains('series')][0]):
    t=pd.to_datetime(g[tc[0]],format='ISO8601',errors='coerce').sort_values().drop_duplicates(); print('tilt',s,'median spacing s',t.diff().dt.total_seconds().median()); break
a=open(L+'/EVENT_METADATA/HYPOCENTERS/Pinatubo_all.sum',errors='replace').read().splitlines(); m=open(L+'/EVENT_METADATA/HYPOCENTERS/MORIPRE.SUM',errors='replace').read().splitlines()
print('MORIPRE lines',len(m),'all lines',len(a),'identical prefix',m==a[:len(m)], 'nonblank',sum(1 for x in m if x.strip()))
o=pd.read_csv(T+'/43_hypo71_origin_index.csv',low_memory=False); print(o.columns.tolist()[:25])
