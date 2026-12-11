"""Check for the untraced-numbers review (validation/UNTRACED_NUMBERS_2026-12-10.md), run on the
release build on 11 December 2026. Set PINATUBO_V2 to the folder holding build/ and LEGACY/."""
import os
V2 = os.environ['PINATUBO_V2']
import pandas as pd, numpy as np
T=V2+'/build/utc/pipeline_tmp'
w=pd.read_csv(T+'/10_waveform_index.csv',low_memory=False)
f=lambda s: pd.to_datetime(s,format='ISO8601',utc=True).dt.tz_localize(None)
rs=f(w.raw_starttime); dur=f(w.endtime)-f(w.starttime)
o=np.argsort(rs.values); s=rs.values[o]; e=(rs+dur).values[o]; emax=np.maximum.accumulate(e)
def inside(t):
    t=t.values; i=np.searchsorted(s,t,side='right')-1
    return (i>=0)&(t<=emax[np.clip(i,0,None)])
for name,fn,cut in [('single-event','20_individual_pick_index.csv',None),('monthly to 10 Jun','21_monthly_pick_index.csv','1991-06-11')]:
    p=pd.read_csv(T+'/'+fn,low_memory=False); rp=f(p.raw_pick_time.str.rstrip('Z'))
    if cut: m=rp<pd.Timestamp(cut); p,rp=p[m],rp[m]
    ins=inside(rp); print(name,len(p),'inside',ins.sum(),f'{100*ins.mean():.2f}%','raw range',rp.min(),rp.max(),'regimes',p.clock_regime.value_counts().to_dict())
