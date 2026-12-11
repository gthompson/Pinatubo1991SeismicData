"""Check for the untraced-numbers review (validation/UNTRACED_NUMBERS_2026-12-10.md), run on the
release build on 11 December 2026. Set PINATUBO_V2 to the folder holding build/ and LEGACY/."""
import os
V2 = os.environ['PINATUBO_V2']
import pandas as pd
w=pd.read_csv(V2+'/build/utc/pipeline_tmp/10_waveform_index.csv',low_memory=False)
w['name']=w.dmx_file.astype(str).str.split('/').str[-1].str.upper()
w['fdate']=pd.to_datetime('19'+w.name.str[:6],format='%Y%m%d',errors='coerce')
H=pd.to_datetime(w.raw_starttime,format='ISO8601')
print(w[['name','raw_starttime','dmx_localtime']].iloc[[0,1]].to_string())
post=w[w.dmx_localtime!=0] if 'dmx_localtime' in w else w
print('localtime values',w.dmx_localtime.value_counts().to_dict())
post=w[w.dmx_localtime==-25200].copy(); Hp=pd.to_datetime(post.raw_starttime,format='ISO8601')
off=pd.Series(7,index=post.index); off[Hp>=pd.Timestamp('1991-10-28')]=8
exp=(Hp-pd.to_timedelta(off,unit='h')).dt.normalize()
ok=exp==post.fdate
print('post-reset files',len(post),'match',ok.sum()); print(post.loc[~ok,['name','raw_starttime']].to_string())
# sensitivity: switch on 28 Oct defined via file date instead
