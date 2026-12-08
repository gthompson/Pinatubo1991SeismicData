"""Recheck the step-72 anchor records (8 Dec 2026).

For each record in clock_anchor_check/analyst_review.csv: TauP iasp91 phase times relative to the
record start, any other catalogue event whose first P falls within -200..+150 s of the start, an
automatic onset (STA/LTA, 1 s / 8 s, threshold 3, on the mean normalized envelope of the 0.5-3 Hz
vertical channels), and a plot. Read-only; writes to <output_root>/clock_anchor_check/recheck.

Usage: python validation/anchor_recheck.py [output_root]
"""
import pandas as pd, numpy as np, json, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
from obspy import read, UTCDateTime
from obspy.taup import TauPyModel
from obspy.geodetics import gps2dist_azimuth, kilometers2degrees
from obspy.signal.trigger import classic_sta_lta
import sys, os
U = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser('~/work/Pinatubo1991Processing/utc')
OUT = f'{U}/clock_anchor_check/recheck'; os.makedirs(OUT, exist_ok=True)
A=pd.read_csv(f'{U}/clock_anchor_check/analyst_review.csv')
W=pd.read_csv(f'{U}/pipeline_tmp/10_waveform_index.csv')
W['rec']=W.dmx_file.astype(str).str.extract(r'([0-9A-Z]{8})\.(?:DMX|dmx)$',expand=False).fillna(W.event_id.astype(str))
C=pd.read_csv(f'{U}/clock_anchor_check/catalogue_merged.csv'); C['t']=pd.to_datetime(C.time,utc=True,format='mixed')
M=TauPyModel('iasp91'); REF=(15.13,120.35)
def arrivals(lat,lon,dep,ot):
    dkm=gps2dist_azimuth(REF[0],REF[1],lat,lon)[0]/1000; deg=kilometers2degrees(dkm)
    out={}
    for a in M.get_travel_times(max(dep,0),deg,phase_list=['P','p','Pn','Pg','pP','sP','PcP','PKP','PKIKP','Pdiff','S','Sn','Sg']):
        out.setdefault(a.name, UTCDateTime(pd.Timestamp(ot).tz_convert(None).isoformat())+a.time)
    return out
rows=[]
for _,r in A.iterrows():
    w=W[W.rec==r.record]
    if w.empty: print('no file',r.record); continue
    w=w.iloc[0]; st=read(w.wav_file); st.detrend('demean'); st.taper(0.05)
    st=st.select(component='Z') or st
    st.filter('bandpass',freqmin=0.5,freqmax=3.0,corners=2)
    t0=min(tr.stats.starttime for tr in st)
    arr=arrivals(r.lat,r.lon,r.depth_km,r.origin)
    first=min(v for k,v in arr.items() if k[0] in 'Pp' and k not in ('pP','PcP'))
    # competing catalogue events: predicted first P within [-200, +100] s of record start
    comp=[]
    for c in C.itertuples():
        if abs((c.t - pd.Timestamp(str(t0))).total_seconds())>3600: continue
        a=arrivals(c.lat,c.lon,c.depth_km,c.t); fp=min(v for k,v in a.items() if k[0] in 'Pp' and k not in ('pP','PcP'))
        rel=fp-t0
        if -200<rel<150: comp.append((c.event_id[-30:],round(c.mag,1),int(c.dist_km),round(rel,1)))
    # automatic onset: STA/LTA on the stack of normalized envelopes
    fs=st[0].stats.sampling_rate; n=min(len(tr) for tr in st)
    env=np.mean([np.abs(tr.data[:n])/ (np.std(tr.data[:int(5*fs)])+1e-9) for tr in st],axis=0)
    cft=classic_sta_lta(env,int(1*fs),int(8*fs)); on=np.argmax(cft>3.0) if (cft>3.0).any() else None
    auto=(on/fs) if on else None
    pred={k:round(v-t0,1) for k,v in sorted(arr.items(),key=lambda kv:kv[1])}
    analyst_onset_rel = (pd.Timestamp(r.p_arrival).value/1e9 - t0.timestamp + r.onset_after_predicted_p_s) if np.isfinite(r.onset_after_predicted_p_s) else None
    rows.append(dict(record=r.record,verdict=r.verdict,analyst_offset=r.onset_after_predicted_p_s,ref=r.reference_phase,
        predicted_rel_start=pred, auto_onset_s=None if auto is None else round(auto,1), competing=comp))
    fig,ax=plt.subplots(len(st),1,figsize=(11,1.0*len(st)+1),sharex=True,squeeze=False); ax=ax[:,0]
    for i,tr in enumerate(st):
        t=tr.times()+ (tr.stats.starttime-t0)
        ax[i].plot(t,tr.data/np.max(np.abs(tr.data)),'k',lw=.5); ax[i].set_yticks([]); ax[i].set_ylabel(tr.stats.station,rotation=0,fontsize=7,labelpad=15)
        for k,v in pred.items():
            if -5<v<80: ax[i].axvline(v,color='r' if k[0] in 'Pp' else 'b',lw=.6); 
        if auto: ax[i].axvline(auto,color='g',lw=1)
    for k,v in pred.items():
        if -5<v<80: ax[0].text(v,1.05,k,color='r' if k[0] in 'Pp' else 'b',fontsize=7,transform=ax[0].get_xaxis_transform())
    ax[-1].set_xlabel(f'seconds after record start {t0} (UTC)  green: automatic onset')
    fig.suptitle(f'{r.record} {r.verdict}: M{r.mag} {int(r.dist_km)} km depth {r.depth_km:.0f} km; analyst {r.onset_after_predicted_p_s} s from {r.reference_phase}',fontsize=9)
    fig.savefig(f'{OUT}/{r.record}.png',dpi=110,bbox_inches='tight'); plt.close(fig)
for x in rows: print(json.dumps(x,default=str))
pd.DataFrame(rows).to_csv(f'{OUT}/anchor_recheck.csv', index=False)
