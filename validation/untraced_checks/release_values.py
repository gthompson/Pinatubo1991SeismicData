"""Check for the untraced-numbers review (validation/UNTRACED_NUMBERS_2026-12-10.md), run on the
release build on 11 December 2026. Set PINATUBO_V2 to the folder holding build/ and LEGACY/."""
import os
V2 = os.environ['PINATUBO_V2']
import pandas as pd, json, glob, os, re
U=V2+'/build/utc'; T=U+'/pipeline_tmp'
w=pd.read_csv(T+'/10_waveform_index.csv',low_memory=False)
print('waveform_index rows',len(w),'cols',list(w.columns)[:40])
for c in ['ntraces','traces_saved']:
    if c in w: print(c,'sum',w[c].sum())
if 'partial_recovery' in w: print('partial_recovery',w.partial_recovery.astype(str).str.lower().eq('true').sum())
print('start',w.filter(like='start').min().to_dict() if True else '')
fl=pd.read_csv(T+'/10_file_log.csv',low_memory=False); print('file_log',len(fl),fl.status.value_counts().to_dict())
for c in ['traces_flat','traces_irig','traces_no_samples','traces_saved']:
    if c in fl: print(c,fl[c].sum())
e=pd.read_csv(T+'/32_waveform_pick_event_index.csv',low_memory=False); print('32 rows',len(e), e.event_class.value_counts().to_dict() if 'event_class' in e else list(e.columns))
for f in ['20_individual_pick_parse_errors.log','21_monthly_pick_parse_errors.log']:
    print(f,'S-before-P',sum('earlier than P' in l for l in open(T+'/'+f)))
s=pd.read_csv(T+'/22_suppressed_picks.csv'); print('suppressed',len(s), s.iloc[:,:].filter(regex='reason|kind|type').apply(lambda c:c.value_counts().to_dict()).to_dict())
m=pd.read_csv(T+'/22_merged_pick_index.csv',low_memory=False); print('merged picks',len(m))
cov=pd.read_csv(U+'/FAIR/BOB/overview/coverage_by_data_type.csv'); print(cov.to_string()[:3000])
tot=0;n=0
for r,d,fs in os.walk(U+'/FAIR/SEISAN/WAV'):
    for f in fs:
        p=os.path.join(r,f); tot+=os.path.getsize(p); n+=1
print('WAV files',n,'bytes',tot)
for j in glob.glob(U+'/FAIR/SEISAN/WAV/**/*wfdisc_summary.json',recursive=True): print(j, open(j).read()[:400])
print(open(U+'/clock_evnt_trigger/73_summary.json').read()[:1500])
print(pd.read_csv(U+'/clock_evnt_trigger/73_weekly_lags.csv').to_string()[:3000])
l=pd.read_csv(U+'/FAIR/BOB/overview/ssam_rsam_lag_by_day.csv'); print(l.columns.tolist()); print(l.tail(25).to_string()[:3000])
