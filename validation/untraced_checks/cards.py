"""Check for the untraced-numbers review (validation/UNTRACED_NUMBERS_2026-12-10.md), run on the
release build on 11 December 2026. Set PINATUBO_V2 to the folder holding build/ and LEGACY/."""
import os
V2 = os.environ['PINATUBO_V2']
import pandas as pd
T=V2+'/build/utc/pipeline_tmp'
def f(s):
    try: return float(s)
    except: return None
tot={}
for fn in ['20_individual_pick_index.csv','21_monthly_pick_index.csv']:
    d=pd.read_csv(T+'/'+fn,low_memory=False).drop_duplicates(['pha_file','raw_lineno'])
    L=d.raw_line.astype(str)
    mi=L.str[17:19].map(f); ps=L.str[19:24].map(f); ss=L.str[31:36].map(f)
    roll_min=(mi==60); roll_p=(ps>=60); s60=(ss>=60)
    print(fn,'lines',len(d),'minute60',roll_min.sum(),'Psec>=60',roll_p.sum(),'either',(roll_min|roll_p).sum(),'Ssec>=60',s60.sum(),'any rollover',(roll_min|roll_p|s60).sum())
