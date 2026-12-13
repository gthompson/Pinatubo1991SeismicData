"""Station installation times shared by the network history (step 70) and the BOB products (step 61).

The dates are the documented installations of the pre-eruption stations (Lockhart Appendix 1 and the
chronology), in Philippine local time (UTC+8) as the field notes give them; a date-only value is local
midnight. Step 70 checks that its documentary epochs start on these dates. Stations installed after the
eruption (CRW, DON, FNG, PI2, QAD) have no documented installation: their first waveform header is not
an installation date, so they have no entry.
"""
from pathlib import Path

import pandas as pd

PHT_OFFSET = pd.Timedelta(hours=8)

DOCUMENTED_INSTALLATION_PHT = {
    'LIL': '1991-04-25',
    'PIE': '1991-04-30',
    'UBO': '1991-05-01',
    'CAB': '1991-05-01',
    'PPO': '1991-05-03',
    'BUR': '1991-05-05',
    'BUG': '1991-05-11',
    'GRN': '1991-05-14',
}


def installation_times_utc(waveform_index=None):
    """UTC time from which each documented station can have recorded data.

    The documented installation converted to UTC, moved earlier to the first archived waveform that
    includes the station when one precedes it (as step 70 does: the records decide; UBO recorded from
    30 April 12:10 UTC, before its documented installation on 1 May local).
    waveform_index: optional path to step 10's 10_waveform_index.csv.
    """
    times = {sta: pd.Timestamp(day) - PHT_OFFSET for sta, day in DOCUMENTED_INSTALLATION_PHT.items()}
    if waveform_index is not None and Path(waveform_index).is_file():
        index = pd.read_csv(waveform_index, usecols=['starttime', 'stations', 'status'])
        index = index[index.status.eq('written')]
        start = pd.to_datetime(index.starttime, errors='coerce')
        for sta in times:
            has = index.stations.fillna('').str.split(',').apply(lambda names: sta in names)
            first = start[has].min()
            if pd.notna(first) and first < times[sta]:
                times[sta] = first
    return times
