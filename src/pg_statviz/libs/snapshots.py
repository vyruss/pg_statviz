"""
pg_statviz - stats visualization and time series analysis
"""

__author__ = "Jimmy Angelakos"
__copyright__ = "Copyright (c) 2026 Jimmy Angelakos"
__license__ = "PostgreSQL License"

import numpy
from dateutil.parser import isoparse


# Snapshot time range to analyze: the --daterange arguments in order, or every
# snapshot without them
def daterange(args):
    if not args:
        return ['-infinity', 'now()']
    return sorted(isoparse(d) for d in args)


# Seconds between consecutive snapshots, NaN for the first snapshot and for
# the first one after a stats reset, when the counters start again from zero
def intervals(data):
    seconds = [numpy.nan]
    for prev, cur in zip(data, data[1:]):
        if cur['stats_reset'] == prev['stats_reset']:
            seconds.append((cur['snapshot_tstamp']
                            - prev['snapshot_tstamp']).total_seconds())
        else:
            seconds.append(numpy.nan)
    return seconds


# Increase per second of a cumulative counter, one value per snapshot, NaN
# where intervals is
def rates(data, values):
    seconds = intervals(data)
    return [numpy.nan] + [(values[i] - values[i - 1]) / seconds[i]
                          for i in range(1, len(data))]
