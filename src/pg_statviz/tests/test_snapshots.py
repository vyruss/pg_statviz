import numpy
from datetime import datetime, timedelta
from dateutil.parser import isoparse
from pg_statviz.libs import snapshots

nan = numpy.nan
t0 = datetime(2026, 1, 1, 12, 0)
second_stats_reset = t0 + timedelta(seconds=90)


def row(seconds, stats_reset):
    return {'snapshot_tstamp': t0 + timedelta(seconds=seconds),
            'stats_reset': stats_reset}


# A minute apart and then 30 seconds, with a stats reset before the third
data = [row(0, t0), row(60, t0), row(120, second_stats_reset),
        row(150, second_stats_reset)]


def test_daterange_is_every_snapshot_without_arguments():
    assert snapshots.daterange([]) == ['-infinity', 'now()']


def test_daterange_parses_iso_8601_in_either_order():
    start, end = isoparse('2026-01-01T00:00'), isoparse('2026-01-01T23:59')
    assert snapshots.daterange(['2026-01-01T00:00',
                                '2026-01-01T23:59']) == [start, end]
    assert snapshots.daterange(['2026-01-01T23:59',
                                '2026-01-01T00:00']) == [start, end]


def test_intervals_are_seconds_between_snapshots_except_across_resets():
    numpy.testing.assert_equal(snapshots.intervals(data), [nan, 60, nan, 30])


def test_rates_are_counter_increases_per_second():
    numpy.testing.assert_equal(snapshots.rates(data, [0, 120, 5, 35]),
                               [nan, 2, nan, 1])
