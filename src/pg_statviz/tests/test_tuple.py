import numpy
from datetime import datetime, timedelta
from pg_statviz.modules import tuple as tuple_module
from pg_statviz.tests.util import ai_frames

nan = numpy.nan
t0 = datetime(2026, 1, 1, 12, 0)
second_stats_reset = t0 + timedelta(seconds=150)
operations = ['returned', 'fetched', 'inserted', 'updated', 'deleted']


def row(minute, step, stats_reset):
    """A pgstatviz.db row where each operation's counter is its position in
    operations times step."""
    counts = {f'tup_{op}': (i + 1) * step for i, op in enumerate(operations)}
    return {**counts, 'stats_reset': stats_reset,
            'snapshot_tstamp': t0 + timedelta(minutes=minute)}


# A minute apart, with a stats reset before the third snapshot
rows = [row(0, 10, t0), row(1, 70, t0), row(2, 0, second_stats_reset),
        row(3, 30, second_stats_reset)]


def test_tuple_rates_are_per_minute_and_skip_resets(monkeypatch, tmp_path):
    rates = ai_frames(tuple_module, {'db': rows}, monkeypatch,
                      tmp_path)['Tuple Rate']
    assert list(rates.columns) == operations
    for i, op in enumerate(operations):
        numpy.testing.assert_equal(rates[op].to_numpy(),
                                   [nan, 60 * (i + 1), nan, 30 * (i + 1)])
