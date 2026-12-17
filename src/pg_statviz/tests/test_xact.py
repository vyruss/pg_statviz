import numpy
from datetime import datetime, timedelta
from pg_statviz.modules import xact
from pg_statviz.tests.util import ai_frames

nan = numpy.nan
t0 = datetime(2026, 1, 1, 12, 0)
second_stats_reset = t0 + timedelta(seconds=150)

# A minute apart, with a stats reset before the third snapshot
rows = [{'xact_commit': c, 'xact_rollback': r, 'stats_reset': reset,
         'snapshot_tstamp': t0 + timedelta(minutes=m)}
        for m, c, r, reset in ((0, 100, 1, t0), (1, 160, 4, t0),
                               (2, 10, 0, second_stats_reset),
                               (3, 40, 2, second_stats_reset))]


def test_xact_rates_are_per_minute_and_skip_resets(monkeypatch, tmp_path):
    rates = ai_frames(xact, {'db': rows}, monkeypatch,
                      tmp_path)['Transaction Rate']
    numpy.testing.assert_equal(rates['committed'].to_numpy(),
                               [nan, 60, nan, 30])
    numpy.testing.assert_equal(rates['rolledback'].to_numpy(),
                               [nan, 3, nan, 2])
