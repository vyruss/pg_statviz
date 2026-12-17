import logging
import numpy
import time
from datetime import datetime, timedelta
from matplotlib import pyplot
from pg_statviz.modules import repl
from pg_statviz.modules.repl import build_repl_dataframe, calc_series
from pg_statviz.tests.util import ai_frames

nan = numpy.nan
t0 = datetime(2026, 1, 1)
tstamps = [t0 + timedelta(minutes=m) for m in (0, 15)]


def standby(name, lag_bytes, client_addr=None):
    """A standby as snapshot_repl records it. Snapshots taken by pg_statviz
    before 1.3 have no client_addr."""
    entry = {'application_name': name, 'lag_bytes': lag_bytes}
    if client_addr:
        entry['client_addr'] = client_addr
    return entry


def run_repl(rows, monkeypatch, tmp_path):
    """Run the repl module and return the lines on each panel of its chart,
    by label, and the frame it hands to the AI analysis."""
    panels = []

    def close(figs):
        for axes in pyplot.gcf().axes:
            panels.append({line.get_label(): list(line.get_ydata())
                           for line in axes.get_lines()})
    monkeypatch.setattr(repl, 'mpclose', close)
    frames = ai_frames(repl, {'repl': rows}, monkeypatch, tmp_path)
    return panels, frames['Replication']


def test_calc_series_tells_standbys_sharing_a_name_apart_by_address():
    # standby3 reports no lag, the walreceiver at 192.0.2.2 only connects for
    # the last snapshot, and no standby is connected for the second
    stats = [[standby('walreceiver', 100, '192.0.2.1'),
              standby('standby3', None, '192.0.2.3')],
             None,
             [standby('walreceiver', 300, '192.0.2.1'),
              standby('walreceiver', 5000, '192.0.2.2')]]
    assert calc_series(stats, 'application_name', 'lag_bytes') == {
        'walreceiver (192.0.2.1)': [100, 0, 300],
        'standby3': [0, 0, 0],
        'walreceiver (192.0.2.2)': [0, 0, 5000]}


def test_calc_series_is_nan_where_standbys_sharing_a_name_have_no_address():
    stats = [[standby('walreceiver', 100)],
             [standby('walreceiver', 200), standby('walreceiver', 5000)],
             [standby('walreceiver', 300)]]
    numpy.testing.assert_equal(
        calc_series(stats, 'application_name', 'lag_bytes'),
        {'walreceiver': [100, nan, 300]})


def test_calc_series_takes_linear_time_in_the_snapshots():
    stats = [[standby(f'standby{n}', i) for n in range(8)]
             for i in range(20000)]
    start = time.perf_counter()
    calc_series(stats, 'application_name', 'lag_bytes')
    assert time.perf_counter() - start < 1


def test_build_repl_dataframe_has_a_column_per_standby_and_slot():
    df = build_repl_dataframe({'standby1': [0, 4096]},
                              {'slot1': [8192, 16384]}, tstamps)
    assert list(df.columns) == ['standby1_lag_bytes', 'slot1_wal_bytes']
    assert list(df['standby1_lag_bytes']) == [0, 4096]
    assert list(df['slot1_wal_bytes']) == [8192, 16384]


def test_repl_charts_and_analyses_standbys_and_slots_with_data(monkeypatch,
                                                               tmp_path):
    # standby2 never lags and slot2 never retains WAL, so both are left out
    rows = [{'standby_lag': [standby('standby1', lag),
                             standby('standby2', None)],
             'slot_stats': [{'slot_name': 'slot1', 'wal_bytes': wal},
                            {'slot_name': 'slot2', 'wal_bytes': 0}],
             'snapshot_tstamp': t}
            for lag, wal, t in zip((0, 4096), (8192, 16384), tstamps)]
    panels, frame = run_repl(rows, monkeypatch, tmp_path)
    assert [list(panel) for panel in panels] == [['standby1'], ['slot1']]
    assert list(frame.columns) == ['standby1_lag_bytes', 'slot1_wal_bytes']


def test_repl_charts_shared_names_by_address_and_warns_where_it_cannot(
        monkeypatch, tmp_path, caplog):
    # The first two snapshots have no addresses, as pg_statviz before 1.3
    # took them
    lags = [[standby('walreceiver', 100)],
            [standby('walreceiver', 200), standby('walreceiver', 5000)],
            [standby('walreceiver', 300, '192.0.2.1'),
             standby('walreceiver', 6000, '192.0.2.2')]]
    rows = [{'standby_lag': lag, 'slot_stats': None,
             'snapshot_tstamp': t0 + timedelta(minutes=15 * i)}
            for i, lag in enumerate(lags)]
    panels, frame = run_repl(rows, monkeypatch, tmp_path)
    numpy.testing.assert_equal(panels[0], {
        'walreceiver': [100, nan, 0],
        'walreceiver (192.0.2.1)': [0, 0, 300],
        'walreceiver (192.0.2.2)': [0, 0, 6000]})
    assert list(frame.columns) == ['walreceiver_lag_bytes',
                                   'walreceiver (192.0.2.1)_lag_bytes',
                                   'walreceiver (192.0.2.2)_lag_bytes']
    assert any('walreceiver' in r.getMessage() for r in caplog.records
               if r.levelno == logging.WARNING)
