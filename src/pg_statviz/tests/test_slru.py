import numpy
import time
from datetime import datetime, timedelta
from matplotlib import pyplot
from matplotlib.colors import to_hex
from pg_statviz.modules import slru
from pg_statviz.modules.slru import (build_slru_dataframe, calc_counters,
                                     calc_hit_ratios)
from pg_statviz.tests.util import FakeConn

t0 = datetime(2026, 1, 1)
tstamps = [t0 + timedelta(minutes=m) for m in (0, 15)]


def entry(name, blks_hit, blks_read):
    return {'name': name, 'blks_zeroed': 0, 'blks_hit': blks_hit,
            'blks_read': blks_read, 'blks_written': 0, 'blks_exists': 0,
            'flushes': 0, 'truncates': 0}


def test_calc_counters_has_a_value_per_snapshot_for_each_slru():
    # An SLRU whose counters are all zero is not stored, and a snapshot in
    # which every SLRU's are is NULL
    stats = [[entry('Xact', 1, 0)], None,
             [entry('Subtrans', 0, 4), entry('Xact', 3, 0)]]
    assert calc_counters(stats, 'blks_hit') == {'Xact': [1, 0, 3],
                                                'Subtrans': [0, 0, 0]}


def test_calc_counters_takes_linear_time_in_the_snapshots():
    stats = [[entry(f'SLRU{n}', i, 0) for n in range(8)]
             for i in range(20000)]
    start = time.perf_counter()
    calc_counters(stats, 'blks_hit')
    assert time.perf_counter() - start < 1


def test_calc_hit_ratios_needs_enough_hits_and_reads_for_a_ratio():
    # Xact has too few accesses in the first snapshot, Subtrans is read but
    # never hit and not accessed at all in the first snapshot, and MultiXact
    # is only accessed a handful of times
    hits = {'Xact': [90, 1900], 'Subtrans': [0, 0], 'MultiXact': [0, 0]}
    reads = {'Xact': [10, 100], 'Subtrans': [0, 1000], 'MultiXact': [0, 4]}
    numpy.testing.assert_equal(calc_hit_ratios(hits, reads),
                               {'Xact': [numpy.nan, 95.0],
                                'Subtrans': [numpy.nan, 0.0]})


def test_build_slru_dataframe_has_hit_ratio_and_read_columns():
    df = build_slru_dataframe({'Xact': [90.0, 100.0], 'Subtrans': [0, 0]},
                              {'Xact': [10, 0], 'Subtrans': [0, 4]}, tstamps)
    assert list(df.columns) == ['Xact_hit_ratio', 'Xact_blks_read',
                                'Subtrans_hit_ratio', 'Subtrans_blks_read']
    assert list(df['Subtrans_hit_ratio']) == [0, 0]


def charted(rows, monkeypatch, tmp_path,
            get=lambda line: list(line.get_ydata())):
    """Run the slru module and return the lines on each panel of its chart,
    by label: their values, or what get returns for each line."""
    panels = []

    def close(figs):
        for axes in pyplot.gcf().axes:
            panels.append({line.get_label(): get(line)
                           for line in axes.get_lines()})
    monkeypatch.setattr(slru, 'mpclose', close)
    slru.slru(conn=FakeConn({'slru': rows, 'conf': [{'conf': {}}]}),
              info={'hostname': 'testhost'}, outputdir=str(tmp_path))
    return panels


def test_slru_charts_the_hit_ratio_of_an_slru_read_but_never_hit(monkeypatch,
                                                                 tmp_path):
    # SLRUs whose counters are all zero are not stored
    rows = [{'slru_stats': [entry('Xact', 900, 100)],
             'snapshot_tstamp': tstamps[0]},
            {'slru_stats': [entry('Xact', 1000, 0),
                            entry('Subtrans', 0, 1000)],
             'snapshot_tstamp': tstamps[1]}]
    hit_ratios = charted(rows, monkeypatch, tmp_path)[0]
    assert list(hit_ratios) == ['Xact', 'Subtrans']


def test_slru_charts_no_hit_ratio_where_an_slru_was_neither_hit_nor_read(
        monkeypatch, tmp_path):
    # Subtrans has no hits or reads in the first snapshot, so is not stored
    rows = [{'slru_stats': [entry('Xact', 900, 100)],
             'snapshot_tstamp': tstamps[0]},
            {'slru_stats': [entry('Xact', 1000, 0),
                            entry('Subtrans', 1000, 0)],
             'snapshot_tstamp': tstamps[1]}]
    hit_ratios = charted(rows, monkeypatch, tmp_path)[0]
    numpy.testing.assert_equal(hit_ratios['Subtrans'], [numpy.nan, 100.0])


def test_slru_charts_no_hit_ratio_from_a_handful_of_accesses(monkeypatch,
                                                             tmp_path):
    rows = [{'slru_stats': [entry('Xact', 900, 100),
                            entry('MultiXactOffset', 0, 4)],
             'snapshot_tstamp': t} for t in tstamps]
    hit_ratios, reads = charted(rows, monkeypatch, tmp_path)
    assert list(hit_ratios) == ['Xact']
    assert list(reads) == ['Xact', 'MultiXactOffset']


def test_slru_charts_each_slru_in_the_same_colour_on_both_panels(
        monkeypatch, tmp_path):
    # Xact is hit but never read, so is only on the hit ratio panel
    rows = [{'slru_stats': [entry('Xact', 1000, 0),
                            entry('Subtrans', 900, 100)],
             'snapshot_tstamp': t} for t in tstamps]
    hit_ratios, reads = charted(rows, monkeypatch, tmp_path,
                                lambda line: to_hex(line.get_color()))
    assert hit_ratios['Subtrans'] == reads['Subtrans']


def test_slru_downsampling_averages_cumulative_reads(monkeypatch, tmp_path):
    # 201 snapshots a minute apart go into two-minute buckets, and the read
    # counter reaches 200, so no bucket can be above 200
    rows = [{'slru_stats': [entry('Xact', 0, m)],
             'snapshot_tstamp': t0 + timedelta(minutes=m)}
            for m in range(201)]
    reads = charted(rows, monkeypatch, tmp_path)[1]['Xact']
    assert max(reads) == 200
