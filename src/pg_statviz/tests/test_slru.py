from datetime import datetime, timedelta
from matplotlib import pyplot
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


def test_calc_hit_ratios_keeps_every_slru_that_was_hit_or_read():
    # Subtrans is read but never hit, MultiXact is neither
    hits = {'Xact': [90, 100], 'Subtrans': [0, 0], 'MultiXact': [0, 0]}
    reads = {'Xact': [10, 0], 'Subtrans': [0, 4], 'MultiXact': [0, 0]}
    assert calc_hit_ratios(hits, reads) == {'Xact': [90.0, 100.0],
                                            'Subtrans': [0, 0]}


def test_build_slru_dataframe_has_hit_ratio_and_read_columns():
    df = build_slru_dataframe({'Xact': [90.0, 100.0], 'Subtrans': [0, 0]},
                              {'Xact': [10, 0], 'Subtrans': [0, 4]}, tstamps)
    assert list(df.columns) == ['Xact_hit_ratio', 'Xact_blks_read',
                                'Subtrans_hit_ratio', 'Subtrans_blks_read']
    assert list(df['Subtrans_hit_ratio']) == [0, 0]


def charted(rows, monkeypatch, tmp_path):
    """Run the slru module and return the lines on each panel of its chart,
    by label."""
    panels = []

    def close(figs):
        for axes in pyplot.gcf().axes:
            panels.append({line.get_label(): list(line.get_ydata())
                           for line in axes.get_lines()})
    monkeypatch.setattr(slru, 'mpclose', close)
    slru.slru(conn=FakeConn({'slru': rows, 'conf': [{'conf': {}}]}),
              info={'hostname': 'testhost'}, outputdir=str(tmp_path))
    return panels


def test_slru_charts_the_hit_ratio_of_an_slru_read_but_never_hit(monkeypatch,
                                                                 tmp_path):
    # SLRUs whose counters are all zero are not stored
    rows = [{'slru_stats': [entry('Xact', 90, 10)],
             'snapshot_tstamp': tstamps[0]},
            {'slru_stats': [entry('Xact', 100, 0), entry('Subtrans', 0, 4)],
             'snapshot_tstamp': tstamps[1]}]
    hit_ratios = charted(rows, monkeypatch, tmp_path)[0]
    assert list(hit_ratios) == ['Xact', 'Subtrans']


def test_slru_downsampling_averages_cumulative_reads(monkeypatch, tmp_path):
    # 201 snapshots a minute apart go into two-minute buckets, and the read
    # counter reaches 200, so no bucket can be above 200
    rows = [{'slru_stats': [entry('Xact', 0, m)],
             'snapshot_tstamp': t0 + timedelta(minutes=m)}
            for m in range(201)]
    reads = charted(rows, monkeypatch, tmp_path)[1]['Xact']
    assert max(reads) == 200
