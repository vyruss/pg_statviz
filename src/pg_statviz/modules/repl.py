"""
pg_statviz - stats visualization and time series analysis
"""

__author__ = "Jimmy Angelakos"
__copyright__ = "Copyright (c) 2026 Jimmy Angelakos"
__license__ = "PostgreSQL License"

import argparse
import getpass
import logging
import numpy
from argh.decorators import arg
from collections import Counter
from matplotlib.pyplot import close as mpclose
from pandas import DataFrame
from pg_statviz.libs import plot, snapshots
from pg_statviz.libs.ai import (AI_HELP, AI_PROVIDERS,
                                DEFAULT_AI_PROVIDER,
                                run_chart_analysis)
from pg_statviz.libs.dbconn import dbconn
from pg_statviz.libs.html_report import finalize_module_report, output_prefix
from pg_statviz.libs.info import getinfo, get_settings


@arg('-d', '--dbname', help="database name to analyze")
@arg('-h', '--host', metavar="HOSTNAME",
     help="database server host or socket directory")
@arg('-p', '--port', help="database server port")
@arg('-U', '--username', help="database user name")
@arg('-W', '--password', action='store_true',
     help="force password prompt (should happen automatically)")
@arg('-D', '--daterange', nargs=2, metavar=('FROM', 'TO'), type=str,
     help="date range to be analyzed in ISO 8601 format e.g. 2026-01-01T00:00"
          + " 2026-01-01T23:59")
@arg('-O', '--outputdir', help="output directory")
@arg('--ai', nargs='?', const=DEFAULT_AI_PROVIDER, default=None,
     choices=AI_PROVIDERS, metavar='PROVIDER',
     help=AI_HELP)
@arg('--info', help=argparse.SUPPRESS)
@arg('--conn', help=argparse.SUPPRESS)
def repl(*, dbname=getpass.getuser(), host="/var/run/postgresql", port="5432",
         username=getpass.getuser(), password=None, daterange=[],
         outputdir=None, ai=None, info=None, conn=None):
    "run replication analysis module"

    logging.basicConfig()
    _logger = logging.getLogger(__name__)
    _logger.setLevel(logging.INFO)

    if not conn:
        conn_details = {'dbname': dbname, 'user': username,
                        'password': getpass.getpass("Password: ") if password
                        else password, 'host': host, 'port': port}
        conn = dbconn(**conn_details)
    if not info:
        info = getinfo(conn)

    _logger.info("Running replication analysis")

    daterange = snapshots.daterange(daterange)

    # Retrieve the snapshots from DB
    cur = conn.cursor()
    cur.execute("""SELECT standby_lag, slot_stats, snapshot_tstamp
                   FROM pgstatviz.repl
                   WHERE snapshot_tstamp BETWEEN %s AND %s
                   ORDER BY snapshot_tstamp""",
                (daterange[0], daterange[1]))
    data = cur.fetchall()
    if not data:
        _logger.warning("No replication stats found, skipping")
        return

    tstamps = [t['snapshot_tstamp'] for t in data]
    standby_lag = [s['standby_lag'] for s in data]
    slot_stats = [s['slot_stats'] for s in data]
    settings = get_settings(conn, ['max_wal_senders', 'max_replication_slots',
                                   'max_wal_size', 'max_slot_wal_keep_size',
                                   'wal_keep_size',
                                   'idle_replication_slot_timeout'])

    lags = calc_series(standby_lag, 'application_name', 'lag_bytes')
    for sb, values in lags.items():
        if numpy.isnan(values).any():
            _logger.warning(f"Standbys named {sb} cannot be told apart, so "
                            "their lag has gaps: give each standby its own "
                            "application_name")

    # Leave out standbys that never lag and slots that never retain WAL
    lags = {sb: values for sb, values in lags.items()
            if numpy.nan_to_num(values).any()}
    retention = calc_series(slot_stats, 'slot_name', 'wal_bytes')
    retention = {slot: values for slot, values in retention.items()
                 if any(values)}

    # Build flattened DataFrame for AI analysis
    repl_df = build_repl_dataframe(lags, retention, tstamps)

    report_sections = []

    # Plot standby lag and slot WAL retention
    plt, fig, splt1, splt2 = plot.setupdouble()
    plt.suptitle(f"pg_statviz · {info['hostname']}:{port}",
                 fontweight='semibold')

    # Plot Standby lag
    splt1.set_title("Standby replication lag")
    plot_repl(splt1, lags, tstamps)
    splt1.set_xlabel("Timestamp", fontweight='semibold')
    splt1.set_ylabel("Lag (bytes)", fontweight='semibold')
    splt1.set_ylim(bottom=0)
    splt1.legend()

    # Plot Slot WAL accumulation
    splt2.set_title("Replication slot WAL retention")
    plot_repl(splt2, retention, tstamps)
    splt2.set_xlabel("Timestamp", fontweight='semibold')
    splt2.set_ylabel("WAL retention (bytes)", fontweight='semibold')
    splt2.set_ylim(bottom=0)
    splt2.legend()

    plt.gcf().autofmt_xdate()
    fig.tight_layout()
    outfile = f"{output_prefix(outputdir, info, port)}repl.png"
    _logger.info(f"Saving {outfile}")
    plt.savefig(outfile)
    if ai and not repl_df.empty:
        run_chart_analysis(
            report_sections, ai, repl_df, "Replication",
            metric_description="Replication lag and slot WAL retention "
                               "in bytes (point-in-time). Growing lag "
                               "means standby can't keep up. High "
                               "slot WAL retention risks WAL "
                               "wraparound if consumer is down. Warn "
                               "only if lag sustained >1 GB or slot "
                               "WAL >10 GB. Default to [HEALTHY].",
            outfile=outfile,
            info=info,
            settings=settings,
        )

    finalize_module_report(outputdir, info, port, 'repl',
                           report_sections)
    mpclose('all')


# A value per snapshot for each standby or slot, in the order they first
# appear, 0 where one is missing or its field is NULL. Standbys that share an
# application_name are labelled with their address, and are NaN where they
# cannot be told apart: snapshots taken by pg_statviz before 1.3 have no
# addresses.
def calc_series(stats, name, field):
    shared = {n for entries in stats
              for n, count in Counter(e[name] for e in entries or []).items()
              if count > 1}
    values = {}
    for i, entries in enumerate(stats):
        seen = set()
        for entry in entries or []:
            label = entry[name]
            if label in shared and entry.get('client_addr'):
                label = f"{label} ({entry['client_addr']})"
            if label not in values:
                values[label] = [0] * len(stats)
            values[label][i] = (numpy.nan if label in seen
                                else entry[field] or 0)
            seen.add(label)
    return values


# Plot each standby or slot, taking the highest value in each bucket when
# there are too many snapshots
def plot_repl(splt, series, tstamps):
    frame = DataFrame(data=series, index=tstamps, copy=False)
    if len(tstamps) > plot.MAX_POINTS:
        q = str(round((tstamps[-1] - tstamps[0]).total_seconds()
                      / plot.MAX_POINTS, 2))
        frame = frame.resample(q + "s").max()
    for name in frame.columns:
        splt.plot(frame.index, frame[name], label=name)


# Build a flattened DataFrame of standby lag and slot WAL retention for AI
# analysis
def build_repl_dataframe(lags, retention, tstamps):
    data = {}
    for sb in lags:
        data[f"{sb}_lag_bytes"] = lags[sb]
    for slot in retention:
        data[f"{slot}_wal_bytes"] = retention[slot]
    return DataFrame(data=data, index=tstamps, copy=False)
