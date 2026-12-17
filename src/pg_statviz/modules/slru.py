"""
pg_statviz - stats visualization and time series analysis
"""

__author__ = "Jimmy Angelakos"
__copyright__ = "Copyright (c) 2026 Jimmy Angelakos"
__license__ = "PostgreSQL License"

import argparse
import getpass
import logging
import math
from argh.decorators import arg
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
def slru(*, dbname=getpass.getuser(), host="/var/run/postgresql", port="5432",
         username=getpass.getuser(), password=None, daterange=[],
         outputdir=None, ai=None, info=None, conn=None):
    "run SLRU analysis module"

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

    _logger.info("Running SLRU analysis")

    daterange = snapshots.daterange(daterange)

    # Retrieve the snapshots from DB
    cur = conn.cursor()
    cur.execute("""SELECT slru_stats, snapshot_tstamp
                   FROM pgstatviz.slru
                   WHERE snapshot_tstamp BETWEEN %s AND %s
                   ORDER BY snapshot_tstamp""",
                (daterange[0], daterange[1]))
    data = cur.fetchall()
    if not data:
        raise SystemExit("No pg_statviz snapshots found in this database")

    tstamps = [t['snapshot_tstamp'] for t in data]
    slru_stats = [s['slru_stats'] for s in data]
    settings = get_settings(conn, ['transaction_buffers',
                                   'subtransaction_buffers',
                                   'multixact_offset_buffers',
                                   'multixact_member_buffers',
                                   'commit_timestamp_buffers',
                                   'notify_buffers', 'serializable_buffers'])

    hits = calc_counters(slru_stats, 'blks_hit')
    reads = calc_counters(slru_stats, 'blks_read')
    hit_ratios = calc_hit_ratios(hits, reads)
    colours = {name: f"C{i}" for i, name in enumerate(hits)}
    reads = {name: values for name, values in reads.items() if any(values)}

    # Plot SLRU hit ratios and reads
    plt, fig, splt1, splt2 = plot.setupdouble()
    plt.suptitle(f"pg_statviz · {info['hostname']}:{port}",
                 fontweight='semibold')

    # Plot SLRU hit ratios
    splt1.set_title("SLRU cache hit ratio")
    plot_slrus(splt1, hit_ratios, tstamps, colours)
    splt1.set_xlabel("Timestamp", fontweight='semibold')
    splt1.set_ylabel("Hit ratio (%)", fontweight='semibold')
    splt1.set_ylim(0, 100)
    splt1.legend()

    # Plot SLRU reads
    splt2.set_title("SLRU block reads")
    plot_slrus(splt2, reads, tstamps, colours)
    splt2.set_xlabel("Timestamp", fontweight='semibold')
    splt2.set_ylabel("Blocks read", fontweight='semibold')
    splt2.set_ylim(bottom=0)
    splt2.legend()

    plt.gcf().autofmt_xdate()
    fig.tight_layout()
    outfile = f"{output_prefix(outputdir, info, port)}slru.png"
    _logger.info(f"Saving {outfile}")
    plt.savefig(outfile)

    report_sections = []
    if ai:
        # Build flattened DataFrame for AI analysis
        slru_df = build_slru_dataframe(hit_ratios, reads, tstamps)
        if not slru_df.empty:
            run_chart_analysis(
                report_sections, ai, slru_df, "SLRU",
                metric_description="SLRU cache statistics. *_blks_read "
                                   "columns are CUMULATIVE COUNTERS — "
                                   "rising values are NORMAL, IGNORE "
                                   "them. Warn only if any *_hit_ratio "
                                   "column mean <95%. Default to "
                                   "[HEALTHY].",
                outfile=outfile,
                info=info,
                settings=settings,
            )

    finalize_module_report(outputdir, info, port, 'slru',
                           report_sections)
    mpclose('all')


# A value per snapshot for each SLRU, in the order they first appear, 0 where
# an SLRU is missing because its counters were all zero. A snapshot in which
# every SLRU's were is NULL.
def calc_counters(slru_stats, field):
    counters = {}
    for i, entries in enumerate(slru_stats):
        for entry in entries or []:
            if entry['name'] not in counters:
                counters[entry['name']] = [0] * len(slru_stats)
            counters[entry['name']][i] = entry[field]
    return counters


# Fewer hits and reads than this since the last stats reset give no
# meaningful hit ratio
MIN_ACCESSES = 1000


# Hit ratio in each snapshot of every SLRU that had enough hits and reads for
# one in any snapshot, NaN where it had fewer than MIN_ACCESSES
def calc_hit_ratios(hits, reads):
    ratios = {}
    for name in hits:
        values = [h / (h + r) * 100 if h + r >= MIN_ACCESSES else math.nan
                  for h, r in zip(hits[name], reads[name])]
        if not all(math.isnan(v) for v in values):
            ratios[name] = values
    return ratios


# Plot each SLRU in its colour, averaged into buckets when there are too many
# snapshots
def plot_slrus(splt, series, tstamps, colours):
    frame = DataFrame(data=series, index=tstamps, copy=False)
    if len(tstamps) > plot.MAX_POINTS:
        q = str(round((tstamps[-1] - tstamps[0]).total_seconds()
                      / plot.MAX_POINTS, 2))
        frame = frame.resample(q + "s").mean()
    for name in frame.columns:
        splt.plot(frame.index, frame[name], label=name, color=colours[name])


# Build a flattened DataFrame of SLRU hit ratios and reads for AI analysis.
# SLRUs with too few hits and reads for a hit ratio are left out.
def build_slru_dataframe(hit_ratios, reads, tstamps):
    data = {}
    for name in hit_ratios:
        data[f"{name}_hit_ratio"] = hit_ratios[name]
        if name in reads:
            data[f"{name}_blks_read"] = reads[name]
    return DataFrame(data=data, index=tstamps, copy=False)
