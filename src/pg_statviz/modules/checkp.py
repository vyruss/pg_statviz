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
from matplotlib.pyplot import close as mpclose
from matplotlib.ticker import MaxNLocator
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
     help="date range to be analyzed in ISO 8601 format e.g. 2026-01-01T00:00 "
          + "2026-01-01T23:59")
@arg('-O', '--outputdir', help="output directory")
@arg('--ai', nargs='?', const=DEFAULT_AI_PROVIDER, default=None,
     choices=AI_PROVIDERS, metavar='PROVIDER',
     help=AI_HELP)
@arg('--info', help=argparse.SUPPRESS)
@arg('--conn', help=argparse.SUPPRESS)
def checkp(*, dbname=getpass.getuser(), host="/var/run/postgresql",
           port="5432", username=getpass.getuser(), password=None,
           daterange=[], outputdir=None, ai=None, info=None, conn=None):
    "run checkpoint analysis module"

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

    _logger.info("Running checkpoint analysis")

    daterange = snapshots.daterange(daterange)

    # Retrieve the snapshots from DB
    cur = conn.cursor()
    cur.execute("""SELECT checkpoints_req, checkpoints_timed,
                          snapshot_tstamp, stats_reset
                   FROM pgstatviz.buf
                   WHERE snapshot_tstamp BETWEEN %s AND %s
                   ORDER BY snapshot_tstamp""",
                (daterange[0], daterange[1]))
    data = cur.fetchall()
    if not data:
        raise SystemExit("No pg_statviz snapshots found in this database")

    tstamps = [t['snapshot_tstamp'] for t in data]
    checkps = calc_checkps(data)
    checkprates = calc_checkprates(data)
    settings = get_settings(conn, ['checkpoint_timeout',
                                   'checkpoint_completion_target',
                                   'max_wal_size'])
    # Rate-based rule: only the per-minute rate is meaningful here.
    # checkps['req'] is a cumulative counter, so its mean is not.
    rate_findings = []
    req_rates = [v for v in checkprates['req'] if not numpy.isnan(v)]
    timed_rates = [v for v in checkprates['timed'] if not numpy.isnan(v)]
    if req_rates and timed_rates:
        req_total = sum(req_rates)
        timed_total = sum(timed_rates)
        total = req_total + timed_total
        if total > 0 and (req_total / total) > 0.20:
            rate_findings.append({
                'severity': 'WARNING',
                'message': f'requested checkpoints are '
                           f'{req_total / total * 100:.0f}% of total '
                           f'(>20% indicates max_wal_size too small)',
            })

    # Downsample if needed
    checkps_frame = DataFrame(data=checkps, index=tstamps, copy=False)
    checkprates_frame = DataFrame(data=checkprates, index=tstamps, copy=False)
    if len(tstamps) > plot.MAX_POINTS:
        q = str(round(
            (tstamps[-1] - tstamps[0]).total_seconds() / plot.MAX_POINTS, 2))
        r = checkps_frame.resample(q + "s").mean()
        rr = checkprates_frame.resample(q + "s").mean()
    else:
        r = checkps_frame
        rr = checkprates_frame

    report_sections = []

    # Plot checkpoints
    plt, fig = plot.setup()
    plt.suptitle(f"pg_statviz · {info['hostname']}:{port}",
                 fontweight='semibold')
    plt.title("Checkpoints")
    plt.plot(r.index, r['req'], label="Requested")
    plt.plot(r.index, r['timed'], label="Timed")
    plt.xlabel("Timestamp", fontweight='semibold')
    plt.ylabel("Checkpoints (since stats reset)", fontweight='semibold')

    fig.axes[0].set_ylim(bottom=0)
    fig.gca().yaxis.set_major_locator(MaxNLocator(integer=True))
    fig.legend()
    fig.tight_layout()
    outfile = f"{output_prefix(outputdir, info, port)}checkp.png"
    _logger.info(f"Saving {outfile}")
    plt.savefig(outfile)
    if ai:
        # Only pass requested column - the cumulative total at the end gives
        # a sense of scale, but no rule is applied here (rate-based judgement
        # lives on the Checkpoint Rate chart, which can actually distinguish
        # WAL pressure from a long observation window).
        ai_df = r[['req']].rename(columns={'req': 'requested_checkpoints'})
        run_chart_analysis(
            report_sections, ai, ai_df, "Checkpoints",
            metric_description="Requested checkpoint count (CUMULATIVE "
                               "COUNTER - rising values are NORMAL, IGNORE "
                               "growth and slope). Requested checkpoints "
                               "happen when WAL fills before "
                               "checkpoint_timeout. Do NOT warn based on the "
                               "mean of this counter -- judge WAL pressure "
                               "from the Checkpoint Rate chart instead. "
                               "Default to [HEALTHY].",
            outfile=outfile,
            info=info,
            settings=settings,
        )

    # Plot WAL rates
    plt, fig = plot.setup()
    plt.suptitle(f"pg_statviz · {info['hostname']}:{port}",
                 fontweight='semibold')
    plt.title("Checkpoint rate")
    plt.plot(rr.index, rr['req'], label="requested")
    plt.plot(rr.index, rr['timed'], label="timed")
    plt.xlabel("Timestamp", fontweight='semibold')
    plt.ylabel("Avg. checkpoints per minute", fontweight='semibold')
    fig.legend()
    fig.tight_layout()
    outfile = f"{output_prefix(outputdir, info, port)}checkp_rate.png"
    _logger.info(f"Saving {outfile}")
    plt.savefig(outfile)
    run_chart_analysis(
        report_sections, ai, rr, "Checkpoint Rate",
        metric_description="Checkpoint rate per minute. Steady 'timed' with "
                           "near-zero 'requested' is ideal. Only concern if "
                           "'requested' consistently >20% of 'timed'. "
                           "Isolated tiny blips in 'requested' are normal.",
        outfile=outfile,
        info=info,
        settings=settings,
        findings=rate_findings,
    )

    finalize_module_report(outputdir, info, port, 'checkp',
                           report_sections)
    mpclose('all')


# Gather checkpoint data
def calc_checkps(data):
    return {'req': [c['checkpoints_req'] for c in data],
            'timed': [c['checkpoints_timed'] for c in data]}


# Calculate checkpoint rates per minute
def calc_checkprates(data):
    rates = {}
    for kind in ('req', 'timed'):
        counts = [d[f'checkpoints_{kind}'] for d in data]
        rates[kind] = [round(r * 60, 1)
                       for r in snapshots.rates(data, counts)]
    return rates
