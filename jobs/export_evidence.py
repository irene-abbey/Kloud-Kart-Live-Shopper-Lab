"""Print the run evidence the reports quote, from the database, as Markdown.

    docker compose exec -T spark python3 /opt/kloudkart/jobs/export_evidence.py latency --since "2026-12-20 10:00"
    docker compose exec -T spark python3 /opt/kloudkart/jobs/export_evidence.py load-test
    docker compose exec -T spark python3 /opt/kloudkart/jobs/export_evidence.py alerts --since "2026-12-20 10:00"

latency: every raw batch committed since a time, with its files, rows and delay, then the
median, 95th percentile and worst. load-test: every load_test_results row. alerts: every
alert_log row since a time. Reads only.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import db  # found through the path added above
import settings


def latency(cur, since: str) -> None:
    cur.execute(
        "SELECT batch_id, files, rows_read, rows_loaded, rows_duplicate, rows_quarantined, "
        "round(extract(epoch FROM committed_at - first_landed_at)::numeric, 1), committed_at FROM batch_log "
        "WHERE query_name = %s AND committed_at >= %s ORDER BY batch_id",
        (settings.RAW_QUERY, since),
    )
    rows = cur.fetchall()
    print(f"## {settings.RAW_QUERY} batches committed since {since} UTC ({len(rows)})\n")
    print("batch, files, rows read, loaded, duplicates, quarantined, worst delay s, committed at")
    for r in rows:
        print(", ".join(str(x) for x in r))
    cur.execute(
        "SELECT count(*), round(percentile_cont(0.5) WITHIN GROUP (ORDER BY worst_latency_s)::numeric, 1), "
        "round(percentile_cont(0.95) WITHIN GROUP (ORDER BY worst_latency_s)::numeric, 1), "
        "round(max(worst_latency_s)::numeric, 1) FROM batch_latency WHERE query_name = %s "
        "AND committed_at >= %s",
        (settings.RAW_QUERY, since),
    )
    n, p50, p95, worst = cur.fetchone()
    print(f"\n{n} batches: delay median {p50} s, 95th percentile {p95} s, worst {worst} s")


def load_test(cur, since: str) -> None:
    cur.execute(
        "SELECT step_id, asked_rate, generated_rate, rows_generated, rows_read, files, batches, latency_p50_s, "
        "latency_p95_s, latency_max_s, backlog_files, started_at, note FROM load_test_results "
        "WHERE started_at >= %s ORDER BY step_id",
        (since,),
    )
    print("## Load test steps\n")
    print(
        "step, asked events/s, achieved events/s, rows generated, rows read, files, batches, "
        "delay median s, p95 s, worst s, files waiting at the end, started at, result"
    )
    for r in cur.fetchall():
        print(", ".join(str(x) for x in r))


def alerts(cur, since: str) -> None:
    cur.execute(
        "SELECT sent_at, check_name, kind, lag_seconds, detail FROM alert_log WHERE sent_at >= %s ORDER BY alert_id",
        (since,),
    )
    print(f"## Alerts sent since {since} UTC\n")
    for sent_at, check, kind, lag, detail in cur.fetchall():
        print(f"- {sent_at:%Y-%m-%d %H:%M:%S} UTC, {check}, {kind}, {lag} s: {detail}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("what", choices=["latency", "load-test", "alerts"])
    parser.add_argument("--since", default="1970-01-01", help="UTC time, for example '2026-12-20 10:00'")
    args = parser.parse_args()
    with db.connect() as conn, conn.cursor() as cur:
        {"latency": latency, "load-test": load_test, "alerts": alerts}[args.what](cur, args.since)
    return 0


if __name__ == "__main__":
    sys.exit(main())
