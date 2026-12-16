"""Load test: step the feed's rate up and record what the pipeline keeps up with.

For each asked-for rate it runs the generator for a fixed time (each step under
its own cohort name, so every event is new rather than a duplicate of an earlier
step), waits for the job to drain, and records from batch_log the rows read, the
batches and the landed-to-queryable times (median, 95th percentile, worst) in
load_test_results. A step "keeps up" when its worst delay stays under
settings.FRESHNESS_LIMIT_SECONDS and nothing is left waiting.

Run inside the Spark container while the job is running and no other feed runs:
    docker compose exec spark python3 /opt/kloudkart/jobs/load_test.py --rates 26,80,160,500,1000,2000
"""

import argparse
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import db  # found through the path added above
import settings

GENERATOR = os.environ.get("GENERATOR", "/opt/kloudkart/event_generator.py")
DRAIN_SECONDS = 45  # long enough for the last files to be read after the generator stops

WINDOW_STATS = """
SELECT count(*), coalesce(sum(files), 0), coalesce(sum(rows_read), 0),
       percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM committed_at - first_landed_at)),
       percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM committed_at - first_landed_at)),
       max(extract(epoch FROM committed_at - first_landed_at))
FROM batch_log
WHERE query_name = 'raw_events' AND first_landed_at >= %s AND first_landed_at < %s
"""


def run_step(rate: float, minutes: float, cohort: str) -> tuple[float, int, datetime, datetime]:
    started = datetime.now(timezone.utc)
    result = subprocess.run(
        [
            sys.executable,
            GENERATOR,
            "--cohort",
            cohort,
            "--out",
            settings.LANDING_DIR,
            "--rate",
            str(rate),
            "--minutes",
            str(minutes),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    ended = datetime.now(timezone.utc)
    achieved = re.search(r"achieved ([\d,]+) events/s", result.stdout)
    rows = re.search(r"(\d+) row\(s\) written", result.stdout)
    return (
        float(achieved.group(1).replace(",", "")) if achieved else 0.0,
        int(rows.group(1)) if rows else 0,
        started,
        ended,
    )


def backlog(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT max(last_landed_at) FROM batch_log WHERE query_name = 'raw_events'")
        done = cur.fetchone()[0]
    conn.commit()
    done_until = done.timestamp() if done else 0.0
    return sum(
        1
        for e in os.scandir(settings.LANDING_DIR)
        if e.name.startswith("events_") and e.name.endswith(".csv") and e.stat().st_mtime > done_until + 0.002
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rates", default="26,80,160,500,1000,2000", help="events per second, comma-separated")
    parser.add_argument("--minutes", type=float, default=2.0, help="length of each step")
    parser.add_argument("--cohort-prefix", default="cohort_1_load", help="each step runs as <prefix>_<rate>")
    args = parser.parse_args()

    limit = settings.FRESHNESS_LIMIT_SECONDS
    with db.connect() as conn:
        for rate in [float(r) for r in args.rates.split(",")]:
            cohort = f"{args.cohort_prefix}_{rate:g}"
            print(f"Step {rate:g} events/s for {args.minutes:g} min as {cohort} ...", flush=True)
            generated, rows, started, ended = run_step(rate, args.minutes, cohort)
            time.sleep(DRAIN_SECONDS)
            waiting = backlog(conn)
            with conn.cursor() as cur:
                cur.execute(WINDOW_STATS, (started, ended))
                batches, files, read, p50, p95, worst = cur.fetchone()
                kept_up = worst is not None and worst <= limit and waiting == 0
                note = "kept up" if kept_up else f"did not keep up: worst {worst or 0:.0f} s, {waiting} file(s) waiting"
                cur.execute(
                    "INSERT INTO load_test_results (asked_rate, generated_rate, rows_generated, rows_read, files, "
                    "batches, latency_p50_s, latency_p95_s, latency_max_s, backlog_files, started_at, ended_at, note) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (rate, generated, rows, read, files, batches, p50, p95, worst, waiting, started, ended, note),
                )
            conn.commit()
            print(
                f"  generated {generated:,.0f}/s ({rows} rows), read {read} rows in {batches} batches; "
                f"delay median {p50 or 0:.1f} s, p95 {p95 or 0:.1f} s, worst {worst or 0:.1f} s; {note}",
                flush=True,
            )
            if not kept_up:
                print("Stopping here: this rate is past what the pipeline keeps up with.", flush=True)
                break
    return 0


if __name__ == "__main__":
    sys.exit(main())
