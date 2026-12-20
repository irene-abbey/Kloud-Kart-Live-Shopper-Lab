"""Reconcile: prove that every landed row is accounted for, once.

Counts the data lines in every file in the landing folder and in the archive the
job moves processed files to, then checks:
1. every file has been processed (the folder query's batch log has read as many files);
2. the rows the folder query read equal the data lines in the files;
3. rows read = loaded + duplicates skipped + quarantined, over every raw query
   (the folder's, and the topic's after the queue swap);
4. the tables hold exactly what the batch logs say was written;
5. the scoreboard never counts more than the raw table for any category-minute,
   and every shortfall is an event more than settings.LATE_THRESHOLD late.

Run after any drill, re-upload or restart, with the feed stopped:
    docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
Exits 1 if any check fails.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import db  # found through the path added above
import settings


def count_landing() -> tuple[int, int]:
    """Files, and data lines (not headers, not blank), in the landing folder and its archive."""
    files = lines = 0
    folders = [settings.LANDING_DIR, os.path.join(settings.ARCHIVE_DIR, "landing")]
    for folder in folders:
        for root, _, names in os.walk(folder):
            for name in names:
                if not (name.startswith("events_") and name.endswith(".csv")):
                    continue
                files += 1
                with open(os.path.join(root, name), encoding="utf-8", errors="replace") as fh:
                    lines += sum(1 for line in fh if line.strip() and not line.startswith("event_id,"))
    return files, lines


SCOREBOARD_GAPS = f"""
WITH raw AS (
    SELECT category, date_bin(interval '{settings.SCOREBOARD_WINDOW}', event_time, timestamptz '2000-01-01')
               AS minute_start, count(*) AS n,
           count(*) FILTER (WHERE event_time < landed_at - interval '{settings.LATE_THRESHOLD}') AS late
    FROM shopper_events GROUP BY 1, 2
), board AS (
    SELECT category, minute_start, views + cart_adds + purchases AS n FROM {settings.SCOREBOARD_TABLE}
)
SELECT
    count(*) FILTER (WHERE coalesce(board.n, 0) > coalesce(raw.n, 0)) AS minutes_over,
    coalesce(sum(raw.n - coalesce(board.n, 0)) FILTER (WHERE raw.n > coalesce(board.n, 0)), 0) AS events_short,
    count(*) FILTER (WHERE raw.n - coalesce(board.n, 0) > raw.late) AS minutes_short_unexplained,
    coalesce(sum(raw.late), 0) AS events_late
FROM raw FULL JOIN board USING (category, minute_start)
"""


def main() -> int:
    files, lines = count_landing()
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT coalesce(sum(files) FILTER (WHERE query_name = 'raw_events'), 0), "
            "coalesce(sum(rows_read) FILTER (WHERE query_name = 'raw_events'), 0), "
            "coalesce(sum(rows_read), 0), coalesce(sum(rows_loaded), 0), "
            "coalesce(sum(rows_duplicate), 0), coalesce(sum(rows_quarantined), 0), "
            "coalesce(sum(rows_read) FILTER (WHERE query_name <> 'raw_events'), 0) "
            "FROM batch_log WHERE query_name LIKE 'raw_events%'"
        )
        log_files, folder_read, read, loaded, duplicates, quarantined, topic_read = cur.fetchone()
        cur.execute("SELECT (SELECT count(*) FROM shopper_events), (SELECT count(*) FROM quarantined_rows)")
        events, quarantine_rows = cur.fetchone()
        cur.execute(SCOREBOARD_GAPS)
        minutes_over, events_short, minutes_unexplained, events_late = cur.fetchone()
        cur.execute(f"SELECT coalesce(sum(views + cart_adds + purchases), 0) FROM {settings.SCOREBOARD_TABLE}")
        board_total = cur.fetchone()[0]

    checks = [
        ("every landed file processed", log_files == files, f"{files} files landed, {log_files} read"),
        ("rows read = data lines in the files", folder_read == lines, f"{lines} data lines, {folder_read} read"),
        (
            "rows read = loaded + duplicates + quarantined",
            read == loaded + duplicates + quarantined,
            f"{read} = {loaded} + {duplicates} + {quarantined}",
        ),
        ("shopper_events holds what was loaded", events == loaded, f"{events} rows, {loaded} loaded"),
        (
            "quarantined_rows holds what was quarantined",
            quarantine_rows == quarantined,
            f"{quarantine_rows} rows, {quarantined} quarantined",
        ),
        ("scoreboard never counts more than raw", minutes_over == 0, f"{minutes_over} minute(s) over"),
        (
            f"every scoreboard shortfall is an event over {settings.LATE_THRESHOLD} late",
            minutes_unexplained == 0,
            f"{events_short} event(s) short of {events}, {events_late} late; scoreboard total {board_total}",
        ),
    ]
    if topic_read:
        print(f"The topic query read {topic_read} rows; compare with the topic's message count (runbook, section 9).")
    width = max(len(name) for name, _, _ in checks)
    for name, ok, detail in checks:
        print(f"{'PASS' if ok else 'FAIL'}  {name.ljust(width)}  {detail}")
    failed = sum(1 for _, ok, _ in checks if not ok)
    print(f"\n{len(checks) - failed} passed, {failed} failed.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
