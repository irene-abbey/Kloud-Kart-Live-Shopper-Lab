"""Freshness alert: tells a person when shopper data is not fresh, and when it is again.

Every few seconds it runs three checks and emails the on-call inbox (Mailpit):

- raw data: how long the oldest landed file has waited without being committed
  (files in the landing folder newer than the newest file in batch_log). Over
  settings.FRESHNESS_LIMIT_SECONDS it fires. Looking every few seconds can miss a
  batch that ends only a few seconds over the limit between two looks, so the same
  check also reads every raw batch committed since the last look (batch_latency) and
  fires if any took longer than the limit from its oldest file landing to its commit.
- scoreboard: how long the oldest handover file (the events each raw batch passes to
  the scoreboard) has waited without the scoreboard committing after it. Over
  settings.SCOREBOARD_STALE_SECONDS, the board Nana watches has stopped. Measuring
  waiting input, not time since the last commit, keeps it quiet when the scoreboard
  simply has nothing new: at start-up, or when a re-upload holds only duplicates.
- database: when PostgreSQL cannot be reached, nothing can be checked, so that is
  an alert of its own.

Each check fires once, reminds every settings.ALERT_REMIND_MINUTES while it stays
bad, and sends one all-clear after settings.ALERT_CLEAR_AFTER_CHECKS good checks in a
row. Every message is also written to alert_log when the database is reachable. A
failed check or a failed email is printed and retried on the next check; the alert
never stops because of one.

Run it in its own container, so it keeps watching if the job's container is killed:
    docker compose run -d --no-deps --name kloudkart_alert spark python3 /opt/kloudkart/jobs/freshness_alert.py
"""

import os
import smtplib
import sys
import time
from datetime import datetime, timezone
from email.message import EmailMessage

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import db  # found through the path added above
import settings

FIRST_RESPONSE = {
    "raw data": (
        "First response (runbooks/runbook.md, section 3): check the job is running (docker compose ps; the job "
        "window), restart it if it has stopped. No data is lost while it waits: the files stay in the landing folder."
    ),
    "scoreboard": (
        "First response (runbooks/runbook.md, section 3): raw events are still loading, so the scoreboard query has "
        "stopped or is stuck. Restart the job; the scoreboard catches up from its handover files."
    ),
    "database": (
        "First response (runbooks/runbook.md, section 3): check the database container (docker compose ps db) and "
        "start it. The job stops on a database error; restart it once the database is back. Nothing is lost: the "
        "failed batch was never committed, and the restart runs it again."
    ),
}


class Check:
    """One alert's state: fires once, reminds, clears after a calm spell."""

    def __init__(self, name: str):
        self.name = name
        self.firing = False
        self.last_sent = 0.0
        self.good_checks = 0

    def update(self, bad: bool, measure: float, detail: str, conn) -> None:
        if bad:
            self.good_checks = 0
            if not self.firing:
                self.firing = notify(conn, self.name, "fired", measure, detail)
                self.last_sent = time.time()
            elif time.time() - self.last_sent >= settings.ALERT_REMIND_MINUTES * 60:
                if notify(conn, self.name, "reminder", measure, detail):
                    self.last_sent = time.time()
        elif self.firing:
            self.good_checks += 1
            if self.good_checks >= settings.ALERT_CLEAR_AFTER_CHECKS:
                cleared = f"{self.name}: fresh again for {self.good_checks * settings.ALERT_CHECK_SECONDS} s."
                if notify(conn, self.name, "cleared", measure, cleared):
                    self.firing, self.good_checks = False, 0


def notify(conn, check: str, kind: str, measure: float, detail: str) -> bool:
    """Email the inbox and record it. True if the email went out; a failure is printed and retried later."""
    now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    subject = (
        f"[Kloud Kart] {check} fresh again ({now})" if kind == "cleared" else f"[Kloud Kart] {check} not fresh ({now})"
    )
    body = detail if kind == "cleared" else f"{detail} {FIRST_RESPONSE[check]}"
    message = EmailMessage()
    message["From"] = "freshness-alert@kloudkart.example"
    message["To"] = settings.ALERT_TO
    message["Subject"] = subject
    message.set_content(body)
    try:
        with smtplib.SMTP(settings.ALERT_SMTP_HOST, settings.ALERT_SMTP_PORT, timeout=10) as smtp:
            smtp.send_message(message)
    except OSError as error:
        print(f"{now} could not send the {check} {kind} email ({error}); will retry on the next check", flush=True)
        return False
    print(f"{now} {kind}: {subject}", flush=True)
    if conn is not None:
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO alert_log (check_name, kind, lag_seconds, detail) VALUES (%s, %s, %s, %s)",
                    (check, kind, round(measure, 1), body),
                )
            conn.commit()
        except Exception as error:  # noqa: BLE001 - the email went out; the log row is a record, not the alert
            print(f"{now} email sent but alert_log not written ({error})", flush=True)
            conn.rollback()
    return True


def _mtime(entry) -> float | None:
    """A file's modification time, or None if Spark archived it since the folder was listed."""
    try:
        return entry.stat().st_mtime
    except FileNotFoundError:
        return None


def waiting_files(newest_committed) -> tuple[float, int]:
    """Seconds the oldest uncommitted landed file has waited, and how many files wait."""
    done_until = newest_committed.timestamp() if newest_committed else 0.0
    times = [
        _mtime(entry)
        for entry in os.scandir(settings.LANDING_DIR)
        if entry.name.startswith("events_") and entry.name.endswith(".csv")
    ]
    # Spark records times to the millisecond; allow for the rounding.
    waiting = [t for t in times if t is not None and t > done_until + 0.002]
    return (time.time() - min(waiting), len(waiting)) if waiting else (0.0, 0)


def waiting_handover(board_committed) -> tuple[float, int]:
    """Seconds the oldest handover file written after the scoreboard's last commit has waited, and how many wait."""
    done_until = board_committed.timestamp() if board_committed else 0.0
    if not os.path.isdir(settings.ACCEPTED_DIR):
        return 0.0, 0
    times = [
        _mtime(entry)
        for entry in os.scandir(settings.ACCEPTED_DIR)
        if entry.name.startswith("batch_") and entry.name.endswith(".json")
    ]
    waiting = [t for t in times if t is not None and t > done_until]
    return (time.time() - min(waiting), len(waiting)) if waiting else (0.0, 0)


def late_batches(conn, since):
    """Raw batches committed after `since` whose oldest file waited over the limit, and the
    newest commit time seen, so the next look starts where this one ended."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT batch_id, worst_latency_s, committed_at FROM batch_latency "
            "WHERE query_name = %s AND committed_at > %s ORDER BY committed_at",
            (settings.RAW_QUERY, since),
        )
        rows = cur.fetchall()
    conn.commit()
    late = [(batch, float(delay)) for batch, delay, _ in rows if delay > settings.FRESHNESS_LIMIT_SECONDS]
    return late, (rows[-1][2] if rows else since)


def database_now(conn):
    """PostgreSQL's clock, so only batches committed after the alert started are read."""
    with conn.cursor() as cur:
        cur.execute("SELECT clock_timestamp()")
        now = cur.fetchone()[0]
    conn.commit()
    return now


def read_state(conn):
    """(newest committed landed time, the scoreboard's last commit time), from batch_log."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT max(last_landed_at) FILTER (WHERE query_name = %s), "
            "max(committed_at) FILTER (WHERE query_name = %s) FROM batch_log",
            (settings.RAW_QUERY, settings.SCOREBOARD_TABLE),
        )
        row = cur.fetchone()
    conn.commit()
    return row


def main() -> int:
    raw, board, database = Check("raw data"), Check("scoreboard"), Check("database")
    conn = None
    seen_until = None  # commit time of the newest raw batch already read
    print(f"Watching {settings.LANDING_DIR} every {settings.ALERT_CHECK_SECONDS} s. Ctrl+C to stop.", flush=True)
    try:
        while True:
            try:
                if conn is None or conn.closed:
                    conn = db.connect()
                newest, board_committed = read_state(conn)
                if seen_until is None:
                    seen_until = database_now(conn)
                late, seen_until = late_batches(conn, seen_until)
                database.update(False, 0, "", conn)
            except Exception as error:  # noqa: BLE001 - an unreachable database is itself the alert
                if conn is not None and not conn.closed:
                    conn.close()
                conn = None
                database.update(
                    True, 0, f"The analytics database cannot be reached: {str(error).splitlines()[0]}", None
                )
                time.sleep(settings.ALERT_CHECK_SECONDS)
                continue
            delay, files = waiting_files(newest)
            if delay > settings.FRESHNESS_LIMIT_SECONDS:
                raw.update(
                    True,
                    delay,
                    f"{files} landed file(s) are not yet queryable; the oldest has waited {delay:.0f} s, over the "
                    f"{settings.FRESHNESS_LIMIT_SECONDS} s limit.",
                    conn,
                )
            elif late:
                worst = max(seconds for _, seconds in late)
                raw.update(
                    True,
                    worst,
                    f"{len(late)} batch(es) committed since the last check took over the "
                    f"{settings.FRESHNESS_LIMIT_SECONDS} s limit from landing to queryable; the worst, batch "
                    f"{max(late, key=lambda b: b[1])[0]}, took {worst:.0f} s.",
                    conn,
                )
            else:
                raw.update(False, delay, "", conn)
            board_delay, handovers = waiting_handover(board_committed)
            board.update(
                board_delay > settings.SCOREBOARD_STALE_SECONDS,
                board_delay,
                f"{handovers} batch(es) of loaded events are waiting for the scoreboard; the oldest has waited "
                f"{board_delay:.0f} s, over the {settings.SCOREBOARD_STALE_SECONDS} s limit.",
                conn,
            )
            time.sleep(settings.ALERT_CHECK_SECONDS)
    except KeyboardInterrupt:
        print("Alert stopped.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
