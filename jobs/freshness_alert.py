"""Freshness alert: tells a person when shopper data is not fresh, and when it is again.

Every few seconds it runs three checks and emails the on-call inbox (Mailpit):

- raw data: how long the oldest landed file has waited without being committed
  (files in the landing folder newer than the newest file in batch_log). Over
  settings.FRESHNESS_LIMIT_SECONDS it fires.
- scoreboard: when raw batches are still committing but the scoreboard has not
  committed for settings.SCOREBOARD_STALE_SECONDS, the board Nana watches has stopped.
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
        "First response (runbooks/runbook.md, section 3): check the database container (docker compose ps db). "
        "The job retries its batch when the database is back; nothing is lost."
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


def waiting_files(newest_committed) -> tuple[float, int]:
    """Seconds the oldest uncommitted landed file has waited, and how many files wait."""
    done_until = newest_committed.timestamp() if newest_committed else 0.0
    waiting = [
        entry.stat().st_mtime
        for entry in os.scandir(settings.LANDING_DIR)
        if entry.name.startswith("events_")
        and entry.name.endswith(".csv")
        # Spark records times to the millisecond; allow for the rounding.
        and entry.stat().st_mtime > done_until + 0.002
    ]
    return (time.time() - min(waiting), len(waiting)) if waiting else (0.0, 0)


def read_state(conn):
    """(newest committed landed time, seconds since the last raw commit, seconds since the last scoreboard commit)."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT max(last_landed_at) FILTER (WHERE query_name = 'raw_events'), "
            "extract(epoch FROM clock_timestamp() - max(committed_at) FILTER (WHERE query_name = 'raw_events')), "
            "extract(epoch FROM clock_timestamp() - max(committed_at) FILTER (WHERE query_name = %s)) "
            "FROM batch_log",
            (settings.SCOREBOARD_TABLE,),
        )
        row = cur.fetchone()
    conn.commit()
    return row


def main() -> int:
    raw, board, database = Check("raw data"), Check("scoreboard"), Check("database")
    conn = None
    print(f"Watching {settings.LANDING_DIR} every {settings.ALERT_CHECK_SECONDS} s. Ctrl+C to stop.", flush=True)
    try:
        while True:
            try:
                if conn is None or conn.closed:
                    conn = db.connect()
                newest, since_raw, since_board = read_state(conn)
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
            raw.update(
                delay > settings.FRESHNESS_LIMIT_SECONDS,
                delay,
                f"{files} landed file(s) are not yet queryable; the oldest has waited {delay:.0f} s, over the "
                f"{settings.FRESHNESS_LIMIT_SECONDS} s limit.",
                conn,
            )
            board_stale = (
                since_raw is not None
                and float(since_raw) < settings.SCOREBOARD_STALE_SECONDS
                and (since_board is None or float(since_board) > settings.SCOREBOARD_STALE_SECONDS)
            )
            board.update(
                board_stale,
                float(since_board or 0),
                f"Raw events are loading, but the scoreboard last committed {float(since_board or 0):.0f} s ago "
                f"(limit {settings.SCOREBOARD_STALE_SECONDS} s).",
                conn,
            )
            time.sleep(settings.ALERT_CHECK_SECONDS)
    except KeyboardInterrupt:
        print("Alert stopped.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
