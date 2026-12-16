"""Freshness alert: tells a person when landed files are not queryable within 30 seconds.

Every few seconds it compares the files in the landing folder with the newest
file the raw query has committed (batch_log). The delay is how long the oldest
waiting file has been waiting. Over settings.FRESHNESS_LIMIT_SECONDS it emails
the on-call inbox (Mailpit) once, reminds every settings.ALERT_REMIND_MINUTES while
it stays over, and sends one all-clear when the delay has been back under the
limit for settings.ALERT_CLEAR_AFTER_CHECKS checks in a row. Every message is also
written to the alert_log table.

Run inside the Spark container, beside the job:
    docker compose exec spark python3 /opt/kloudkart/jobs/freshness_alert.py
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

FIRST_RESPONSE = (
    "First response (runbooks/runbook.md, section 3): look at the job window for an error, "
    "check that both queries are running, and restart the job if it has stopped. "
    "No data is lost while it waits: the files stay in the landing folder."
)


def waiting_delay(conn) -> tuple[float, int]:
    """Seconds the oldest uncommitted file has waited, and how many files are waiting."""
    with conn.cursor() as cur:
        cur.execute("SELECT max(last_landed_at) FROM batch_log WHERE query_name = 'raw_events'")
        newest_committed = cur.fetchone()[0]
    conn.commit()
    done_until = newest_committed.timestamp() if newest_committed else 0.0
    waiting = [
        entry.stat().st_mtime
        for entry in os.scandir(settings.LANDING_DIR)
        if entry.name.startswith("events_")
        and entry.name.endswith(".csv")
        # Spark records times to the millisecond; allow for the rounding.
        and entry.stat().st_mtime > done_until + 0.002
    ]
    if not waiting:
        return 0.0, 0
    return time.time() - min(waiting), len(waiting)


def send(conn, kind: str, delay: float, files: int) -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    if kind == "cleared":
        subject = f"[Kloud Kart] Shopper data fresh again ({now})"
        detail = f"Every landed file is queryable again within {settings.FRESHNESS_LIMIT_SECONDS} s."
    else:
        subject = f"[Kloud Kart] Shopper data {delay:.0f} s behind ({now})"
        detail = (
            f"{files} landed file(s) are not yet queryable; the oldest has waited {delay:.0f} s, "
            f"over the {settings.FRESHNESS_LIMIT_SECONDS} s limit. {FIRST_RESPONSE}"
        )
    message = EmailMessage()
    message["From"] = "freshness-alert@kloudkart.example"
    message["To"] = settings.ALERT_TO
    message["Subject"] = subject
    message.set_content(detail)
    with smtplib.SMTP(settings.ALERT_SMTP_HOST, settings.ALERT_SMTP_PORT, timeout=10) as smtp:
        smtp.send_message(message)
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO alert_log (kind, lag_seconds, detail) VALUES (%s, %s, %s)", (kind, round(delay, 1), detail)
        )
    conn.commit()
    print(f"{now} {kind}: {subject}", flush=True)


def main() -> int:
    firing, last_sent, checks_under = False, 0.0, 0
    print(f"Watching {settings.LANDING_DIR} every {settings.ALERT_CHECK_SECONDS} s. Ctrl+C to stop.", flush=True)
    with db.connect() as conn:
        try:
            while True:
                delay, files = waiting_delay(conn)
                if delay > settings.FRESHNESS_LIMIT_SECONDS:
                    checks_under = 0
                    if not firing:
                        send(conn, "fired", delay, files)
                        firing, last_sent = True, time.time()
                    elif time.time() - last_sent >= settings.ALERT_REMIND_MINUTES * 60:
                        send(conn, "reminder", delay, files)
                        last_sent = time.time()
                elif firing:
                    checks_under += 1
                    if checks_under >= settings.ALERT_CLEAR_AFTER_CHECKS:
                        send(conn, "cleared", delay, files)
                        firing, checks_under = False, 0
                time.sleep(settings.ALERT_CHECK_SECONDS)
        except KeyboardInterrupt:
            print("Alert stopped.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
