# ADR-004: Alert when a landed file has waited 30 seconds, once, with one all-clear after a calm minute

**Status:** accepted
**Date:** 16 December 2026
**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

Nana's freshness promise is 30 seconds from landing to queryable. Someone must hear when it breaks, including when the job has stopped, which writes no logs at all.

## Decision

`freshness_alert.py` runs beside the job and, every 5 seconds, compares the files in the landing folder with the newest file the raw query has committed (`batch_log`). The delay is how long the oldest waiting file has waited.

- **Threshold:** 30 seconds, Nana's own limit.
- **Check interval:** 5 seconds, so an alert goes out within 35 seconds of a file landing.
- **Repeat:** one email when it fires; a reminder every 15 minutes while it stays over; one all-clear after 12 checks in a row (one minute) back under the limit.
- **Where:** email to the on-call inbox (Mailpit here), and a row in `alert_log`.
- **First response, in the email:** look at the job window for an error, check both queries are running, restart if stopped (runbook, section 3). No data is lost while waiting: the files stay in the folder.

## Alternatives considered

- **Alert on each batch's measured latency.** Misses the worst case: a stopped job writes no batches, so nothing would ever fire.
- **Clear after 2 good checks (the first version).** During the load test the delay hovered at the limit and the alert fired and cleared three times in two minutes. Noise trains people to ignore alerts. Changed to one calm minute.
- **Fire only after several bad checks.** Fewer false alarms, but each check added delays the alert past the 30-second promise. A single check over 30 seconds is already a broken promise.

## Consequences

- Shown working: job stopped at 08:54, fired at 08:54:55 (31 s), cleared at 08:55:42; fired again during the 1,000 events/s step at 10:00:12.
- It reads the landing folder and the database, not Spark, so it works whether the job is slow, stuck or stopped.
- It only knows about files that reached the folder. If the web team stops sending, nothing waits and nothing fires; a second check on the time since the last file landed would cover that.

## What this survives

- **Tripled traffic:** yes; one folder listing and one query every 5 seconds.
- **A queue:** the waiting check changes from files in a folder to consumer lag, the gap between the newest message on the topic and the last offset committed.
