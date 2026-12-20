# ADR-004: Alert when data stops being fresh, once, from outside the job, with one all-clear after a calm minute

**Status:** accepted; revised on 20 December 2026: the alert runs in its own container, survives database and mail failures, and also watches the scoreboard, by the input waiting for it rather than the time since it last wrote; revised again that evening: the raw-data check also reads every committed batch's delay, so a breach shorter than the check interval is not missed

**Date:** 16 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

Nana's freshness promise is 30 seconds from landing to queryable, and she wants to hear from the system, not a shopper, when it breaks. The alert has to work in exactly the situations that break freshness: the job stopped (which writes no logs), its container killed (Drill 1), the database down, or the scoreboard stuck while raw events still load.

## Decision

`jobs/freshness_alert.py` runs in its own container (`docker compose run -d --no-deps --name kloudkart_alert spark ...`), so killing the job's container does not kill it. Every 5 seconds it runs three checks:

- **Raw data:** how long the oldest landed file has waited without being committed (files in the landing folder newer than the newest file in `batch_log`). Over 30 seconds, it fires. It also reads every raw batch committed since its last look (`batch_latency`) and fires if any took over 30 seconds from its oldest file landing to its commit. The waiting-file look alone missed short breaches: in the 550 and 600 load-test steps (worst 30.9 s and 34.8 s) and the cold 500 step (31.8 s) of 20 December, each batch over the limit committed between two 5-second looks, and `alert_log` has no raw-data alert for any of them. The committed-batch reading was tested on a test database (a 34.6-second batch caught; a 15-second batch, an older batch and a scoreboard batch ignored; a second look read nothing new). Its live demonstration that evening ran a 550 step with the job stopped, so the waiting-file look fired instead (`alert_log` rows 24 and 25); the committed-batch reading has not yet fired on the lab. It catches every breach, but only once the late batch commits; the waiting-file look still covers a job that has stopped and commits nothing.
- **Scoreboard:** how long the oldest handover file (the events a raw batch has loaded and passes on to the scoreboard) has waited without a scoreboard commit after it. Over 90 seconds (four missed 20-second rounds), the board Nana watches has stopped.
- **Database:** PostgreSQL cannot be reached, so nothing else can be checked; that is an alert of its own.

For each check:

- **Threshold:** 30 seconds for raw data, Nana's own limit; 90 seconds for the scoreboard, four of its rounds.
- **Check interval:** 5 seconds, so an alert goes out within 35 seconds of a file landing.
- **Repeat:** one email when it fires; a reminder every 15 minutes while it stays bad; one all-clear after 12 good checks in a row (one minute).
- **Where:** email to the on-call inbox (Mailpit here), and a row in `alert_log` with the check's name.
- **First response, in each email:** raw data: check the job and its container are running and restart if stopped; scoreboard: restart the job; database: check the database container (runbook, section 3). No data is lost while waiting: files stay in the folder and nothing half-written is committed.
- **Who acts:** the data engineer on call; during a sale, the on-call engineer is told before it starts.
- **Failures inside the alert** (database unreachable, mail server down) are printed, alerted where possible and retried on the next check; the alert never stops because of one.

## Alternatives considered

- **Alert on each batch's measured latency alone.** Misses the worst case: a stopped job writes no batches, so nothing would ever fire. Used together with the waiting-file look since 20 December, not instead of it.
- **Scoreboard: time since its last commit, while raw batches commit** (the version until 20 December). It fired three times on 20 December with nothing wrong: at a start-up (the scoreboard's last commit was days old), during a re-upload of only duplicates (nothing new to count), and at a restart. A scoreboard with nothing to read is not stuck, so the check now measures input that is waiting. Since the change, the Drill 1 rehearsal and the load test sent no scoreboard alert.
- **Run the alert in the job's container** (the first version). Drill 1 kills that container, and the alert would die with the job it watches. Moved out.
- **Clear after 2 good checks** (the first version). During the load test the delay hovered at the limit and the alert fired and cleared three times in two minutes. Changed to one calm minute.
- **Fire only after several bad checks.** Fewer false alarms, but each added check delays the alert past the 30-second promise; a single check over 30 seconds is already a broken promise.

## Consequences

- Shown firing and clearing on 20 December (`docs/evidence/alerts_2026-12-20.md`, and the Mailpit inbox in `docs/evidence/mailpit_inbox.png`):
  - **Raw data, job stopped while a 1-minute feed landed:** fired at 14:16:23 (11 files, the oldest waiting 31 s), cleared at 14:20:19 after the job was restarted.
  - **Database stopped:** fired at 14:22:30, cleared at 14:25:00. The fired email has no `alert_log` row, because the database it would be written to was down; the email went out, and the inbox shows it.
  - **Drill 1 rehearsal, the job's container killed at 14:58:06 while a feed ran:** fired at 14:58:25, cleared at 15:01:06 after the restart (`postmortems/postmortem.md`).
  - **Evening session, the job stopped since the afternoon:** the new scoreboard check fired at 21:22:39 (3 loaded batches waiting for the scoreboard, the oldest for 21,557 s) and cleared at 21:26:04, 2 minutes after the job restarted at 21:23:49. A true alarm: the board really was behind. It stayed quiet through the 500 and 160 steps and the Drill 2 rehearsal that followed (`alert_log`, rows 22 and 23).
- **Killing the alert by mistake is easy:** `docker compose kill spark` (or `stop`, `restart`) acts on every container made from the `spark` service, the alert included. The first Drill 1 attempt did exactly that, so the runbook says to name the job's container instead (section 2).
- In a flash sale that stays near the limit, on-call gets one email and a reminder every 15 minutes, not one a minute.
- It only knows about files that reached the folder. If the web team stops sending, nothing waits and nothing fires; a check on the time since the last file landed would cover that. It cannot report its own death; the runbook says how to check it is alive.

## What this survives

- **Tripled traffic:** yes; one folder listing and one query every 5 seconds.
- **A queue:** the raw check changes from files in a folder to lag, the newest message on the topic against the last offset the job has processed (ADR-006); the scoreboard and database checks are unchanged.
