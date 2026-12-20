# Post-mortem: rehearsal of Drill 1, the job killed mid-write

**Date of rehearsal:** 20 December 2026
**Kind:** planned rehearsal on the trial setup, before the instructor's unannounced drill
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

The job's container was killed while a feed was landing files and a batch was being written. The alert emailed 19 seconds later. Before restarting, `in_flight.py` named the batch that was in flight (batch 291, 2 files) and showed its write had never reached PostgreSQL. The restarted job wrote that batch once, and the reconciliation passed all 7 checks: no event lost, none counted twice. Data was not fresh for about 2 minutes.

The first attempt did not test the drill: `docker compose kill spark` also killed the alert and the feed, because they run in containers made from the same service. The runbook now says to name the job's container.

## Timeline (UTC)

Commands and their output are in `docs/evidence/drill1_rehearsal_2026-12-20.md`.


- **14:33** First attempt. A 4-minute feed (`cohort_1_drill1`) started in its own container.
- **14:35:08** `docker compose kill spark`. It killed three containers: the job's, the feed's and the alert's. `in_flight.py` found nothing in flight (batch 280 planned and committed), the feed had stopped with the kill, and the alert, being dead, sent nothing. The job was restarted at 14:36:19 and `reconcile.py` passed all 7 checks (3,423 files), but neither detection nor a kill during a write had been tested.
- **14:55** The alert was started again (`docker start kloudkart_alert`), and the job at 14:55:31.
- **14:57** Second attempt. A 4-minute feed (`cohort_1_drill1b`) started in its own container.
- **14:58:06** `docker kill kloud-kart-live-shopper-lab-spark-1`: only the job's container. `docker ps` showed the feed and the alert still running.
- **14:58:25** Alert email: raw data not fresh, 10 landed files waiting, the oldest for 30 s. **Detected 19 seconds after the kill.**
- **14:59** Container started again (`docker compose start spark`). `in_flight.py`: newest batch planned 291, newest committed 290, newest in the batch log 290. *Batch 291 was in flight, with 2 files: events_003443_20261220T145746.csv, events_003444_20261220T145749.csv. Its write never reached PostgreSQL.*
- **14:59:27** Job restarted. It ran batch 291 again with the same 2 files, then the files that had landed meanwhile.
- **About 15:00:30** `reconcile.py`, run while the feed was still writing: 5 checks passed, 2 failed (3,494 files landed but 3,503 read; 282,434 data lines but 283,107 read).
- **15:01:06** Alert email: raw data fresh again for 60 s, so fresh from about 15:00:06.
- **About 15:01:10** The feed finished (4 minutes).
- **15:04** `reconcile.py` again, the feed stopped: **all 7 checks passed.** 3,503 files landed and read; 283,107 rows read = 265,337 loaded + 16,272 duplicates + 1,498 quarantined; the tables hold exactly what the batch log says.

## Impact

- **Freshness:** files waited up to about 2 minutes, from about 14:57:55 (the oldest file at the alert) to about 15:00:06. Over the 30-second promise for about 2 minutes.
- **Data:** none lost, none counted twice (reconciliation, 15:04). The batch that was in flight wrote nothing before the kill, and wrote its rows once after the restart.
- **Scoreboard:** behind by the same 2 minutes, then caught up from its handover files; it never counted more than the raw table (check 6).

## Detection and recovery

- **Detected by:** the freshness alert, in its own container, 19 seconds after the kill: well inside its design of 30 seconds of waiting plus one 5-second check (ADR-004).
- **Recovered by:** runbook section 4, as written: start the container, run `in_flight.py`, restart the job, wait for the all-clear, reconcile. From the kill to the job running again: 1 minute 21 seconds.

## What the runbook got right

- **`in_flight.py` before the restart** answered the drill's question exactly: which files were in flight and whether their write had reached PostgreSQL.
- **The alert in its own container** kept watching while the job's container was dead, which is the case it was moved out for.
- **One transaction per batch** (ADR-001): the killed batch left nothing behind, so the restart could simply run it again.

## What it got wrong

- **`docker compose kill spark` kills more than the job.** The alert and any feed are started with `docker compose run` from the `spark` service, so Compose treats them as that service's containers. The runbook did not say this, and the drill's own instruction to kill the job's container, followed with Compose, silently killed the alert as well. In a real incident the same command, used to stop a stuck job, would leave nobody watching.
- **A reconciliation run while files still land can fail when nothing is wrong.** It lists the folders at one moment and reads the batch log at another, so files read or archived in between are counted on one side only. Section 4 said to wait for the feed to stop, but section 5's advice for this failure only said to wait 30 seconds.

## Contributing factors

- The alert and the job share one image and one Compose service, which keeps their settings in one place but makes Compose's service commands reach both.
- The job archives each batch's files after its next batch, so the folder listing changes while the reconciliation runs.

## Also found that day

The scoreboard alert fired three times before the rehearsal with nothing wrong (a start-up, a re-upload of only duplicates, a restart): it measured the time since the scoreboard last wrote, and a scoreboard with nothing new to read does not write. It now measures loaded events waiting for the scoreboard (ADR-004). During the rehearsal's restart it stayed quiet.

## Follow-up actions

- **Runbook, sections 2 and 4:** never `docker compose stop`, `kill` or `restart spark`; to stop or kill only the job, name its container; rehearse Drill 1 with `docker kill kloud-kart-live-shopper-lab-spark-1`. Owner: Irene Djagbley Abbey. Done 20 December 2026.
- **Runbook, section 5:** a failed "every landed file processed" or "rows read" check right after a feed means wait until the feed has stopped and rerun; it can even count more files read than landed. Owner: Irene Djagbley Abbey. Done 20 December 2026.
- **The alert as its own Compose service** (with the `alerts` profile), so that no command aimed at the job can reach it. Owner: Irene Djagbley Abbey. By 8 January 2027, after the trial's first week.
- **Post-mortem of the instructor's real Drill 1**, within a day of it, compared with this rehearsal. Owner: Irene Djagbley Abbey. Within a day of the drill.
