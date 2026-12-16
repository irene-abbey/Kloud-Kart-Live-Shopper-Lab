# Latency report: landed to queryable

## Target

A shopper event is queryable in PostgreSQL less than 30 seconds after its file lands in the folder, with no event lost or counted twice, also at three times today's traffic and in a flash sale.

**Result:** met. At the normal feed the worst delay was 11.3 seconds; at tripled traffic with a flash sale on top, 12.5 seconds. The pipeline keeps up to 500 events a second (19 times today's feed) and falls behind somewhere between 500 and 1,000.

## Method

- **Machine:** the lab's Spark container, limited to 2 CPUs and 4 GB (`docker-compose.yml`), on a Windows laptop through Docker Desktop. Spark 4.1.3, Python 3.10.12, PostgreSQL 16. The generator ran inside the same container, so it shares the 2 CPUs.
- **What is measured:** every micro-batch of the raw query writes one `batch_log` row in the same transaction as its data: the landing time of the oldest and newest file in it (the file's modification time, read by Spark) and the commit time (PostgreSQL's clock at the end of the write). Delay = commit time minus the oldest file's landing time, so each batch reports its worst case. The `batch_latency` view computes it.
- **Runs:** a clean start (empty tables and checkpoints), then a 10-minute normal feed (cohort `cohort_1`), a re-upload of 99 files, `reconcile.py`, and the load test (`load_test.py`), each step 2 minutes under its own cohort name so every event is new.
- **Load test steps:** 160 events a second (today's 26, tripled, plus a flash sale's doubling), then 300, 500, 1,000. A step keeps up when its worst delay stays under 30 seconds and no file is left waiting when it ends.

## Results

### Normal feed and re-upload

- 129 batches; delay median 4.9 s, 95th percentile 9.5 s, worst 11.3 s.
- Rows: 23,233 read = 15,287 loaded + 7,858 duplicates skipped + 88 quarantined. `reconcile.py`: 7 checks passed.
- Re-upload of 7,676 rows: loaded rows, scoreboard total and quarantine unchanged; duplicates rose by exactly 7,676 (first proof run: 2,291 rows re-sent, same result).
- The scoreboard writes every 20 seconds, after the raw write, so it trails raw events by up to about 20 seconds more.

### Load test

- **160 events/s:** worst 12.5 s (median 8.8). Kept up.
- **300 events/s:** worst 14.0 s (median 11.7). Kept up.
- **500 events/s:** worst 23.4 s (median 21.0). Kept up.
- **1,000 events/s:** worst 89.8 s, 267 files still waiting. Did not keep up. The generator reached its asked-for rate at every step, so the limit is the pipeline, not the generator.

### Freshness alert

- Job stopped on purpose at 08:54: the alert fired at 08:54:55 (oldest file waiting 31 s) and cleared at 08:55:42 once the restarted job caught up. Both emails reached the Mailpit inbox.
- During the first load test the delay hovered at the limit and the alert fired and cleared three times in two minutes. The all-clear rule was changed from 2 checks to 12 (one minute under the limit) so on-call gets one alert, not a stream (ADR-004).
- In the official 1,000 events/s step it fired at 10:00:12, as it should.

## Before / after

The first load test broke at 500 events a second, and the job's log showed why: every round Spark lists the whole landing folder, and the listing grew with the folder. 262 files took 2.7 s to list; 1,260 files took 4 to 7 s, even in rounds with nothing new. At today's rate a day leaves about 28,800 files, so the 30-second target would break within hours at normal traffic.

The change: once a batch is committed, Spark moves its files to an archive folder (`cleanSource=archive`), so the landing folder holds only unprocessed files (`docs/improvement.md`).

- **500 events/s:** worst 35.0 s before, 23.4 s after. Failed before, keeps up after.
- **160 events/s:** worst 13.4 s before, 12.5 s after.
- **Breaking point:** between 160 and 500 before; between 500 and 1,000 after.

## Caveats

- **Shared Windows folder.** The landing and checkpoint folders are Windows folders shared into the container, which list and move files slower than a disk inside Docker; on a server the same job would likely do better.
- **Archive moves.** 10 of about 190 scoreboard handover files could not be moved to the archive on the shared folder. Harmless: they were already counted and are not read again. Every landing file archived without a failure.
- **CPU not recorded under load.** `docker stats` was taken after the load test: Spark at 7.8% CPU and 1.25 of 4 GB memory. Memory stayed far from the limit; the CPU peak during the 500 and 1,000 steps was not captured.
- **One machine's clock.** Landing and commit times come from the same machine, so clock drift does not enter, but the numbers describe this laptop, not production.
- **First round after a start.** The late-data cut-off only exists after the first round, so a few very late events are counted on the scoreboard right after a start (3 in the official run; ADR-003).
