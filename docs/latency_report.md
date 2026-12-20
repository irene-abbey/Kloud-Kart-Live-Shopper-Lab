# Latency report: landed to queryable

## Target

A shopper event is queryable in PostgreSQL less than 30 seconds after its file lands in the folder, with no event lost or counted twice, also at three times today's traffic and in a flash sale.

**Result:** met. At the normal feed the worst delay was 11.3 seconds in the official run and 17.8 seconds on the final code; at tripled traffic with a flash sale on top, 12.5 seconds. The pipeline keeps up to 500 events a second (19 times today's feed; 25.9 seconds worst on the final code) and falls behind between 500 and 550, when the Spark container's 2 CPUs are full.

## Method

- **Machine:** the lab's Spark container, limited to 2 CPUs and 4 GB (`docker-compose.yml`), on a Windows laptop through Docker Desktop. Spark 4.1.3, Python 3.10.12, PostgreSQL 16. The generator ran inside the same container, so it shares the 2 CPUs.
- **What is measured:** every micro-batch of the raw query writes one `batch_log` row in the same transaction as its data: the landing time of the oldest and newest file in it (the file's modification time, read by Spark) and the commit time (PostgreSQL's clock at the end of the write). Delay = commit time minus the oldest file's landing time, so each batch reports its worst case. The `batch_latency` view computes it.
- **Runs, 16 December (the official run):** a clean start (empty tables and checkpoints), then a 10-minute normal feed (cohort `cohort_1`), a re-upload of 99 files, `reconcile.py`, and the load test (`load_test.py`), each step 2 minutes under its own cohort name so every event is new.
- **Runs, 20 December, on the final code:** a 5-minute normal feed (`cohort_1_final`), a re-upload of 49 of its files, the alert demonstration, the Drill 1 rehearsal, two more load-test steps (550 and 600), then in the evening a 10-minute step at 160, two 500 steps (the first started 45 seconds after the job, the second with the job running for 8 minutes), and the Drill 2 rehearsal (`postmortems/postmortem_drill2.md`). The generator ran in its own container this time, from the same image; `docker stats` recorded the containers' CPU and memory every 5 to 7 seconds through the last two steps.
- **Load test steps:** 160 events a second (today's 26, tripled, plus a flash sale's doubling), then 300, 500, 1,000. A step keeps up when its worst delay stays under 30 seconds and no file is left waiting when it ends.

## Results

### Normal feed and re-upload

- 129 batches; delay median 4.9 s, 95th percentile 9.5 s, worst 11.3 s.
- Rows: 23,233 read = 15,287 loaded + 7,858 duplicates skipped + 88 quarantined. `reconcile.py`: 7 checks passed.
- Re-upload of 7,676 rows: loaded rows, scoreboard total and quarantine unchanged; duplicates rose by exactly 7,676 (first proof run: 2,291 rows re-sent, same result).
- The scoreboard writes every 20 seconds, after the raw write, so it trails raw events by up to about 20 seconds more.

### Final code, 20 December

- **Normal feed:** 100 files, 7,918 rows. 58 batches; delay median 7.9 s, 95th percentile 13.9 s, worst 17.8 s (`docs/evidence/latency_2026-12-20.md`). Slower than 16 December's 11.3 s worst, but well under 30; the cause was not investigated.
- **Re-upload:** 49 files, 3,903 rows, all skipped as duplicates, 0 loaded or quarantined; loaded rows stayed at 254,573. `reconcile.py`: 7 checks passed (`docs/evidence/reupload_2026-12-20.md`).
- **Drill 1 rehearsal:** the job's container killed during a 4-minute feed; the batch in flight was rerun once on restart, and `reconcile.py` passed all 7 checks with 3,503 files and 283,107 rows accounted for (`postmortems/postmortem.md`).
- **After everything, including the load test:** 5,198 files and 421,204 rows read = 401,304 loaded + 17,663 duplicates + 2,237 quarantined; all 7 checks passed.

### Load test

- **160 events/s:** worst 12.5 s (median 8.8). Kept up.
- **160 events/s for 10 minutes (20 December, final code, `cohort_1_long_160`):** 96,002 rows in 87 batches; worst 22.5 s (median 13.0, 95th percentile 16.5). Kept up over five times as long as the 2-minute step, but with the worst delay nearly doubled from 12.5 s: batches took 5 to 12 s against the 5-second trigger, in line with the normal feed, which was also slower on the final code (17.8 s worst; cause not investigated) (`docs/evidence/load_test_2026-12-20.md`).
- **300 events/s:** worst 14.0 s (median 11.7). Kept up.
- **500 events/s:** worst 23.4 s (median 21.0). Kept up.
- **500 events/s again (20 December, final code, `cohort_1_load5_500`):** 60,008 rows in 13 batches; worst 25.9 s (median 19.3, 95th percentile 24.6). Kept up. An earlier try that evening (`cohort_1_load4_500`) started 45 seconds after the job, while the scoreboard was still reloading its saved state and catching up 3 batches left from the afternoon; its batches took 11 to 16 s and its worst delay was 31.8 s. It measures a cold start, not the pipeline, and is kept in the evidence file with that note.
- **550 events/s (20 December):** worst 30.9 s (median 26.1). Did not keep up, just; every row read by the end.
- **600 events/s (20 December):** worst 34.8 s (median 29.3). Did not keep up; every row read by the end.
- **1,000 events/s:** worst 89.8 s, 267 files still waiting. Did not keep up. The generator reached its asked-for rate at every step, so the limit is the pipeline, not the generator.
- **What ran out (20 December, 550 and 600):** the Spark container used up to 195% CPU, both of its 2 CPUs, with memory between 1.15 and 1.36 GB of 4 GB; PostgreSQL stayed under 37% of one CPU and 129 MB (`docs/evidence/load_test_stats_2026-12-20.txt`). A second record, `docs/evidence/load_test_stats_2026-12-20b.txt`, covers 21:24 to 21:47 that evening: the uncounted 500 step and the 10-minute 160 step, not the counted 500 step. Each batch alternated between both CPUs full (parsing and writing) and near idle (waiting for the next trigger).

### Freshness alert

- Job stopped on purpose at 08:54: the alert fired at 08:54:55 (oldest file waiting 31 s) and cleared at 08:55:42 once the restarted job caught up. Both emails reached the Mailpit inbox.
- During the first load test the delay hovered at the limit and the alert fired and cleared three times in two minutes. The all-clear rule was changed from 2 checks to 12 (one minute under the limit) so on-call gets one alert, not a stream (ADR-004).
- In the official 1,000 events/s step it fired at 10:00:12, as it should.
- On 20 December, on the final code: the scoreboard check fired at 21:22:39, as the evening session started, because 3 loaded batches had waited for the scoreboard since the job was stopped that afternoon (21,557 s), and cleared at 21:26:04, 2 minutes after the job restarted. Raw data fired and cleared with the job stopped, the database alert fired and cleared with PostgreSQL stopped, and raw data fired 19 s after the Drill 1 kill. The scoreboard check was changed that day after three false alarms (ADR-004).

## Before / after

The first load test broke at 500 events a second, and the job's log showed why: every round Spark lists the whole landing folder, and the listing grew with the folder. 262 files took 2.7 s to list; 1,260 files took 4 to 7 s, even in rounds with nothing new. At today's rate a day leaves about 28,800 files, so the 30-second target would break within hours at normal traffic.

The change: once a batch is committed, Spark moves its files to an archive folder (`cleanSource=archive`), so the landing folder holds only unprocessed files (`docs/improvement.md`).

- **500 events/s:** worst 35.0 s before, 23.4 s after. Failed before, keeps up after.
- **160 events/s:** worst 13.4 s before, 12.5 s after.
- **Breaking point:** between 160 and 500 before; between 500 and 550 after (narrowed on 20 December, and 500 kept up again on the final code).

## Caveats

- **Shared Windows folder.** The landing and checkpoint folders are Windows folders shared into the container, which list and move files slower than a disk inside Docker; on a server the same job would likely do better.
- **Archive moves.** 10 of about 190 scoreboard handover files could not be moved to the archive on the shared folder (and a few more on 20 December, logged as `Fail to move`). Harmless: they were already counted and are not read again. Every landing file archived without a failure.
- **CPU recorded only on 20 December.** On 16 December `docker stats` was taken after the load test, so the CPU peak of the 500 and 1,000 steps was not captured; the 550 and 600 steps of 20 December were recorded throughout.
- **One machine's clock.** Landing and commit times come from the same machine, so clock drift does not enter, but the numbers describe this laptop, not production.
- **Why the final code was slower, by part of each batch** (`jobs/sql/latency_breakdown.sql`, medians per load-test step). At 160 events a second the median delay rose from 8.8 s (16 December, table of 15,287 rows) to 13.0 s (20 December, 464,997 rows): 3.5 s of it before the write starts (7.5 to 11.0 s: waiting for the trigger, Spark listing and planning, an earlier batch still running), 0.7 s in the write (1.3 to 2.0 s, parsing and the PostgreSQL transaction), and 0.6 s more between batches (4.0 to 4.6 s, Spark's checkpoint and file-log writes). So the growth of the table costs under a second a batch; most of the slowdown is on Spark's side, before the write, on the shared Windows folder. At 500 events a second, with the job running, the medians did not slow: 19.3 s against 21.0 s (before the write 15.3 s both days; write 4.8 against 5.3 s). Which part of Spark's time grew (listing, planning or checkpoint writes) needs its per-batch progress report, not taken.
- **The first minutes after a start are slower.** A step started 45 seconds after the job ran 6 s worse than the same step on a running job (31.8 s against 25.9 s at 500 events a second), while the scoreboard reloaded its state. Every step counted above started with the job already running.
- **First round after a start.** The late-data cut-off only exists after the first round, so a few very late events are counted on the scoreboard right after a start (3 in the official run; ADR-003).
