# Runbook: live shopper pipeline

For whoever is on call, starting cold. Every command runs in PowerShell in the repository folder. Commands that start with `docker compose exec spark` run inside the Spark container. The pipeline has three parts: the **job** (two streaming queries: raw events and scoreboard), the **freshness alert**, and the **database**. Nothing here deletes data.

## 1. Start everything

1. Start the containers, including the mail inbox:
   ```
   docker compose --profile alerts up -d
   docker compose ps
   ```
   Wait until `db` shows healthy and `spark` and `mailpit` show running.
2. Create the tables (safe to repeat; existing tables are left as they are):
   ```
   Get-Content jobs\sql\schema.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   ```
3. In window 2, start the job and leave it running:
   ```
   docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py
   ```
   Ready when it prints `Started raw_events (...) and scoreboard (...)`.
4. In window 3, start the alert and leave it running:
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/freshness_alert.py
   ```
5. The inbox is at http://localhost:8025.

## 2. Stop and check health

- **Stop the job:** press Ctrl+C once in window 2. It prints `Stopping both queries.` and returns to the prompt. Progress is kept in `checkpoints/`; files that land while it is stopped wait in `landing/` and are read on restart.
- **Stop the alert:** Ctrl+C in window 3.
- **Is it fresh?**
  ```
  docker compose exec db psql -U kloudkart -d kloudkart -c "select batch_id, files, rows_read, round(worst_latency_s,1) worst_s, committed_at from batch_latency where query_name='raw_events' order by batch_id desc limit 5"
  ```
  Healthy: a batch committed in the last few seconds and `worst_s` under 30.

## 3. When the freshness alert fires

The email says how many files are waiting and for how long.

1. **Look at window 2.** An error printed there, or the prompt back, means the job stopped.
2. **If the job stopped:** start it again (section 1, step 3). It continues from its checkpoint; nothing is lost.
3. **If the job runs but is slow:** check the latest batches (section 2). Many files per batch and rising delay means more traffic than it can take; it catches up when traffic drops (tested to 500 events a second). Check `docker stats --no-stream` for the Spark container's memory.
4. **When it clears** (one calm minute later, by email), run the reconciliation (section 5).
5. **Write down** when it fired, what you found, what you did and when it cleared, for the post-mortem.

## 4. The job was killed mid-write (Drill 1)

A kill at any moment leaves each batch either fully written or not at all (ADR-001).

1. Note the time. Check window 2 for the error.
2. Make sure the container is running: `docker compose ps`. If `spark` is not running: `docker compose start spark`.
3. Start the job again (section 1, step 3). Do **not** delete `checkpoints/`: it is how the job knows where it stopped.
4. Wait until the alert clears, or at least 30 seconds after the feed stops.
5. Run the reconciliation (section 5). All 7 checks must pass.

## 5. Prove nothing was lost or counted twice

With the feed stopped and the job caught up:
```
docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
```
It checks that every landed file was read, that rows read equal the lines in the files, that rows read = loaded + duplicates + quarantined, that the tables hold what the batch log says, and that the scoreboard never counts more than raw. It exits with an error if any check fails.

- **"every landed file processed" fails:** the job has not caught up yet. Wait 30 seconds and run it again.
- **Any other check fails:** stop the feed, keep the job running, save the output, and do not restart anything until the cause is found. Raise it with the data engineering owner.

The scoreboard is short of raw by the events more than 30 minutes late; that is the rule (ADR-003), and check 7 confirms every shortfall is one of them. Right after a start, a few very late events are counted on the board before the cut-off exists.

## 6. A whole afternoon was re-sent

Nothing to do: the event_id key makes every repeat a skipped duplicate (ADR-002). To prove it, note the totals before, then after the files are read:
```
docker compose exec db psql -U kloudkart -d kloudkart -c "select (select count(*) from shopper_events) events, (select sum(views+cart_adds+purchases) from scoreboard_live) scoreboard, (select count(*) from quarantined_rows) quarantined"
```
All three must be unchanged. Then run the reconciliation (section 5). To rehearse it, re-send processed files from the archive:
```
docker compose exec spark python3 /opt/kloudkart/event_generator.py --replay /opt/kloudkart/checkpoints/archive/landing/opt/kloudkart/landing --out /opt/kloudkart/landing
```

## 7. Shipping a scoreboard change that breaks the checkpoint (Drill 2)

A change to how the scoreboard counts (a new grouping, another window length) cannot reuse its checkpoint: the saved state no longer matches the query. The change ships as a new scoreboard version, with its own checkpoint and table, rebuilt from the start, and readers move over only once it is proven. The raw query and its checkpoint are not touched.

1. **Note the time and announce it.** The live board keeps showing the old version until step 7.
2. **Stop the job** (Ctrl+C in window 2). Files that land meanwhile wait; the alert may fire, which is expected.
3. **Make the code change** in `jobs/stream_events.py` or `jobs/settings.py`, and commit it.
4. **Put the history back for the new version.** Spark moved every counted handover file to the archive; the new version must read them all:
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --dry-run
   docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py
   ```
5. **Start the job as the new version**, here version 2 (its table `scoreboard_v2` and checkpoint `checkpoints/scoreboard_v2` are created for it). Add `-e SCOREBOARD_WINDOW="5 minutes"` or similar only if the change is in a setting:
   ```
   docker compose exec -e SCOREBOARD_VERSION=2 spark spark-submit /opt/kloudkart/jobs/stream_events.py
   ```
   Its first round reads every handover file and rebuilds the whole history, then it carries on live.
6. **Prove the new version.** When the backlog has cleared:
   ```
   docker compose exec -e SCOREBOARD_VERSION=2 spark python3 /opt/kloudkart/jobs/reconcile.py
   ```
   All 7 checks must pass against `scoreboard_v2`. Its total can be higher than the old board's by the very late events: the rebuild happens in one first round, before the late-data cut-off exists.
7. **Switch readers over in one statement**, then confirm:
   ```
   docker compose exec db psql -U kloudkart -d kloudkart -c "begin; drop view scoreboard_live; create view scoreboard_live as select * from scoreboard_v2; commit;"
   docker compose exec db psql -U kloudkart -d kloudkart -c "select count(*), sum(views+cart_adds+purchases) from scoreboard_live"
   ```
   The old `scoreboard` table and its checkpoint stay as they are until the new version has run a full day, so the switch can be reversed by pointing the view back.
8. **From now on** every start of the job must include `-e SCOREBOARD_VERSION=2`.

## 8. Where things are

- **Code:** `jobs/`; settings in `jobs/settings.py`; tables in `jobs/sql/schema.sql`.
- **Feed:** `landing/` holds unprocessed files; processed files move to `checkpoints/archive/landing/`.
- **Progress:** `checkpoints/raw_events/`, `checkpoints/scoreboard/` (or `scoreboard_v2/`), handover files in `checkpoints/accepted_events/`.
- **Tables:** `shopper_events`, `quarantined_rows`, `scoreboard` (read through `scoreboard_live`), `batch_log` and the `batch_latency` view, `alert_log`, `load_test_results`.
- **Never:** delete `checkpoints/` while the job should continue, run `docker compose down -v` (it deletes the database), or edit files in `landing/`.
