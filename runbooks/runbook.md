# Runbook: live shopper pipeline

For whoever is on call, starting cold. Every command runs in PowerShell in the repository folder. Commands that start with `docker compose exec spark` run inside the Spark container. The pipeline has three parts: the **job** (two streaming queries: raw events and scoreboard), the **freshness alert**, which runs in its own container so it keeps watching if the job's container dies, and the **database**. Nothing here deletes data unless a step says so and says why it is safe.

## 1. Start everything

1. Start the containers, including the mail inbox:
   ```
   docker compose --profile alerts up -d
   docker compose ps
   ```
   Wait until `db` shows healthy and `spark` and `mailpit` show running.
2. Start the alert in its own container (once; it keeps running in the background):
   ```
   docker compose run -d --no-deps --name kloudkart_alert spark python3 /opt/kloudkart/jobs/freshness_alert.py
   ```
   If it says the name is in use, it already exists: `docker start kloudkart_alert`.
3. In window 2, start the job and leave it running. It creates any missing table itself (`jobs/sql/schema.sql`; it never drops or empties anything):
   ```
   docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py
   ```
   Ready when it prints `Started raw_events (...) and scoreboard (...)`.
4. The inbox is at http://localhost:8025.

## 2. Stop and check health

- **Stop the job:** press Ctrl+C once in window 2. It prints `Stopping both queries.` and returns to the prompt. Progress is kept in `checkpoints/`; files that land while it is stopped wait in `landing/` and are read on restart.
- **Stop the alert:** `docker stop kloudkart_alert`. Start it again with `docker start kloudkart_alert`.
- **Never `docker compose stop spark`, `kill spark` or `restart spark`.** The alert and any feed run in containers made from the `spark` service, so those commands stop them too, silently (found in the Drill 1 rehearsal, `postmortems/postmortem.md`). To stop or kill only the job's container, name it: `docker stop kloud-kart-live-shopper-lab-spark-1`. The name comes from `COMPOSE_PROJECT_NAME` in `.env` (copied from `.env.example`), so it is the same whatever the repository's folder is called. `docker compose start spark` is safe: it starts only the job's container.
- **Is the alert alive?** `docker logs --tail 5 kloudkart_alert` shows its last messages; `docker ps --filter name=kloudkart_alert` shows it running.
- **Is it fresh?**
  ```
  docker compose exec db psql -U kloudkart -d kloudkart -c "select batch_id, files, rows_read, round(worst_latency_s,1) worst_s, committed_at from batch_latency where query_name='raw_events' order by batch_id desc limit 5"
  ```
  **Healthy:** a batch committed in the last few seconds and `worst_s` under 30. **Stuck:** the newest `committed_at` is more than a minute old while files are landing; the alert fires within 35 seconds of that. **Behind:** batches commit, but `worst_s` keeps rising and `files` per batch grows.

## 3. When an alert email arrives

The subject says which check: **raw data**, **scoreboard** or **database**. Each sends one email when it fires, a reminder every 15 minutes while it stays bad, and one all-clear after a calm minute.

- **Raw data not fresh** (files waiting more than 30 seconds):
  1. Look at window 2. An error printed there, or the prompt back, means the job stopped. Check the container too: `docker compose ps spark`.
  2. If the container is not running: `docker compose start spark`. If the job stopped: start it again (section 1, step 3). It continues from its checkpoint; nothing is lost.
  3. If the job runs but is slow: check the latest batches (section 2). Many files per batch and a rising delay mean more traffic than it can take; it catches up when traffic drops (tested to 500 events a second). Check `docker stats --no-stream` for the Spark container.
- **Scoreboard not fresh** (loaded events have waited more than 90 seconds for the scoreboard to count them): the scoreboard query stopped or is stuck. Restart the job (Ctrl+C, then section 1, step 3). The scoreboard catches up from its handover files; nothing is lost.
- **Database not reachable:** `docker compose ps db`. If it is not running: `docker compose start db`. The job stops on a database error (its query fails), so restart it once the database is back (section 1, step 3). Nothing is lost: the failed batch was never committed, and the restart runs it again.
- **Then, for every alert:** when it clears, run the reconciliation (section 5), and write down when it fired, what you found, what you did and when it cleared, for the post-mortem.

The alert cannot email about its own death. If no email has come during a known problem, check it is alive (section 2).

## 4. The job was killed mid-write (Drill 1)

A kill at any moment leaves each batch either fully written or not at all (ADR-001).

1. **Note the time.** Check window 2 for the error, and `docker compose ps` for the containers. The alert keeps running in its own container and will email about the files waiting. To rehearse this drill, kill only the job's container: `docker kill kloud-kart-live-shopper-lab-spark-1` (not `docker compose kill spark`, which also kills the alert; section 2).
2. **Bring the container back** if it is down: `docker compose start spark`.
3. **Before restarting the job, see what was in flight:**
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/in_flight.py
   ```
   It compares the newest batch Spark planned (`checkpoints/raw_events/offsets/`) with the newest it recorded as done (`checkpoints/raw_events/commits/`) and with the batch log, names the files of the batch that was in flight, and says which of two things happened: its write reached PostgreSQL before the kill (the restart will skip every row by its key), or it never did (the restart writes it once). Save the output for the post-mortem.
4. **Start the job again** (section 1, step 3). Do **not** delete `checkpoints/raw_events/`: it is how the job knows where it stopped (section 8).
5. **Wait until the alert clears,** or at least 30 seconds after the feed stops.
6. **Run the reconciliation** (section 5). All 7 checks must pass.

## 5. Prove nothing was lost or counted twice

With the feed stopped and the job caught up:
```
docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
```
It checks that every landed file was read, that rows read equal the lines in the files, that rows read = loaded + duplicates + quarantined, that the tables hold what the batch log says, and that the scoreboard never counts more than raw. It exits with an error if any check fails.

- **"every landed file processed" fails:** the job has not caught up yet, or the feed was still writing. A check run while files are landing or being archived can even count more files read than landed. Wait until the feed has stopped and 30 seconds more, and run it again (it passed on the second run in the Drill 1 rehearsal).
- **"rows read = data lines in the files" fails, with more lines than rows read:** a file was read while it was still being written (data findings, finding 12). Copy that file back into `landing/` under a new name (`events_<next number>_<time>.csv`); every row already loaded is skipped by its key and the missing ones load.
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

A change to how the scoreboard counts cannot reuse its checkpoint: the saved state no longer matches the query. It ships as a new scoreboard version with its own checkpoint and table, readers move over only once it is proven, and the raw query and its checkpoint are not touched. There are two routes, depending on the change.

**Route A: the same columns, counted differently** (another window length, a different late-data cut-off). The new version rebuilds the day from the handover files.

1. **Note the time and announce it.** The live board keeps showing the old version until step 7.
2. **Stop the job** (Ctrl+C in window 2). Files that land meanwhile wait; the alert may fire, which is expected. Then confirm no copy of the job is left; this must print nothing (two jobs on one checkpoint can plan the same batch):
   ```
   docker compose exec spark pgrep -af stream_events
   ```
3. **Make the code change** in `jobs/stream_events.py` or `jobs/settings.py`, and commit it.
4. **Put the history back for the new version.** Spark moved every counted handover file to the archive; the new version must read them all. Give the script the new version's number: it moves back the files that version has not counted, which for a new version is all of them:
   ```
   docker compose exec -e SCOREBOARD_VERSION=2 spark python3 /opt/kloudkart/jobs/restore_handover.py --dry-run
   docker compose exec -e SCOREBOARD_VERSION=2 spark python3 /opt/kloudkart/jobs/restore_handover.py
   ```
5. **Start the job as the new version**, here version 2 (its table `scoreboard_v2` and checkpoint `checkpoints/scoreboard_v2` are created for it). Add `-e SCOREBOARD_WINDOW="5 minutes"` or similar only if the change is in a setting:
   ```
   docker compose exec -e SCOREBOARD_VERSION=2 spark spark-submit /opt/kloudkart/jobs/stream_events.py
   ```
   Its first round reads every handover file and rebuilds the history, then it carries on live. On a full day (about 28,000 handover files on the shared Windows folder) that first round takes minutes, and raw loading waits behind it; use route B if the day is long.
6. **Prove the new version.** When the backlog has cleared:
   ```
   docker compose exec -e SCOREBOARD_VERSION=2 -e SCOREBOARD_WINDOW="5 minutes" spark python3 /opt/kloudkart/jobs/reconcile.py
   Get-Content jobs\sql\compare_scoreboard_versions.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   ```
   Give `reconcile.py` the same `SCOREBOARD_WINDOW` as the job, or it compares 1-minute raw counts with the new board's longer windows. All 7 checks must pass against `scoreboard_v2`. The comparison sums the old board into the new windows: every window must match, or be higher by no more than its own events over 30 minutes late (`bins_excess_unexplained` must be 0), which the old board left out (the query is written for a 5-minute change; edit its interval for another). Its total can be higher than the old board's by the very late events: the rebuild happens in one first round, before the late-data cut-off exists.
7. **Switch readers over in one statement**, then confirm:
   ```
   docker compose exec db psql -U kloudkart -d kloudkart -c "create or replace view scoreboard_live as select * from scoreboard_v2"
   docker compose exec db psql -U kloudkart -d kloudkart -c "select count(*), sum(views+cart_adds+purchases) from scoreboard_live"
   ```
   The old `scoreboard` table and its checkpoint stay as they are until the new version has run a full day, so the switch can be reversed by pointing the view back. The job never moves the view back on a restart.
8. **From now on** every start of the job must include `-e SCOREBOARD_VERSION=2`.
9. **To switch back** instead: point the view at `scoreboard` again (step 7, with `scoreboard`), stop version 2 and confirm it has stopped (step 2). Events that arrived while version 1 was stopped were counted by version 2, which archived their handover files, so version 1 would never see them: put them back for version 1 first (without `SCOREBOARD_VERSION`, the script moves only the files version 1 has not counted), then start the job without `SCOREBOARD_VERSION` and reconcile once it has caught up:
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --dry-run
   docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py
   ```
   Then return any restored handover files still in the handover folder to the archive. Version 2 archives them itself once it has counted them, but if it was stopped before that, version 1 skips them (already counted) yet lists them every round, which costs seconds each time (the log shows `Listed N file(s)`); `--back` moves only the files the running version's checkpoint has counted, and moves nothing if there are none:
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --back --dry-run
   docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --back
   ```

**Route B: new columns** (split by device, add revenue). The handover files hold only event id, time, type and category, so the new version cannot rebuild from them, and `scoreboard_live` cannot switch to a table of another shape with `create or replace`. History comes from the raw table instead, with one SQL statement, and the stream takes over from a cut-over minute.

1. Stop the job. Note the cut-over minute T: the current minute, rounded up.
2. Change the code: the handover file carries the new field (in `_write_accepted`), the scoreboard query groups by it, and the new table (`scoreboard_v2`, with its own key, for example `category, device, minute_start`) is created in `schema.sql`. The scoreboard counts only events at or after T (`event_time >= T`); commit.
3. Start the job as version 2 (as route A, step 5, without restoring the handover files).
4. Fill the minutes before T from the raw table, as full counts, safe to repeat:
   ```sql
   INSERT INTO scoreboard_v2 (category, device, minute_start, views, cart_adds, purchases)
   SELECT category, device, date_bin('1 minute', event_time, timestamptz '2000-01-01'),
          count(*) FILTER (WHERE event_type = 'view'), count(*) FILTER (WHERE event_type = 'cart_add'),
          count(*) FILTER (WHERE event_type = 'purchase')
   FROM shopper_events WHERE event_time >= date_trunc('day', T) AND event_time < T GROUP BY 1, 2, 3
   ON CONFLICT (category, device, minute_start) DO UPDATE SET views = EXCLUDED.views,
       cart_adds = EXCLUDED.cart_adds, purchases = EXCLUDED.purchases;
   ```
   Run it again 30 minutes after T, so events up to 30 minutes late for minutes before T are counted as well.
5. Prove it: for every minute, the new table's counts summed over the new column equal the old scoreboard's (before T) and the raw table's (after T, apart from events over 30 minutes late). Then point readers at it with a new view, `scoreboard_live_v2`, and tell the analysts; the old view stays until they have moved.

## 8. When a checkpoint may be deleted, and when not

A checkpoint is the job's memory of where it is. Deleting the wrong one does not lose events from the raw table, but it can make the scoreboard wrong.

- **Never delete `checkpoints/` as a whole.** It also holds the archive of processed feed files (`checkpoints/archive/`), the only copy of the source, and the scoreboard's handover files, the only way to rebuild the board.
- **Never delete anything while the job runs.**
- **Never delete the live scoreboard's checkpoint** (`checkpoints/scoreboard/`, or the current version's). The board replaces each minute's counts with what Spark holds; a new, empty state would write partial counts over full ones. Ship a new version instead (section 7).
- **The raw query's checkpoint** (`checkpoints/raw_events/`): only when it is damaged and the job cannot start, with the job stopped. Spark then reads every file still in `landing/` again (processed files are already archived); rows already loaded are skipped by their keys. Its batch numbers start again at 0. That once would have clashed with old handover files and left new events off the scoreboard; handover files now carry the query's id in their names, and `batch_log` keys each row by query name, query id and batch number, so a new numbering matches neither an old file nor an old log row. Run the reconciliation afterwards.
- **A retired scoreboard version's checkpoint** (for example `checkpoints/scoreboard/` after a full day on version 2): safe once readers have moved and the switch is not going to be reversed.

## 9. The queue swap: reading a topic instead of the folder

For the stretch only (ADR-006). The job reads the topic with the same rules and writes the same tables; its position in the topic is kept in its own checkpoint, `checkpoints/raw_events_kafka/`, and its batches appear in `batch_log` as `raw_events_kafka`.

1. Start the broker and create the topic (3 partitions):
   ```
   docker compose --profile kafka up -d
   docker compose exec redpanda rpk topic create shopper-events -p 3
   ```
2. Stop the folder job (Ctrl+C), then start the topic job:
   ```
   docker compose exec -e SOURCE=kafka spark spark-submit /opt/kloudkart/jobs/stream_events.py
   ```
3. Feed the topic. The generator needs the Kafka client once per container start:
   ```
   docker compose exec -u root spark pip install kafka-python==3.0.11
   docker compose exec spark python3 /opt/kloudkart/event_generator.py --cohort <cohort> --sink kafka --bootstrap redpanda:9092 --topic shopper-events --minutes 5
   ```
4. Check every message was read: the topic's message count is the sum of the partitions' high watermarks in `docker compose exec redpanda rpk topic describe shopper-events -p`, and must equal `select sum(rows_read) from batch_log where query_name = 'raw_events_kafka'`. Then run the reconciliation (section 5); it adds the topic's rows to its sums.

## 10. Where things are

- **Code:** `jobs/`; settings in `jobs/settings.py`; tables in `jobs/sql/schema.sql`.
- **Feed:** `landing/` holds unprocessed files; processed files move to `checkpoints/archive/landing/`. Archiving copies each file to another mount, so an archived file's modification time is when it was archived; the time it landed is kept in the tables (`landed_at`).
- **Progress:** `checkpoints/raw_events/` (or `raw_events_kafka/`), `checkpoints/scoreboard/` (or `scoreboard_v2/`), handover files in `checkpoints/accepted_events/`.
- **Tables:** `shopper_events`, `quarantined_rows`, `scoreboard` (read through `scoreboard_live`), `scoreboard_conversion` (cart adds against purchases, the improvement), `batch_log` and the `batch_latency` view, `alert_log`, `load_test_results`.
- **Never:** delete `checkpoints/` as a whole, run `docker compose down -v` (it deletes the database), or edit files in `landing/`.
