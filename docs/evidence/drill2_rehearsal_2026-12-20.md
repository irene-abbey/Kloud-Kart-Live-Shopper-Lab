# Drill 2 rehearsal, 20 December 2026: commands and output

Route A of runbook section 7: the scoreboard's window changed from 1 minute to 5 minutes, shipped as scoreboard version 2 and proven against version 1. Output copied from the terminal, commands as run in PowerShell (`postmortems/postmortem_drill2.md`). Times are UTC.

## Start time and the handover files (21:48)

```
PS> $d2 = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss"); $d2
2026-12-20 21:48:13
PS> docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --dry-run
Would move 465 handover file(s) back to /opt/kloudkart/checkpoints/accepted_events; 0 already there.
PS> docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py
Moved 465 handover file(s) back to /opt/kloudkart/checkpoints/accepted_events; 0 already there.
```

The version 1 job was still running (runbook step 2 not done). From 21:49:44 its log showed, every round:

```
WARN FileStreamSource: Listed 465 file(s) in 4044 ms
```

`scoreboard_v2` was checked three times before version 2 started, and was empty each time:

```
 rows | total
------+-------
    0 |
```

## Version 2 started (21:51:50)

```
PS> docker compose exec -e SCOREBOARD_VERSION=2 -e SCOREBOARD_WINDOW="5 minutes" spark spark-submit /opt/kloudkart/jobs/stream_events.py
Started raw_events (b98164e2-0dae-4b9f-b093-8d6083ca19e8) and scoreboard (7b9c7111-9ce8-49e1-b743-318b73e2e185). Ctrl+C to stop.
26/12/20 21:52:08 WARN FileStreamSource: Listed 465 file(s) in 4937 ms
26/12/20 21:52:42 WARN ProcessingTimeExecutor: Current batch is falling behind. The trigger interval is 20000 milliseconds, but spent 38962 milliseconds
```

The raw query kept its id (`b98164e2`); the scoreboard got a new one (`7b9c7111`, version 1's is `75952ec7`). The first round, which read all 465 handover files, took 39 seconds. The version 1 job was stopped with Ctrl+C after 21:52:44, so both jobs ran for about 55 seconds. No feed was running, so neither raw query had files to load.

## Proof (about 21:53 to 21:56)

```
PS> docker compose exec -e SCOREBOARD_VERSION=2 -e SCOREBOARD_WINDOW="5 minutes" spark python3 /opt/kloudkart/jobs/reconcile.py
PASS  every landed file processed                                  7137 files landed, 7137 read
PASS  rows read = data lines in the files                          577249 data lines, 577249 read
PASS  rows read = loaded + duplicates + quarantined                585837 = 559454 + 23244 + 3139
PASS  shopper_events holds what was loaded                         559454 rows, 559454 loaded
PASS  quarantined_rows holds what was quarantined                  3139 rows, 3139 quarantined
PASS  scoreboard never counts more than raw                        0 minute(s) over
PASS  every scoreboard shortfall is an event over 30 minutes late  0 event(s) short of 559454, 2145 late; scoreboard total 559454

7 passed, 0 failed.
PS> Get-Content jobs\sql\compare_scoreboard_versions.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
 bins | bins_equal | bins_new_higher | bins_new_lower | bins_only_new | bins_only_old | old_total | new_total
------+------------+-----------------+----------------+---------------+---------------+-----------+-----------
 1114 |        155 |              23 |              0 |           936 |             0 |    557320 |    559454
```

Version 2 counts every loaded event. No 5-minute bin is lower than version 1 summed into the same bin, and no bin exists only in version 1. The 2,134 extra events (559,454 − 557,320) sit in 23 higher bins and 936 bins that version 1 never filled: they are events over 30 minutes late, which version 1 left out. The reconciliation counts 2,145 such events, so all 2,134 fit within them. Version 2 counted them because its first round rebuilt the history before any late-data cut-off existed.

## Switch and switch back

```
PS> docker compose exec db psql -U kloudkart -d kloudkart -c "create or replace view scoreboard_live as select * from scoreboard_v2" -c "select count(*), sum(views+cart_adds+purchases) from scoreboard_live"
CREATE VIEW
 count |  sum
-------+--------
  1114 | 559454
PS> docker compose exec db psql -U kloudkart -d kloudkart -c "create or replace view scoreboard_live as select * from scoreboard" -c "select count(*), sum(views+cart_adds+purchases) from scoreboard_live"
CREATE VIEW
 count |  sum
-------+--------
   737 | 557320
```

## Version 1 restarted (21:57:00) and reconciled

```
PS> docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py
Started raw_events (b98164e2-0dae-4b9f-b093-8d6083ca19e8) and scoreboard (75952ec7-b0f0-48b9-9c2d-0af3a208ea95). Ctrl+C to stop.
PS> docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
PASS  every landed file processed                                  7137 files landed, 7137 read
PASS  rows read = data lines in the files                          577249 data lines, 577249 read
PASS  rows read = loaded + duplicates + quarantined                585837 = 559454 + 23244 + 3139
PASS  shopper_events holds what was loaded                         559454 rows, 559454 loaded
PASS  quarantined_rows holds what was quarantined                  3139 rows, 3139 quarantined
PASS  scoreboard never counts more than raw                        0 minute(s) over
PASS  every scoreboard shortfall is an event over 30 minutes late  2134 event(s) short of 559454, 2145 late; scoreboard total 557320

7 passed, 0 failed.
```

Version 1 did not count the 465 restored files a second time (its total is unchanged at 557,320): Spark skips files its checkpoint has already counted. It does list them every round, though.

## Restored files afterwards (about 22:17)

The version 2 job was stopped with Ctrl+C later (time not recorded); before the 500 step at about 22:05, `pgrep` showed one job:

```
PS> docker compose exec spark pgrep -af stream_events
21700 /opt/java/openjdk/bin/java ... org.apache.spark.deploy.SparkSubmit /opt/kloudkart/jobs/stream_events.py
21752 python3 /opt/kloudkart/jobs/stream_events.py
PS> docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --back --dry-run
Would move 0 counted handover file(s) back to the archive; 0 left for scoreboard.
```

The handover folder was empty: version 2 had archived the 465 files after counting them. (The first `--back` run, before a fix, stopped on Spark's binary checksum files in the checkpoint's log folder.)

## Rerun with a live feed (22:42 to about 23:30), as version 3

An 8-minute feed (`cohort_1_drill2`) started at 22:42:08 in its own container. Version 3 (5-minute windows, its own table and checkpoint) was used so the rebuild started from nothing. The version 1 job was found already stopped at 22:43:05 (`pgrep` printed nothing), so files waited from then until version 3 started.

```
PS> docker compose exec -e SCOREBOARD_VERSION=3 spark python3 /opt/kloudkart/jobs/restore_handover.py
Moved 478 handover file(s) back to /opt/kloudkart/checkpoints/accepted_events for scoreboard_v3; 0 already there; 0 already counted by it, left in the archive.
PS> docker compose exec -e SCOREBOARD_VERSION=3 -e SCOREBOARD_WINDOW="5 minutes" spark python3 /opt/kloudkart/jobs/reconcile.py
PASS  every landed file processed                                  9680 files landed, 9680 read
PASS  rows read = loaded + duplicates + quarantined                791225 = 696660 + 90524 + 4041
PASS  every scoreboard shortfall is an event over 30 minutes late  308 event(s) short of 696660, 2677 late; scoreboard total 696352
7 passed, 0 failed.
PS> (view switched to scoreboard_v3: 1186 rows, 696352; switched back to scoreboard: 829 rows, 616144)
```

Switching back, version 1 had missed every event that arrived while it was stopped: version 3 had counted their handover files and archived them. `restore_handover.py` now moves back only the files the named version has not counted:

```
PS> docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py
Moved 15 handover file(s) back to /opt/kloudkart/checkpoints/accepted_events for scoreboard; 0 already there; 478 already counted by it, left in the archive.
PS> docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
PASS  every landed file processed                                  9680 files landed, 9680 read
PASS  every scoreboard shortfall is an event over 30 minutes late  2666 event(s) short of 696660, 2677 late; scoreboard total 693994
7 passed, 0 failed.
```

Version 1 caught up from 616,144 to 693,994 events, short only by events over 30 minutes late. The per-bin comparison against version 3 was first run with a fault in the query (it read `scoreboard_v2` whatever version was named); that result, identical to version 2's, is not counted. Rerun with the fixed query at 23:39, after version 1 had caught up:

```
PS> Get-Content jobs\sql\compare_scoreboard_versions.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v new_board=scoreboard_v3
 bins | bins_equal | bins_new_higher | bins_new_lower | bins_only_new | bins_excess_unexplained | bins_only_old | old_total | new_total
------+------------+-----------------+----------------+---------------+-------------------------+---------------+-----------+-----------
 1185 |        197 |              29 |              0 |           959 |                       0 |             0 |    693993 |    696351
```

No 5-minute bin is lower in version 3, none exists only in version 1, and every higher bin is higher by no more than its own events over 30 minutes late: the switch-over, with the feed running, skipped and doubled nothing. Raw data alerts fired at 22:32:45 and 22:36:29 while no job was running (`alert_log` rows 24 and 25).
