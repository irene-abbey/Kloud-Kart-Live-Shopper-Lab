# Drill 1 rehearsal, 20 December 2026: commands and output

Output copied from the terminal, commands as run in PowerShell (`postmortems/postmortem.md`).

## First attempt: `docker compose kill spark` (14:35:08 UTC)

```
[+] kill 3/3
 ✔ Container kloud-kart-live-shopper-lab-spark-1 Killed
 ✔ Container kloudkart_feed                      Killed
 ✔ Container kloudkart_alert                     Killed
```

`in_flight.py` after `docker compose start spark`:

```
Checkpoint /opt/kloudkart/checkpoints/raw_events: latest planned batch 280, latest committed 280; latest batch in batch_log 280.
Nothing was in flight. A restart starts the next batch with the files that have landed since.
```

Alerts sent since 14:33: none (the alert's container had been killed).

## Second attempt: `docker kill kloud-kart-live-shopper-lab-spark-1` (14:58:06 UTC)

A 4-minute feed (`cohort_1_drill1b`) was running in its own container from 14:57.

```
kloud-kart-live-shopper-lab-spark-1
```

`docker ps --format "table {{.Names}}\t{{.Status}}"` straight after:

```
NAMES                                    STATUS
kloudkart_feed                           Up About a minute
kloudkart_alert                          Up 3 minutes
kloudkart_analytics                      Up 34 minutes (healthy)
kloud-kart-live-shopper-lab-mailpit-1    Up About an hour (healthy)
kloud-kart-live-shopper-lab-redpanda-1   Up About an hour (healthy)
```

`in_flight.py` after `docker compose start spark`, before restarting the job:

```
Checkpoint /opt/kloudkart/checkpoints/raw_events: latest planned batch 291, latest committed 290; latest batch in batch_log 290.
Batch 291 was in flight, with 2 file(s): events_003443_20261220T145746.csv, events_003444_20261220T145749.csv
Its write never reached PostgreSQL: the transaction was rolled back or never began. A restart runs it again with the same files and writes it once.
```

Job restarted at 14:59:27 UTC.

Alerts sent since 14:57 (`export_evidence.py alerts`):

```
- 2026-12-20 14:58:25 UTC, raw data, fired, 30.3 s: 10 landed file(s) are not yet queryable; the oldest has waited 30 s, over the 30 s limit.
- 2026-12-20 15:01:06 UTC, raw data, cleared, 4.4 s: raw data: fresh again for 60 s.
```

`reconcile.py` at about 15:00:30, while the feed was still writing:

```
FAIL  every landed file processed                                  3494 files landed, 3503 read
FAIL  rows read = data lines in the files                          282434 data lines, 283107 read
PASS  rows read = loaded + duplicates + quarantined                283107 = 265337 + 16272 + 1498
PASS  shopper_events holds what was loaded                         265337 rows, 265337 loaded
PASS  quarantined_rows holds what was quarantined                  1498 rows, 1498 quarantined
PASS  scoreboard never counts more than raw                        0 minute(s) over
PASS  every scoreboard shortfall is an event over 30 minutes late  1006 event(s) short of 265337, 1012 late; scoreboard total 264331

5 passed, 2 failed.
```

`reconcile.py` at about 15:04, the feed stopped:

```
PASS  every landed file processed                                  3503 files landed, 3503 read
PASS  rows read = data lines in the files                          283107 data lines, 283107 read
PASS  rows read = loaded + duplicates + quarantined                283107 = 265337 + 16272 + 1498
PASS  shopper_events holds what was loaded                         265337 rows, 265337 loaded
PASS  quarantined_rows holds what was quarantined                  1498 rows, 1498 quarantined
PASS  scoreboard never counts more than raw                        0 minute(s) over
PASS  every scoreboard shortfall is an event over 30 minutes late  1006 event(s) short of 265337, 1012 late; scoreboard total 264331

7 passed, 0 failed.
```
