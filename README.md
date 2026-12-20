# Kloud Kart live shopper pipeline (Lab 5B)

A streaming pipeline that loads Kloud Kart's shopper events into PostgreSQL within 30 seconds of each file landing, with no event lost or counted twice: malformed rows are quarantined with a reason, re-sent files change nothing, and a live scoreboard counts views, cart adds and purchases per category per minute. A freshness alert emails the on-call inbox when data falls behind.

**Results** (latency report): worst delay 11.3 s at the normal feed in the official run (median 4.9 s) and 17.8 s on the final code (median 7.9 s); 12.5 s at tripled traffic with a flash sale; keeps up to 500 events a second, 19 times today's feed (25.9 s worst on the final code), and falls behind between 500 and 550 when the Spark container's 2 CPUs are full. Re-uploads of 2,291, 7,676 and 3,903 rows changed nothing. Rehearsals of Drill 1 and Drill 2 lost and doubled nothing; in Drill 2 a 5-minute scoreboard was rebuilt beside the live one, proven against it, switched to and switched back. Reading a queue instead (the stretch, ADR-006), the job read every one of 8,588 messages, and a replay onto the topic changed nothing.

## Deliverables

1. **Data diagnosis:** [`docs/data_findings.md`](docs/data_findings.md). Every problem in the feed, counted and ranked, reconciling to the rows sent; the counts come from [`docs/evidence/findings_counts.md`](docs/evidence/findings_counts.md).
2. **Pipeline:** [`jobs/stream_events.py`](jobs/stream_events.py) (the streaming job), [`jobs/clean.py`](jobs/clean.py) (every cleaning rule), [`jobs/sql/schema.sql`](jobs/sql/schema.sql) (tables).
3. **Latency and load test:** [`docs/latency_report.md`](docs/latency_report.md), from [`jobs/load_test.py`](jobs/load_test.py).
4. **Decision records:** [`docs/decisions/`](docs/decisions). ADR-001 writes in one transaction; ADR-002 duplicate safety; ADR-003 late data; ADR-004 the freshness alert; ADR-005 is Spark justified at this volume; ADR-006 reading a queue instead of the folder (the stretch).
5. **Freshness alert:** [`jobs/freshness_alert.py`](jobs/freshness_alert.py).
6. **Reconciliation:** [`jobs/reconcile.py`](jobs/reconcile.py), run after every drill; [`jobs/in_flight.py`](jobs/in_flight.py) names the batch a kill interrupted.
7. **Runbook:** [`runbooks/runbook.md`](runbooks/runbook.md). Post-mortems: [`postmortems/`](postmortems), with the Drill 2 rehearsal in [`postmortems/postmortem_drill2.md`](postmortems/postmortem_drill2.md) and the Drill 1 rehearsal in [`postmortems/postmortem.md`](postmortems/postmortem.md).
8. **Memo to Nana:** [`docs/memo_to_nana.md`](docs/memo_to_nana.md). **Improvement:** [`docs/improvement.md`](docs/improvement.md), a live "carts not converting" signal per category, tested by [`jobs/sql/test_conversion.sql`](jobs/sql/test_conversion.sql).
9. **Evidence:** [`docs/evidence/`](docs/evidence): the counts behind the data findings (from [`jobs/findings_evidence.py`](jobs/findings_evidence.py)), each run's batches, the load test and its CPU and memory readings, the alerts sent and the alert inbox (from [`jobs/export_evidence.py`](jobs/export_evidence.py)).

## Folder layout

- `docker-compose.yml`, `spark/Dockerfile`, `event_generator.py`, `.env.example`: the lab's bundle, unchanged except `.env.example`, where a stray `git status` typed onto its first line was removed (Compose's `.env` reader rejects it) and `COMPOSE_PROJECT_NAME` was added so container names do not depend on the folder name. The bundle publishes the database, Kafka and mail ports on all interfaces (`0.0.0.0`); kept for the trial on one laptop, they should bind to `127.0.0.1` on any shared machine.
- `jobs/`: the job and its scripts. `settings.py` holds every path, threshold and rule list in one place; `db.py` the database connection; `sql/` the tables and views, created by the job at start.
- `docs/`, `runbooks/`, `postmortems/`: the written deliverables.
- `landing/` and `checkpoints/` are created by the stack and kept out of Git.

## Setup

1. Docker Desktop with about 6 GB of memory free (Spark is limited to 2 CPUs and 4 GB).
2. Copy the settings and set a password in both password lines (never commit `.env`):
   ```
   Copy-Item .env.example .env
   ```
   Fill in `POSTGRES_PASSWORD` and `PGPASSWORD` with the same value.
3. Build and start. The job creates any missing table and view when it starts (`jobs/sql/schema.sql`; it never drops or empties anything):
   ```
   docker compose --profile alerts up -d --build
   ```

## Running it

- **Start the containers:** `docker compose up -d` (add `--profile alerts` for the alert inbox).
- **Start the job** (leave the window open): `docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py`
- **Start the alert,** in its own container so it outlives the job's: `docker compose run -d --no-deps --name kloudkart_alert spark python3 /opt/kloudkart/jobs/freshness_alert.py`
- **Run the feed:** `docker compose exec spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 10`
- **Access:** the database from your machine with `psql` on `localhost:5432` using the values in `.env`; the alert inbox at http://localhost:8025; Spark's own pages at http://localhost:4040.
- **Stop:** Ctrl+C in the job's window; `docker stop kloudkart_alert` for the alert; `docker compose stop` stops every container and keeps the data. To stop only the job's container, name it (`docker stop kloud-kart-live-shopper-lab-spark-1`): `docker compose stop spark` also stops the alert (runbook, section 2). Never `docker compose down -v`, which deletes the database.

Everything else, including recovery and the scoreboard switch-over, is in the runbook.

## Testing

- **Reconciliation:** `docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py` proves every landed row is loaded once, skipped as a duplicate or quarantined, and that the scoreboard never counts more than raw.
- **Re-upload proof:** runbook, section 6. Counts before and after must match.
- **Load test:** `docker compose exec spark python3 /opt/kloudkart/jobs/load_test.py --rates 160,300,500,1000 --minutes 2`. Results go to the `load_test_results` table; `export_evidence.py load-test` prints them.
- **The conversion signal:** `Get-Content jobs\sql\test_conversion.sql | docker compose exec -T db psql -U kloudkart -d kloudkart` runs inside a transaction it rolls back, and must show `carts not converting` from 23:57.
- **Code style:** `pip install -r requirements-dev.txt`, then `ruff check .` and `ruff format --check .` from the repository root (rules in `ruff.toml`).

Versions: Python and every library inside the Spark container are pinned in `.python-version` and `requirements.txt`, read from the container (`pip list --format=freeze`). Spark 4.1.3 and PostgreSQL 16 come from the image tags in `docker-compose.yml`. The stretch's generator also needs `kafka-python==3.0.11`, installed into the container only for that (runbook, section 9).

## Tested on

- Official runs on 16 December 2026, on commit `82d783e`, from a clean start: a 10-minute feed (cohort `cohort_1`, 199 files, 15,557 rows), a re-upload of 99 files, `reconcile.py` (7 of 7 checks passed: 23,233 rows read = 15,287 loaded + 7,858 duplicates + 88 quarantined) and the load test at 160 to 1,000 events a second. Windows laptop, Docker Desktop, Spark container at 2 CPUs and 4 GB. Later commits add the scoreboard versioning for the Drill 2 switch-over and the documents; they do not change how events are loaded.
- Final runs on 20 December 2026, on the code of this repository's last commits, which were applied but not yet committed while the runs took place: a 5-minute feed, a re-upload of 49 files, the alert demonstration, the Drill 1 rehearsal, the load test at 550 and 600 events a second, and the queue swap (ADR-006). `reconcile.py` passed after each (after the load test: 5,198 files and 421,204 rows). The alert's scoreboard check was changed at 14:31 that day, before the Drill 1 rehearsal (ADR-004).
- Evening runs on 20 December 2026, on the code committed together with these results (commit `505d72c`, message `fix: drill 2 rehearsal, load test reruns and review fixes`): the load test at 500 (twice; the first, 45 seconds after a start, is not counted) and at 160 for 10 minutes, the Drill 2 rehearsal (`postmortems/postmortem_drill2.md`), and `reconcile.py` at the end: 7 of 7 checks passed, 7,892 files and 645,845 rows read = 618,502 loaded + 23,890 duplicates + 3,453 quarantined. `batch_log`'s key was checked in the database as (query_name, query_id, batch_id). Then, on the code of the commit after it, Drill 2 again with a live feed, as version 3, including the switch back (`docs/evidence/drill2_rehearsal_2026-12-20.md`): both reconciliations passed, 696,660 events loaded.
- Laptop: 11th-generation Intel Core i7-1165G7, 4 cores and 8 threads, 23.7 GB, Docker Desktop on Windows; the Spark container at 2 CPUs and 4 GB.
