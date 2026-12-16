# Kloud Kart live shopper pipeline (Lab 5B)

A streaming pipeline that loads Kloud Kart's shopper events into PostgreSQL within 30 seconds of each file landing, with no event lost or counted twice: malformed rows are quarantined with a reason, re-sent files change nothing, and a live scoreboard counts views, cart adds and purchases per category per minute. A freshness alert emails the on-call inbox when data falls behind.

**Results** (latency report): worst delay 11.3 s at the normal feed (median 4.9 s); 12.5 s at tripled traffic with a flash sale; keeps up to 500 events a second, 19 times today's feed. Re-uploads of 2,291 and 7,676 rows changed nothing.

## Deliverables

1. **Data diagnosis:** [`docs/data_findings.md`](docs/data_findings.md). Every problem in the feed, counted and ranked, reconciling to the rows sent.
2. **Pipeline:** [`jobs/stream_events.py`](jobs/stream_events.py) (the streaming job), [`jobs/clean.py`](jobs/clean.py) (every cleaning rule), [`jobs/sql/schema.sql`](jobs/sql/schema.sql) (tables).
3. **Latency and load test:** [`docs/latency_report.md`](docs/latency_report.md), from [`jobs/load_test.py`](jobs/load_test.py).
4. **Decision records:** [`docs/decisions/`](docs/decisions). ADR-001 writes in one transaction; ADR-002 duplicate safety; ADR-003 late data; ADR-004 the freshness alert; ADR-005 is Spark justified at this volume.
5. **Freshness alert:** [`jobs/freshness_alert.py`](jobs/freshness_alert.py).
6. **Reconciliation:** [`jobs/reconcile.py`](jobs/reconcile.py), run after every drill.
7. **Runbook:** [`runbooks/runbook.md`](runbooks/runbook.md). Post-mortems: [`postmortems/`](postmortems).
8. **Memo to Nana:** [`docs/memo_to_nana.md`](docs/memo_to_nana.md). **Improvement:** [`docs/improvement.md`](docs/improvement.md).

## Folder layout

- `docker-compose.yml`, `spark/Dockerfile`, `event_generator.py`, `.env.example`: the lab's bundle, unchanged.
- `jobs/`: the job and its scripts. `settings.py` holds every path, threshold and rule list in one place; `db.py` the database connection.
- `docs/`, `runbooks/`, `postmortems/`: the written deliverables.
- `landing/` and `checkpoints/` are created by the stack and kept out of Git.

## Setup

1. Docker Desktop with about 6 GB of memory free (Spark is limited to 2 CPUs and 4 GB).
2. Copy the settings and set a password in both password lines (never commit `.env`):
   ```
   Copy-Item .env.example .env
   ```
   Fill in `POSTGRES_PASSWORD` and `PGPASSWORD` with the same value.
3. Build and start, then create the tables:
   ```
   docker compose --profile alerts up -d --build
   Get-Content jobs\sql\schema.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   ```

## Running it

- **Start the containers:** `docker compose up -d` (add `--profile alerts` for the alert inbox).
- **Start the job** (leave the window open): `docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py`
- **Start the alert** (second window): `docker compose exec spark python3 /opt/kloudkart/jobs/freshness_alert.py`
- **Run the feed:** `docker compose exec spark python3 /opt/kloudkart/event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 10`
- **Access:** the database from your machine with `psql` on `localhost:5432` using the values in `.env`; the alert inbox at http://localhost:8025; Spark's own pages at http://localhost:4040.
- **Stop:** Ctrl+C in the job and alert windows; `docker compose stop` stops the containers and keeps the data. Never `docker compose down -v`, which deletes the database.

Everything else, including recovery and the scoreboard switch-over, is in the runbook.

## Testing

- **Reconciliation:** `docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py` proves every landed row is loaded once, skipped as a duplicate or quarantined, and that the scoreboard never counts more than raw.
- **Re-upload proof:** runbook, section 6. Counts before and after must match.
- **Load test:** `docker compose exec spark python3 /opt/kloudkart/jobs/load_test.py --rates 160,300,500,1000 --minutes 2`. Results go to the `load_test_results` table.
- **Code style:** `pip install -r requirements-dev.txt`, then `ruff check .` and `ruff format --check .` from the repository root (rules in `ruff.toml`).

Versions: Python and every library inside the Spark container are pinned in `.python-version` and `requirements.txt`, read from the container (`pip list --format=freeze`). Spark 4.1.3 and PostgreSQL 16 come from the image tags in `docker-compose.yml`.

## Tested on

- Official runs on 16 December 2026, on commit `82d783e`, from a clean start: a 10-minute feed (cohort `cohort_1`, 199 files, 15,557 rows), a re-upload of 99 files, `reconcile.py` (7 of 7 checks passed: 23,233 rows read = 15,287 loaded + 7,858 duplicates + 88 quarantined) and the load test at 160 to 1,000 events a second. Windows laptop, Docker Desktop, Spark container at 2 CPUs and 4 GB. Later commits add the scoreboard versioning for the Drill 2 switch-over and the documents; they do not change how events are loaded.
## Submission check

Checked with a repository linter built from AmaliTech's sloppiness reviews (`de-submission-gate`, `--lab de05`). Every failure was fixed except these, each explained:

- **No runner or stage order (S1):** this lab has one long-running streaming job, `jobs/stream_events.py`, not a sequence of stages; the runbook gives the start order of the job and the alert.
- **Rates without a low-count flag (C2):** the flagged files use rate to mean events per second in the load test and the generator, not a conversion rate.
- **No `runbooks/recovery.md` (L1):** the brief names the runbook `runbooks/runbook.md`.
- **Measurement file not found by name (Q8):** the measurements are in `docs/latency_report.md`, with the Target, Method, Results, Before / after and Caveats headings.
- **Dependencies not locked (X6):** `requirements.txt` is the Spark container's full `pip list --format=freeze` (7 packages); Spark itself comes from the pinned image.
- **Bundle files:** `event_generator.py`, `docker-compose.yml` and `spark/Dockerfile` are the lab's own and kept unchanged, so the flags on them (R8, P5, D4, DOC2, DOC4, DOC7, DOC15, X7, L3) stay; container limits stay at the brief's 2 CPUs and 4 GB.
- **Empty input check (D2):** `stream_events.py` skips empty batches and quarantines every row that fails a check before anything is written; the rules are in `jobs/clean.py`.