# ADR-005: Is Spark justified at this volume? No: a single process would do Kloud Kart's job, today and at three times it

**Status:** accepted; revised on 20 December 2026 with the breaking point narrowed, the brief's own volume reconciled with the feed's, and what Spark actually does here named

**Date:** 16 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

Nana asked whether Kloud Kart has "big data". Every figure below was measured in the lab's Spark container, limited to 2 CPUs and 4 GB, on a laptop with an 11th-generation Intel Core i7-1165G7 (4 cores, 8 threads) and 23.7 GB of memory, through Docker Desktop on Windows (`docs/latency_report.md`; the load-test rows are in `docs/evidence/load_test_2026-12-20.md`, and the container's CPU and memory during the last two steps in `docs/evidence/load_test_stats_2026-12-20.txt`).

### How much traffic there is: the brief and the feed disagree

- **The feed as simulated:** one file of 40 to 120 rows every 3 seconds, about **26 events a second** (load-test step 1: asked 26, achieved 26). In the official 10-minute run, 448 of the 15,557 rows were purchases: about 0.75 purchases a second, roughly **64,500 a day**.
- **The brief:** "roughly 4,000 orders a day". At the feed's ratio of about 35 events per purchase, that is about 139,000 events a day, **about 1.6 events a second**: the simulator runs about 16 times hotter than the business it describes.
- **Decision:** size against the simulator's 26 events a second, not the brief's 1.6. The simulator is the web team's model of their own production feed, and over-sizing by 16 is cheap where under-sizing would break the trial. The cost if wrong: a system bigger than the business needs, which is this ADR's conclusion anyway.

### What a flash sale on tripled traffic means

The brief says a flash sale "doubles a normal day's traffic in a two-hour window". It reads two ways:

- **Reading 1, twice the normal rate for two hours.** The generator's own `--flash-sale` makes batches 1.8 to 2.4 times larger, so the web team's model is this one. Tripled plus a flash sale: 26 × 3 × 2 ≈ **160 events a second**.
- **Reading 2, a whole extra day's traffic inside two hours,** 13 times the average rate (24 hours squeezed into 2, plus the normal traffic). Tripled plus a flash sale: 26 × 3 × 13 ≈ **1,000 events a second** at the simulator's rate; 1.6 × 3 × 13 ≈ 62 at the brief's.
- **Decision:** reading 1, the web team's model. Under reading 2 at the simulator's rate, the pipeline is at its breaking point (below), so this ADR says what that reading would need.

### The load test

Each step ran the generator at the asked rate for 2 minutes under its own cohort (every event new), then waited 45 seconds for the job to drain (`jobs/load_test.py`). A step keeps up when its worst landed-to-queryable delay stays under 30 seconds and no file is left waiting.

- **16 December:** 26 events a second, worst delay 7.5 s; 80, 9.8 s; 160, 13.4 s; all kept up. 500 failed (worst 35.0 s) before processed files were moved out of the landing folder (latency report, Before / after); after that change, 160 took 12.5 s, 300 took 14.0 s and **500 took 23.4 s: kept up**. 1,000 did not: worst 89.8 s, with 267 files still waiting when the step ended.
- **20 December, to narrow the break:** **550 events a second, worst 30.9 s; 600, worst 34.8 s.** Neither kept up, though both read every row by the end, so the job falls behind gradually rather than failing.
- **20 December evening, final code, conditions:** the job running (500 step: 8 minutes after its start; an earlier try 45 seconds after a start ran at 31.8 s worst and is not counted), no feed, the laptop otherwise idle apart from Docker Desktop. **500 events a second, worst 25.9 s: kept up**, 2.5 s slower than on 16 December. **160 events a second held for 10 minutes: worst 22.5 s**, against 12.5 s for 2 minutes on 16 December. The final code is slower at every rate measured: the normal feed's worst delay rose from 11.3 s to 17.8 s. The cause was not investigated; the breaking point is still between 500 and 550 (`docs/evidence/load_test_2026-12-20.md`).
- **What ran out:** during the 550 and 600 steps the Spark container used up to 195% CPU, both of its 2 CPUs full, while its memory stayed between 1.15 and 1.36 GB of 4 GB. PostgreSQL never went above 37% of one CPU and 129 MB. The limit is the Spark container's CPU, not memory and not the database.

### What Spark actually does in this job

The raw query collects each micro-batch to the driver (`write_raw` calls `collect()`) and writes it with one PostgreSQL connection: COPY into a temporary table, then one INSERT ... SELECT, in Python. So for raw events Spark is a **file tracker** (which files are new, kept in its checkpoint) and a scheduler, not a parallel engine: the parsing rules run in Spark, the writing does not. Its one real service is the scoreboard: a windowed count per category and minute, with a 30-minute watermark and its state kept in the checkpoint across restarts. Most of each batch's 5 seconds is fixed cost: listing the folder, planning the job, starting tasks.

## Decision

**Spark is not justified by Kloud Kart's volume, today or at three times it.** A single Python process would do the same job: every few seconds, list new files, parse them with the same rules, write them with the same keyed inserts in one transaction, and record processed files in a table as its checkpoint. Duplicate safety, quarantine, the batch log, the alert and the reconciliation all live in PostgreSQL keys and tables, not in Spark, so they carry over unchanged. The scoreboard becomes one SQL upsert per batch of the accepted rows' counts, and the late-data rule a SQL condition.

**For the trial, the Spark job stays:** it is built, proven against every guarantee, and the fashion sale is five weeks away; changing the engine now is risk without benefit. The switch is recommended after the sale, once the simple loader has been measured.

## Alternatives considered

- **The simple loader, given a fair hearing.** At today's 26 events a second it parses about 80 rows every 3 seconds. Its writing would be the same code as Spark's write path (one transaction per batch, keyed inserts), and it would need a fraction of the memory (Spark held at most 1.36 GB of 4 GB under load). Its parsing would not: in this pipeline the parsing runs in Spark's JVM on both CPUs, and a loader in plain Python would do it on one core, likely several times slower per row. So its ceiling is not known and may be well below Spark's 500 events a second; at today's 26 and at 160 (tripled traffic with a flash sale) it has a wide margin either way. What it costs: the scoreboard's window and late-data handling written by hand in SQL, and its own record of processed files. Not built or measured; the verdict below rests on the volumes it would have to carry, not on its speed.
- **Spark, as built.** Proven to 500 events a second on 2 CPUs with every guarantee. Earns its cost only where one process cannot: spreading parsing and writing over several machines, reading many queue partitions in parallel, or keeping large windowed state.
- **A cluster.** Not considered further: nothing measured approaches one machine's limit at the volumes in question.

## Consequences

- The verdict follows the numbers: today's feed uses about 5% of what one 2-CPU container can take (26 of about 500 events a second), and tripled traffic with a flash sale (reading 1) about a third (160 of 500).
- **The volume at which the answer flips:** not a rate on this laptop. Spark broke between 500 and 550 events a second on 2 CPUs, with both CPUs full. More CPUs would raise that, but by an amount not measured: parsing runs in Spark's tasks on every CPU, while each batch's write runs in one Python process on the driver, which more CPUs do not speed up. The answer flips when the work must spread across machines: past what one process can parse and write (a few thousand events a second on ordinary hardware, an estimate), or when a queue with many partitions has to be read in parallel. Under reading 2 of the flash sale at the simulator's rate (about 1,000 events a second at triple), Kloud Kart would be there, and then Spark with the write spread across its workers (`foreachPartition` instead of `collect()`) is the simpler choice, not the heavier one.
- **What would settle it:** the simple loader run at the same load-test steps.

## What this survives

- **Tripled traffic:** yes for Spark, measured at 160 events a second (reading 1); expected for the simple loader at that rate, not measured.
- **A swap to a queue:** Spark reads the topic with a changed source and the same writes (ADR-006); the simple loader would need a Kafka client and its own offset tracking, which is the one place Spark saves real work.

**Recommendation, 20 December 2026:** run the trial and the fashion sale on the Spark job as built. In the two weeks after the sale, measure the simple loader at the same steps; switch to it if it meets the same targets, and keep Spark only if the feed is moving to a multi-partition queue.
