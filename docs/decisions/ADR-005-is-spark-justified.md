# ADR-005: Is Spark justified at this volume? Not on volume; a simpler loader would do today's job

**Status:** accepted
**Date:** 16 December 2026
**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

Today's feed is about 26 events a second: one file of 40 to 120 rows every 3 seconds, about 2.2 million events a day. Nana asked whether this needs Spark or whether something simpler would do. The measured numbers (latency report, 2 CPUs and 4 GB):

- normal feed: median delay 4.9 s, worst 11.3 s;
- tripled plus a flash sale (160 events/s): worst 12.5 s;
- 500 events/s: worst 23.4 s, still within 30 s;
- 1,000 events/s: falls behind (worst 90 s, files piling up);
- memory: 1.25 GB of 4 GB.

Most of each batch's time is fixed cost, not data: listing the folder, planning the Spark job and starting its tasks. At the normal feed a batch holds about 130 rows and still takes about 5 seconds.

## Decision

**Spark is not justified by today's volume.** A single Python process would do the same job: every few seconds, list new files, parse them with the same rules, and write them with the same keyed inserts in one transaction, recording processed file names in a table as its checkpoint. Duplicate safety, quarantine, the batch log and the alert would all carry over, because they live in PostgreSQL keys and tables, not in Spark.

The pipeline stays on Spark for this lab, and for Kloud Kart only if one of the reasons below applies.

## Alternatives considered

- **The simple loader (given a fair hearing).** At 26 events a second it parses about 80 rows every 3 seconds; Python's CSV reader handles tens of thousands of rows a second and PostgreSQL's bulk copy tens of thousands of inserts a second on a laptop. It would likely have lower delay than Spark (no job planning per batch) and use about a tenth of the memory. Its scoreboard would be a SQL upsert of the accepted rows' counts, and late data a SQL rule. Not measured here: the estimate is from typical rates, and measuring it is the next step before deciding.
- **Spark, as built.** Proven to 500 events a second on 2 CPUs with every guarantee. Wins where one process cannot: spreading work over several machines, many Kafka partitions read in parallel, and state such as watermarked windows kept for you. Costs: 1.25 GB of memory, a minute to start, more moving parts to run and to staff.

## Consequences

- **Reasons that would justify Spark at Kloud Kart:** the same cleaning rules already run in Spark for the two-year history (lab 05A), so one engine and one set of rules serve both; or the feed is expected to grow past what one machine handles; or a move to a queue with many partitions is planned.
- **The volume at which the answer flips:** when one process cannot keep up. On this laptop Spark fell behind between 500 and 1,000 events a second, 19 to 38 times today. A single-process loader is expected to fall behind somewhere in the thousands of events a second (an estimate, not measured). Past roughly 5,000 events a second, about 200 times today, or once work must spread over machines, Spark becomes the simpler choice, not the heavier one.
- **What is needed to decide properly:** a one-hour test of the simple loader at the same load-test steps.

## What this survives

- **Tripled traffic:** both designs survive it; Spark is measured at 160 events/s with a 12.5 s worst delay.
- **A swap to a queue:** Spark reads Kafka with a changed source and the same writes; the simple loader would need a Kafka client and its own offset tracking, which Spark's checkpoint gives for free.

**Recommendation, 16 December 2026:** keep the Spark job for now, because it shares its rules with the history pipeline and is proven; run the simple-loader test before the next infrastructure review, and switch only if it meets the same targets with less to run.
