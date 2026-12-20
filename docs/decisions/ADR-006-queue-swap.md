# ADR-006: If the web team moves to a queue, read the topic with the same job, keep its position in Spark's checkpoint, and size the topic at 3 partitions and 7 days

**Status:** accepted for the stretch; built and measured on 20 December 2026, not switched on

**Date:** 20 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

The web team is considering sending shopper events to a queue (Kafka) instead of dropping files in a folder. The pipeline's promises have to hold across the swap: queryable within 30 seconds, nothing lost, nothing counted twice, re-sent data harmless. A queue raises questions a folder does not:

- **Offsets:** where the job keeps its position in the topic, and whether that position can disagree with what PostgreSQL holds.
- **Consumer groups:** whether the job registers its position with the broker, and what reads it.
- **Partitions:** how many, and what decides which partition a message goes to.
- **Retention:** how long the broker keeps messages, and what happens if the job is down for longer.
- **Replays:** the queue's version of a re-uploaded afternoon.

The trial broker is a single-node Redpanda (Kafka API) in the lab's Compose file. The generator sends one message per feed row: key `session_id`, value the CSV line, and a `batch_file` header naming the file the row would have been in.

## Decision

**The same job, with only its source changed** (`SOURCE=kafka`, `jobs/stream_events.py`, `read_topic`). It subscribes to `shopper-events` from the earliest retained message, takes the `batch_file` header as the row's source file and the broker's timestamp as its landing time, and from there everything is unchanged: the same cleaning rules, the same keyed inserts in one transaction per batch (ADR-001), the same `batch_log` row (as the query `raw_events_kafka`), and the same handover to the scoreboard.

- **Offsets: kept in Spark's checkpoint** (`checkpoints/raw_events_kafka/`), not committed to the broker. Each batch's offset range is written to the checkpoint before the batch and marked done after the PostgreSQL commit. If the job dies between the two, the restart reruns the same offset range, and the event_id key skips every row already written (ADR-002). The position and the database therefore cannot disagree in a way that loses or doubles an event.
- **Consumer groups: none.** Spark's Kafka source reads partitions directly and does not commit offsets to a consumer group; on the trial broker, `rpk group list` shows no group after the job had read 8,588 messages. Lag is therefore the topic's newest offset per partition against the checkpoint's last processed offset, not a broker-side group lag.
- **Partitions: 3, keyed by `session_id`.** One shopper session's events stay in order in one partition, and 3 leave room for 3 parallel readers. At today's 26 events a second one partition would do; more partitions only help once the writing is spread too, which it is not today (ADR-005).
- **Retention: 7 days, by time, with no size limit** (`retention.ms` 604800000, `retention.bytes` -1, `cleanup.policy` delete: Redpanda's defaults, kept on purpose). A job down over a long weekend loses nothing. If it were down longer, the oldest messages would be deleted unread; Spark's Kafka source then stops with an error rather than skipping silently, so the loss would be loud.
- **Replays are harmless,** for the same reason as re-uploaded files: the event_id key.

## Measured (20 December 2026)

Topic `shopper-events`, 3 partitions, on the trial broker (`docs/evidence/kafka_2026-12-20.md`):

- **A 3-minute feed to the topic:** 60 generator files, 4,685 messages. The three partitions held 1,551, 1,634 and 1,500, so the session key spreads evenly. The job read **4,685 rows in 36 batches**, every message: 4,609 loaded, 42 skipped as duplicates and 34 quarantined, the same kinds of problem as in the files.
- **A replay onto the topic:** the 49 files re-uploaded through the folder earlier that day, sent again as 3,903 messages. All **3,903 were skipped as duplicates, 0 loaded**: rows first loaded through the folder are recognised when they come back through the queue.
- **Every message read:** the partitions' high watermarks after the replay sum to 2,848 + 2,903 + 2,837 = **8,588**, exactly the rows the topic query read.
- **Reconciliation:** all 7 checks passed with the folder and the topic together: 429,792 rows read = 405,913 loaded + 21,608 duplicates + 2,271 quarantined.
- **No consumer group** on the broker after all of this (`rpk group list`).

## Alternatives considered

- **Keep the folder.** It works, is proven to 500 events a second, and needs no broker to run. Recommended for as long as the web team sends files; the queue is worth its cost when they want delivery guarantees the folder lacks (no half-written files, finding 12; no re-uploads by hand).
- **Commit offsets to a consumer group.** Lets standard tools show lag, but a group offset committed separately from the PostgreSQL transaction can run ahead of it (a message marked read but never written) or behind it. Spark's Kafka source does not use one for exactly this reason.
- **Keep the offsets in PostgreSQL, in the same transaction as the rows.** The strongest design for a simple single-process loader (ADR-005's alternative): position and data commit together. Not needed with Spark, whose checkpoint plus the event_id key gives the same result.
- **One partition.** Every event in order, but no room to read in parallel later, and changing the partition count later reshuffles which partition a session goes to.
- **Many partitions (12 or more).** More files, connections and tasks for no gain at this volume.
- **Shorter retention (1 day).** Less disk, but a weekend outage would lose data.

## Consequences

- **The freshness alert watches the folder, not the topic.** While the job reads the topic, the raw-data check sees no waiting files and cannot fire. Before switching, the check must become lag: the topic's newest offsets against the checkpoint's, or the newest message's broker timestamp against the last committed batch (ADR-004). Owner: Irene Djagbley Abbey. Before any switch to the queue.
- **The checkpoint becomes the only record of the position.** Deleting `checkpoints/raw_events_kafka/` makes the job re-read everything still retained, up to 7 days: harmless because of the key, but slow. The runbook's rules on deleting checkpoints apply unchanged (section 8).
- **One more service to run and watch:** the broker, its disk and its retention.
- **Spark earns a little more here:** it tracks offsets per partition for free, which a simple loader would have to build (ADR-005).

## What this survives

- **Tripled traffic and a flash sale:** the topic and the broker are far from any limit at 160 events a second; the job's limit is the same as with files (ADR-005).
- **The job killed mid-batch:** the same as with files, by the checkpoint and the key (ADR-001, ADR-002); not rehearsed on the topic.

**Recommendation, 20 December 2026:** keep the folder for the trial and the fashion sale. If the web team moves to a queue, use a topic with 3 partitions keyed by `session_id` and 7 days' retention, start the job with `SOURCE=kafka` (runbook, section 9), and rewrite the alert's raw-data check as lag first.
