# ADR-001: Each micro-batch is written to PostgreSQL in one transaction, keyed so a repeat changes nothing

**Status:** accepted
**Date:** 16 December 2026
**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

Nana's numbers must survive the job being killed mid-write and files arriving twice. Spark may run a micro-batch again after a crash: it records a batch as done in its checkpoint only after the write returns. So every write must be safe to repeat, and a half-finished write must never be visible.

## Decision

The raw query writes through `foreachBatch`. For each batch it opens one PostgreSQL transaction and, inside it:

1. copies the batch's clean events into a temporary table and inserts them into `shopper_events` with `ON CONFLICT (event_id) DO NOTHING`;
2. inserts quarantined rows into `quarantined_rows` keyed on a hash of the raw line, `ON CONFLICT DO NOTHING`;
3. writes one `batch_log` row keyed on the batch id, `ON CONFLICT DO NOTHING`;
4. commits.

If the job dies before the commit, PostgreSQL undoes the whole batch and Spark runs it again on restart. If it dies after the commit but before Spark's checkpoint, the rerun inserts nothing new, because every key is already there.

## Alternatives considered

- **Spark's JDBC writer in append mode.** Simplest, but it only appends: a replayed batch or a re-sent file adds every row again. Rejected: it fails Nana's first criterion.
- **Overwrite a day's partition on every batch.** Safe to repeat, but rewrites a growing day every few seconds and leaves a window where the day is empty. Rejected.
- **Upsert that updates existing rows (`DO UPDATE`).** Would let a later copy overwrite the first; first-seen is the rule (ADR-002). Rejected for events; used for the scoreboard, where the row holds a total that is meant to be replaced.

## Consequences

- A kill at any moment leaves either the whole batch or none of it. Proven in the stop-and-restart run: `reconcile.py` passed all 7 checks afterwards.
- The batch is collected to the driver to be written with one connection. Fine at today's 26 events a second and tested to 500; a very large batch would need the write spread across Spark's workers.
- The batch log is written in the same transaction as the data, so latency and row counts cannot disagree with what is in the tables. Its key is the query's name, the id Spark keeps in the query's checkpoint and the batch number, so even a deleted and recreated checkpoint, which numbers batches from 0 again, never has its log rows refused as repeats (until 20 December the key had no query id, and such a reset would have dropped every new batch's row).

## What this survives

- **Tripled traffic:** yes. Tested at 160 and 500 events a second with the same guarantees.
- **A swap to a queue (Kafka):** yes. The keys do not depend on where rows come from; a re-delivered message is a repeated event_id, skipped like a re-sent file.
