# ADR-002: event_id identifies an event; the first row seen wins, and the scoreboard counts only accepted events

**Status:** accepted
**Date:** 16 December 2026
**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

Duplicates come in three forms (data findings 1 and 2): exact copies in a file, whole files re-uploaded, and copies of an event put under an old, recycled event_id. Nana worries more about double-counting than about delay. Both the raw events and the live scoreboard must be duplicate-safe.

## Decision

- **Raw events:** event_id is the key. Within a batch, rows are taken oldest file first and the first row with an id is kept; across batches the table's primary key refuses the id again. This handles all three forms, including the recycled-id copies, because their recycled id was already used by an earlier event.
- **Scoreboard:** it does not read the files. The raw query hands it only the events that were new to the table (the rows the insert returned), one file per batch, written before the commit and never overwritten. So the scoreboard counts exactly the events the table accepted, once each. A handover file is skipped if it already exists or has been archived, so a rerun cannot hand the same events over twice.

## Alternatives considered

- **Compare whole rows instead of ids.** Rejected: the 51 recycled-id copies differ from their earlier event, so whole-row comparison would count them as new.
- **Compare the content without the id.** Rejected: 18 groups of genuinely different events in the sample share every other field (repeat views in one second), so they would be merged wrongly.
- **Remove duplicates inside the scoreboard query** with Spark's `dropDuplicatesWithinWatermark`. Tried and rejected: when two rows of a pair arrive in the same batch Spark keeps either one, so the scoreboard differed from raw by a few events per run. Counting accepted events makes them equal by construction.

## Consequences

- Proven: re-uploads of 2,291 and 7,676 rows changed nothing in the raw table or the scoreboard.
- `reconcile.py` checks it after every run: the scoreboard never counts more than raw for any category-minute.
- If a recycled id pointed at an event that was itself quarantined, its copy would load once as new, and `reconcile.py` would not catch it. It may have happened: 3 loaded rows in the official run have the same content as another row in their file apart from the id, and each is either a genuine repeat or such a copy (data findings, finding 1). The feed cannot tell which, so it is listed under Could not verify; at most 3 events in 15,557.

## What this survives

- **Tripled traffic:** yes; the key check is a primary-key lookup.
- **A queue:** yes. Kafka re-delivers messages after a restart (at-least-once); the key makes a re-delivered message a skipped duplicate.
