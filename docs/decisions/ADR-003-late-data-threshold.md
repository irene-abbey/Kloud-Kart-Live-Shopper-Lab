# ADR-003: The scoreboard waits 30 minutes for late events; the raw table keeps every event

**Status:** accepted
**Date:** 16 December 2026
**Decision owner:** Irene Djagbley Abbey, data engineering

## Context

Events arrive late (data findings, finding 9): in the official run 95.3% within 30 seconds, 546 between 1 and 30 minutes, none between 30 and 60, and 64 more than an hour late (14 from the same calendar day as their file, 50 from an earlier day). The scoreboard counts per category per minute of event time, so it must decide how long to keep a minute open. Keeping minutes open costs memory and delays the final count; closing them too early loses real events.

## Decision

- **Raw table:** keeps every event under its own time, however late. Daily totals for Finance come from here.
- **Scoreboard:** a 30-minute watermark (`settings.LATE_THRESHOLD`). Spark keeps a minute open until the newest event time it has seen is 30 minutes past it; events later than that are left off the board.

30 minutes covers every event late by minutes (the latest was under 25 minutes) and leaves out only the hours-late ones, which belong to an earlier day, not to the live board.

## Alternatives considered

- **10 minutes.** Less memory, but would leave off part of the 546 events late by 1 to 30 minutes: real current activity missing from a live view.
- **2 hours or more.** Would count the hours-late events, but those are from yesterday; a live board showing yesterday's minutes changing helps no one, and state would grow 4 times.
- **No watermark.** State grows forever and the job eventually runs out of memory. Rejected.

## Consequences

- Proven on the official run: 61 loaded events were more than 30 minutes late; 58 are left off the scoreboard and 3 were counted because they landed in the first round, before the cut-off existed. Every event less than 30 minutes late is on the board, minute by minute (`reconcile.py`, check 7).
- Right after every start or restart, the first round counts late events that later rounds would leave out. Small (3 events here) and stated in the runbook.
- **Cost if wrong:** if Nana uses the board for exact daily totals, it will be low by the late events (about 0.4%). The memo says the board is a live view and daily totals come from the raw table.

## What this survives

- **Tripled traffic:** yes. State holds 4 categories times about 30 open minutes, independent of traffic.
- **A queue:** yes. A watermark works on event time, wherever the events come from.
