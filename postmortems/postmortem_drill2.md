# Post-mortem: rehearsal of Drill 2, a scoreboard change that breaks the checkpoint

**Date of rehearsal:** 20 December 2026
**Kind:** planned rehearsal on the trial setup, before the instructor's drill
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

The scoreboard's window was changed from 1 minute to 5 minutes and shipped by route A of runbook section 7: the handover files were put back, version 2 started with its own checkpoint and table, rebuilt the history in one 39-second round, and was proven. Its reconciliation passed all 7 checks with every loaded event counted (559,454), and the comparison with version 1 found no 5-minute bin lower than version 1 and none missing. Readers were switched to version 2 with one statement and switched back, and version 1 was restarted and reconciled (7 of 7). The live board was never wrong and no event was lost or counted twice.

Two gaps showed. The version 1 job was still running when the files were restored and when version 2 started, so for about 55 seconds two jobs used the same raw checkpoint; nothing stops that. And while the 465 restored files sat in the handover folder, version 1 listed them every round, 3 to 6 seconds each time; they left only because version 2 archived them after counting them, and nothing would have moved them had it been stopped sooner.

## Timeline (UTC)

Commands and their output are in `docs/evidence/drill2_rehearsal_2026-12-20.md`.

- **21:48:13** Start noted. Version 1 running (started 21:23:30), no feed running.
- **About 21:49** `restore_handover.py`: 465 handover files moved back from the archive. The version 1 job had not been stopped (runbook step 2).
- **21:49:44 onwards** Version 1's log: "Listed 465 file(s)" in 3.2 to 6.0 seconds every round. Its total did not change: it skips files its checkpoint has already counted.
- **21:51:50** Version 2 started (`SCOREBOARD_VERSION=2`, `SCOREBOARD_WINDOW="5 minutes"`) with a new scoreboard query id; the raw query kept its id.
- **21:52:42** Version 2's first round done: 39 seconds, against its 20-second trigger.
- **About 21:52:45** Version 1 stopped with Ctrl+C. Both jobs had run for about 55 seconds.
- **Later, time not recorded** Version 2 stopped with Ctrl+C ("Stopping both queries"). Before the 500 step at about 22:05, `pgrep` showed one job, version 1. Version 2 had by then moved the 465 handover files back to the archive itself, as Spark does with files it has counted: version 1's log after its restart shows no more `Listed 465 file(s)` lines.
- **About 21:53 to 21:56** Reconciliation of version 2 (7 of 7, 0 events short, total 559,454); comparison of versions (1,114 bins: 155 equal, 23 higher, 936 only in version 2, none lower, none only in version 1); readers switched to `scoreboard_v2` (1,114 rows, 559,454) and back to `scoreboard` (737 rows, 557,320).
- **21:57:00** Version 1 restarted. Reconciliation: 7 of 7, 2,134 events short, all within the 2,145 over 30 minutes late.

## Impact

- **Live board:** none. It showed version 1 throughout, except while it was deliberately switched to version 2 to test the switch.
- **Data:** none lost or counted twice (both reconciliations). No feed ran, so neither raw query loaded anything while both jobs ran.
- **Totals after a switch:** version 2 is 2,134 events higher than version 1. These are events over 30 minutes late that version 1 left out by design (ADR-003); version 2 counted them because its rebuild ran before any late-data cut-off existed. After a real switch, the board's totals would rise by that amount, and the analysts should be told why.
- **Speed:** each round of version 1 spent 3 to 6 seconds listing the restored files, from 21:49 until version 1 was stopped at about 21:52:45.

## Detection and recovery

- **Detected by:** the comparison query and the reconciliation (the proof step), and the job's own log for the listing time. The overlap of the two jobs was seen afterwards, in the two windows' start and stop times; nothing reported it at the time.
- **Recovered by:** route A as written, steps 4 to 7, then pointing the view back and restarting version 1.

## What the runbook got right

- **A new version beside the old one:** the raw query, its checkpoint and the old scoreboard were never touched, so going back was one statement and a restart.
- **The proof step** caught exactly the expected difference and nothing else: no bin lower, none missing, and the extra events all late ones.
- **Reconcile with the new window:** `SCOREBOARD_WINDOW` on the reconciliation compared like with like.

## What it got wrong

- **Nothing checks that the old job has stopped.** Step 2 says to stop it, but the step was missed and both jobs started normally. Two jobs on one raw checkpoint can both plan the same batch; the per-batch transaction and the keys (ADR-001, ADR-002) would stop rows being loaded twice, but the checkpoint itself is not protected.
- **No way back for the restored files.** The runbook said how to switch the view back, but not what happens to the restored files. Here version 2 archived them after counting them; switched back before that, or with version 2 never started, they would stay in the handover folder and slow every round of the old version, the same listing problem that archiving was added to fix (latency report).

## Contributing factors

- The job is started by hand in a terminal window; a second window can start a second copy with the same command and only different settings.
- Spark skips files it has already counted but still lists them, so a file put back is harmless to the counts and visible only as time.

## Follow-up actions

- **Runbook section 7, step 2:** confirm the old job has stopped with `docker compose exec spark pgrep -af stream_events`, which must print nothing, before restoring files. Owner: Irene Djagbley Abbey. Done 20 December 2026.
- **`restore_handover.py --back`**, and a runbook step to switch back that uses it: it returns to the archive only the files the running version's checkpoint has counted, so a file not yet counted stays. Tested on a copy of the folder layout (2 counted files moved, 1 uncounted kept, a second run moved nothing). Its first run on the real checkpoint stopped on Spark's binary checksum files in the log folder; it now reads only the log files, and then found nothing to move (0 files in the handover folder: version 2 had archived them). Owner: Irene Djagbley Abbey. Done 20 December 2026.
- **The job refuses to start while another copy runs**, with a lock held for the life of the job; it must be tested on the shared Windows folder, where file locks may not behave as on Linux. Owner: Irene Djagbley Abbey. By 8 January 2027.
- **Rerun with a live feed:** done 20 December 2026, 22:42 to about 23:30, as version 3 (`docs/evidence/drill2_rehearsal_2026-12-20.md`). Version 3 rebuilt and reconciled with the feed's events included (7 of 7; 308 short, all within the 2,677 late). It found a third gap: after switching back, version 1 never saw the events version 3 had counted while version 1 was stopped, because version 3 had archived their handover files. `restore_handover.py` now moves back the files the named version has not counted; switching back moved 15, and version 1 then reconciled 7 of 7 (693,994 events; 2,666 short, all within the 2,677 late). The per-bin comparison of the two versions then found no bin lower, none missing and no excess beyond each bin's own late events (`bins_excess_unexplained` 0). Owner: Irene Djagbley Abbey.
- **Post-mortem of the instructor's real Drill 2**, within a day of it, compared with this rehearsal. Owner: Irene Djagbley Abbey. Within a day of the drill.
