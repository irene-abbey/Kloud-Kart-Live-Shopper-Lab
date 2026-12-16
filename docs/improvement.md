# Improvement: keep the landing folder small, so the feed stays fresh all day

## The problem it solves

Every round, Spark lists the whole landing folder to find new files. The folder only grew, so the listing got slower all day: 262 files took 2.7 seconds to list, 1,260 files 4 to 7 seconds, even in rounds with nothing new. At today's rate a day leaves about 28,800 files. Long before evening, listing alone would take longer than Nana's 30-second promise, at ordinary traffic, with no surge. The brief did not ask for this; the load test found it.

## What I built

Once a batch is committed to PostgreSQL, Spark moves its files into an archive folder (`cleanSource=archive`, under `checkpoints/archive/`). The landing folder now holds only files still to be processed. The same applies to the scoreboard's handover files. `reconcile.py` counts the landing folder and the archive together, so the proof that every row is accounted for still covers every file, and the re-upload drill reads from the archive.

## What it is worth to the people who use the tables

- **For Nana:** the 30-second promise holds at 6 pm as well as at 9 am. Without it, the shop's busiest evening hours would also be its stalest.
- **For whoever is on call:** no slow decline to chase. The alert fires for real problems, not for a folder that grew.
- **For Finance:** nothing changes in the numbers; the files are kept, only moved.

## Evidence

- **Load test at 500 events a second:** worst delay 35.0 s before (failed), 23.4 s after (keeps up).
- **Breaking point:** between 160 and 500 events a second before; between 500 and 1,000 after.
- **Correctness after the change:** `reconcile.py` passed all 7 checks on the official run: 23,233 rows read = 15,287 loaded + 7,858 duplicates + 88 quarantined, across 298 files in the landing folder and archive.

## What it cost

- About an hour to build and test, and one clean restart of the job.
- 10 of about 190 scoreboard handover files could not be moved on the shared Windows folder. Harmless (they were already counted and are not read again), but noted.
- The archive still grows: it is storage, not something Spark lists each round.

## What I would do next

- Put the archive into one folder per day, and delete or compress days older than Finance needs.
- Move the landing folder from the shared Windows folder to a disk inside Docker, which lists and moves files faster.
- Add a check to `reconcile.py` that counts files left in the landing folder longer than a few minutes, to catch archiving that stops.
