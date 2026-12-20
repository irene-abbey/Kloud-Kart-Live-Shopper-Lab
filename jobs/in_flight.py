"""After the job dies: what was in flight, and what a restart will do with it.

Spark writes a batch's plan to the checkpoint's offsets folder before it runs the
batch, and a marker to its commits folder after the batch's write has returned. The
batch log row is written in the same PostgreSQL transaction as the batch's data. So:

- latest offsets = latest commits: nothing was in flight; a restart starts a new batch.
- one more offset than commits, and that batch IS in batch_log: its data was committed
  to PostgreSQL but Spark died before recording it. A restart runs it again; every row
  is skipped by its key, and the batch log and handover file are left as they are.
- one more offset than commits, and that batch is NOT in batch_log: nothing of it was
  written. A restart runs it again with the same files and writes it once.

Run with the job stopped (runbooks/runbook.md, section 4):
    docker compose exec spark python3 /opt/kloudkart/jobs/in_flight.py
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import db  # found through the path added above
import settings


def latest(folder: str) -> int | None:
    numbers = [int(n) for n in os.listdir(folder) if n.isdigit()] if os.path.isdir(folder) else []
    return max(numbers) if numbers else None


def files_of(batch: int) -> list[str]:
    """The files the file source planned for a batch (its own entry, or the compacted log holding it)."""
    folder = os.path.join(settings.RAW_CHECKPOINT, "sources", "0")
    names = []
    logs = sorted((n for n in os.listdir(folder) if n.split(".")[0].isdigit() and not n.endswith(".crc")), reverse=True)
    for candidate in (str(batch), f"{batch // 10 * 10 + 9}.compact", *logs):
        path = os.path.join(folder, candidate)
        if not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("{"):
                    entry = json.loads(line)
                    if entry.get("batchId") == batch:
                        names.append(os.path.basename(entry["path"]))
        if names:
            break
    return sorted(names)


def main() -> int:
    offsets = latest(os.path.join(settings.RAW_CHECKPOINT, "offsets"))
    commits = latest(os.path.join(settings.RAW_CHECKPOINT, "commits"))
    # Only this checkpoint's batches: a deleted and recreated checkpoint numbers its batches from 0 again.
    query_id = settings.checkpoint_query_id(settings.RAW_CHECKPOINT)
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT max(batch_id) FROM batch_log WHERE query_name = %s AND query_id = %s",
            (settings.RAW_QUERY, query_id),
        )
        logged = cur.fetchone()[0]
        cur.execute(
            "SELECT rows_read, rows_loaded, rows_duplicate, rows_quarantined, committed_at FROM batch_log "
            "WHERE query_name = %s AND query_id = %s AND batch_id = %s",
            (settings.RAW_QUERY, query_id, offsets),
        )
        in_log = cur.fetchone()
    print(
        f"Checkpoint {settings.RAW_CHECKPOINT}: latest planned batch {offsets}, latest committed {commits}; "
        f"latest batch in batch_log {logged}."
    )
    if offsets is None or offsets == commits:
        print("Nothing was in flight. A restart starts the next batch with the files that have landed since.")
        return 0
    planned = files_of(offsets) if settings.SOURCE == "folder" else []
    if planned:
        print(
            f"Batch {offsets} was in flight, with {len(planned)} file(s): {', '.join(planned[:5])}"
            f"{' ...' if len(planned) > 5 else ''}"
        )
    else:
        print(f"Batch {offsets} was in flight.")
    if in_log:
        read, loaded, duplicate, quarantined, committed_at = in_log
        print(
            f"Its write reached PostgreSQL at {committed_at:%H:%M:%S} UTC ({read} rows: {loaded} loaded, "
            f"{duplicate} duplicates, {quarantined} quarantined), but Spark died before recording the commit. "
            "A restart runs it again: every row is skipped by its key, and its batch log row and handover file "
            "stay as they are."
        )
    else:
        print(
            "Its write never reached PostgreSQL: the transaction was rolled back or never began. A restart runs it "
            "again with the same files and writes it once."
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
