"""Put every archived scoreboard handover file back, so a new scoreboard version
can rebuild the whole history from the start (runbooks/runbook.md, section 7).

Spark moves each handover file to the archive once the scoreboard has counted it.
A new scoreboard version starts with a new checkpoint and reads the handover
folder from the beginning, so it needs every file there. It moves only the files the
version in SCOREBOARD_VERSION has not counted (its checkpoint's log): every file for a
new version, and, when switching back to an older version, the files the newer one
counted and archived while the older one was stopped. Only run this with the
job stopped. Use --dry-run to see the count without moving anything.

    docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --dry-run

--back undoes it after a switch back to the old version: the old version ignores
files it has already counted, but lists them every round, which slows each round.
It moves back to the archive only the files that the running version's checkpoint
(SCOREBOARD_VERSION) records as counted; any file not yet counted stays.

    docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --back --dry-run
"""

import argparse
import json
import os
import re
import sys
from urllib.parse import urlparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import settings  # found through the path added above


def counted_files(checkpoint: str) -> set[str]:
    """Names of the handover files a scoreboard checkpoint has counted, from its source log."""
    log_dir = os.path.join(checkpoint, "sources", "0")
    names = set()
    if not os.path.isdir(log_dir):
        return names
    # Only the log files themselves (0, 1, ..., 9.compact); the folder also holds Spark's
    # checksum and .crc files, which are binary.
    for log in (n for n in os.listdir(log_dir) if re.fullmatch(r"\d+(\.compact)?", n)):
        with open(os.path.join(log_dir, log), encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.startswith("{"):
                    path = urlparse(json.loads(line)["path"]).path
                    if os.path.dirname(path) == os.path.normpath(settings.ACCEPTED_DIR):
                        names.add(os.path.basename(path))
    return names


def send_back(archived: str, dry_run: bool) -> int:
    """Move counted handover files back to the archive after switching to the old version."""
    checkpoint = os.path.join(settings.CHECKPOINT_DIR, settings.SCOREBOARD_TABLE)
    counted = counted_files(checkpoint)
    waiting = sorted(n for n in os.listdir(settings.ACCEPTED_DIR) if n.startswith("batch_") and n.endswith(".json"))
    moved = kept = 0
    os.makedirs(archived, exist_ok=True)
    for name in waiting:
        target = os.path.join(archived, name)
        if name not in counted or os.path.exists(target):
            kept += 1  # not yet counted by this version, or already archived: leave it
            continue
        if not dry_run:
            os.replace(os.path.join(settings.ACCEPTED_DIR, name), target)
        moved += 1
    verb = "Would move" if dry_run else "Moved"
    print(f"{verb} {moved} counted handover file(s) back to the archive; {kept} left for {settings.SCOREBOARD_TABLE}.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="count only, move nothing")
    parser.add_argument("--back", action="store_true", help="return files the running version has counted")
    args = parser.parse_args()
    archived = os.path.join(settings.ARCHIVE_DIR, "accepted", settings.ACCEPTED_DIR.lstrip("/"))
    if args.back:
        return send_back(archived, args.dry_run)
    if not os.path.isdir(archived):
        print(f"No archived handover files in {archived}.")
        return 0
    # Only files this version has not counted: all of them for a new version (no checkpoint yet);
    # for a version switched back to, the files the other version counted while it was stopped.
    counted = counted_files(os.path.join(settings.CHECKPOINT_DIR, settings.SCOREBOARD_TABLE))
    names = sorted(n for n in os.listdir(archived) if n.startswith("batch_") and n.endswith(".json"))
    already = sum(1 for n in names if n in counted)
    names = [n for n in names if n not in counted]
    moved = skipped = 0
    for name in names:
        target = os.path.join(settings.ACCEPTED_DIR, name)
        if os.path.exists(target):
            skipped += 1  # never overwrite a file that is still there
            continue
        if not args.dry_run:
            os.replace(os.path.join(archived, name), target)
        moved += 1
    verb = "Would move" if args.dry_run else "Moved"
    print(
        f"{verb} {moved} handover file(s) back to {settings.ACCEPTED_DIR} for {settings.SCOREBOARD_TABLE}; "
        f"{skipped} already there; {already} already counted by it, left in the archive."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
