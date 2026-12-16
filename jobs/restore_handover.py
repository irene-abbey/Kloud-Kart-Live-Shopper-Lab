"""Put every archived scoreboard handover file back, so a new scoreboard version
can rebuild the whole history from the start (runbooks/runbook.md, section 7).

Spark moves each handover file to the archive once the scoreboard has counted it.
A new scoreboard version starts with a new checkpoint and reads the handover
folder from the beginning, so it needs every file there. Only run this with the
job stopped. Use --dry-run to see the count without moving anything.

    docker compose exec spark python3 /opt/kloudkart/jobs/restore_handover.py --dry-run
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import settings  # found through the path added above


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="count only, move nothing")
    args = parser.parse_args()
    archived = os.path.join(settings.ARCHIVE_DIR, "accepted", settings.ACCEPTED_DIR.lstrip("/"))
    if not os.path.isdir(archived):
        print(f"No archived handover files in {archived}.")
        return 0
    names = sorted(n for n in os.listdir(archived) if n.startswith("batch_") and n.endswith(".json"))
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
    print(f"{verb} {moved} handover file(s) back to {settings.ACCEPTED_DIR}; {skipped} already there.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
