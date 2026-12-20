"""The counts behind docs/data_findings.md, recomputed from the files of the official run.

Reads the raw files the official run read (from the landing folder and its archive),
not the cleaned tables, so it sees the feed as it was sent, and prints every count the
findings quote, with what each would have done to purchase revenue if left uncaught.
Plain Python, no Spark: it reads about 300 small files.

The official run is the raw query's batches up to --last-batch (default 128: the
10-minute feed and the re-upload, from a clean start). The script checks that the
rows it reads equal the rows those batches read, so it cannot quietly use other files.

    docker compose exec spark python3 /opt/kloudkart/jobs/findings_evidence.py
"""

import argparse
import csv
import hashlib
import os
import re
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import db  # found through the path added above
import settings

FORMATS = {
    "plain": (re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"), "%Y-%m-%d %H:%M:%S"),
    "with time zone": (re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00$"), "%Y-%m-%dT%H:%M:%S+00:00"),
    "day first, minutes only": (re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"), "%d/%m/%Y %H:%M"),
}


def event_time(text: str) -> tuple[str, datetime | None]:
    """(format name, time in UTC) for one event_time value; (unreadable, None) when none fits."""
    if re.fullmatch(r"\d{13}", text):
        return "milliseconds since 1970", datetime.fromtimestamp(int(text) / 1000, timezone.utc)
    for name, (pattern, fmt) in FORMATS.items():
        if pattern.match(text):
            try:
                return name, datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
            except ValueError:
                return "unreadable", None
    return "unreadable", None


def price_ghs(price: str, currency: str) -> Decimal | None:
    if not re.fullmatch(r"\d+(\.\d+)?", price or ""):
        return None
    try:
        value = Decimal(price)
    except InvalidOperation:
        return None
    return value / 100 if currency == "GHp" else value if currency == "GHS" else None


def official_files(cur, last_batch: int) -> tuple[dict, int]:
    """{file name: landed time} of the files the official run loaded or quarantined rows from, and the rows it read.

    Landed times come from the tables, which kept the time each file appeared in the landing
    folder. The archived copies cannot give it: the archive is on another mount, so archiving
    copies each file and its modification time becomes the time it was archived.
    """
    cur.execute(
        "SELECT coalesce(sum(rows_read), 0), max(last_landed_at) FROM batch_log "
        "WHERE query_name = 'raw_events' AND batch_id <= %s",  # the official run read the folder
        (last_batch,),
    )
    rows_read, last_landed = cur.fetchone()
    cur.execute(
        "SELECT source_file, min(landed_at) FROM (SELECT source_file, landed_at FROM shopper_events "
        "UNION ALL SELECT source_file, landed_at FROM quarantined_rows) AS r WHERE landed_at <= %s GROUP BY 1",
        (last_landed,),
    )
    return dict(cur.fetchall()), rows_read


def all_files() -> dict:
    """{file name: path} of every feed file in the landing folder and the archive."""
    found = {}
    for folder in (settings.LANDING_DIR, os.path.join(settings.ARCHIVE_DIR, "landing")):
        for root, _, names in os.walk(folder):
            for name in names:
                if name.startswith("events_") and name.endswith(".csv"):
                    found[name] = os.path.join(root, name)
    return found


def digest(path: str) -> str:
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--last-batch", type=int, default=128, help="last raw batch of the official run")
    args = parser.parse_args()
    with db.connect() as conn, conn.cursor() as cur:
        landed_at, rows_read = official_files(cur, args.last_batch)
    paths = all_files()
    sent_once = sorted((n for n in landed_at if n in paths), key=lambda n: landed_at[n])
    sent_digests = {digest(paths[n]): n for n in sent_once}
    # The re-upload sent the same files again under new names; they loaded nothing, so the
    # tables do not name them. They are the other files whose content matches a file sent once.
    replayed = sorted(n for n, p in paths.items() if n not in landed_at and digest(p) in sent_digests)
    header_missing = extra_column = 0
    rows = []  # (file, landed_at, fields, replayed)
    for name in sent_once + replayed:
        is_replay = name in replayed
        with open(paths[name], encoding="utf-8", newline="") as fh:
            lines = [line for line in csv.reader(fh) if any(field.strip() for field in line)]
        if lines and lines[0][:1] == ["event_id"]:
            extra_column += len(lines[0]) == 13 and not is_replay
            lines = lines[1:]
        else:
            header_missing += not is_replay
        landed = landed_at.get(name) or landed_at[sent_digests[digest(paths[name])]]
        rows += [(name, landed, line, is_replay) for line in lines]
    files = sent_once + replayed

    sent = [r for r in rows if not r[3]]
    print(
        f"Official run: {len(files)} files ({len(files) - len(replayed)} sent once, {len(replayed)} re-uploaded), "
        f"{len(rows)} data rows; the raw query read {rows_read}. {'MATCH' if len(rows) == rows_read else 'MISMATCH'}"
    )

    def value(fields) -> Decimal:
        """Purchase value in cedis of one row, as the cleaned table would hold it; 0 if not a purchase."""
        if len(fields) < 12:
            return Decimal(0)
        kind = settings.EVENT_TYPES.get(re.sub("[^a-z]", "", fields[6].lower()))
        price = price_ghs(fields[8].strip(), fields[9].strip())
        qty = int(fields[7]) if re.fullmatch(r"-?\d+", fields[7].strip()) else 0
        return price * qty if kind == "purchase" and price is not None and qty > 0 else Decimal(0)

    total = sum(value(f) for _, _, f, _ in sent)
    print(f"\nPurchase value sent once, as cleaned: GHS {total:,.2f}")

    print("\n## Duplicates")
    names = {c.lower(): c for c in settings.CATEGORIES}

    def loadable(f) -> bool:
        """The checks clean.py makes before a row can load (anything else is quarantined)."""
        if len(f) not in (12, 13) or not re.fullmatch(r"e-[0-9a-f]+", f[0].strip()):
            return False
        if event_time(f[1].strip())[1] is None or re.sub("[^a-z]", "", f[6].lower()) not in settings.EVENT_TYPES:
            return False
        product = int(f[4]) if f[4].strip().isdigit() else None
        return product in settings.PRODUCT_CATEGORY or f[5].strip().lower().replace("&", "and") in names

    loaded_ids = set()
    dup_exact = dup_recycled = dup_other = double_loaded = 0
    dup_value = Decimal(0)
    by_file = {}
    for name, _, f, _ in sent:
        if loadable(f):
            by_file.setdefault(name, []).append(f)
    for name in sent_once:  # in landing order, as the pipeline reads them
        group_ids = {}
        for f in by_file.get(name, []):
            group_ids.setdefault(tuple(f[1:12]), []).append(f[0])  # the row without its id and ab_variant
        loaded_in_group = Counter()
        for f in by_file.get(name, []):
            key = tuple(f[1:12])
            if f[0] in loaded_ids:  # what the pipeline skips: an id it has already loaded
                dup_value += value(f)
                if group_ids[key].count(f[0]) > 1:
                    dup_exact += 1
                elif len(group_ids[key]) > 1:
                    dup_recycled += 1
                else:
                    dup_other += 1
            else:
                loaded_ids.add(f[0])
                loaded_in_group[key] += 1
        double_loaded += sum(n - 1 for n in loaded_in_group.values() if n > 1)
    print(
        f"- skipped as duplicates (an id already loaded): {dup_exact + dup_recycled + dup_other}: "
        f"{dup_exact} exact copies in the same file, {dup_recycled} copies of a row in the same file under a "
        f"recycled id, {dup_other} with other differences; purchase value they would add: GHS {dup_value:,.2f}"
    )
    print(
        f"- rows loaded although another loaded row in the same file has the same content apart from the id: "
        f"{double_loaded}. Each is either a genuine repeat (the same shopper, product and second) or a copy under a "
        f"recycled id whose first row was quarantined; the feed does not say which"
    )
    replay_rows = [r for r in rows if r[3]]
    replay_value = sum(value(f) for _, _, f, _ in replay_rows)
    print(
        f"- re-upload: {len(replayed)} files, {len(replay_rows)} rows; purchase value counted again if uncaught: "
        f"GHS {replay_value:,.2f}"
    )

    print("\n## Format")
    spellings = Counter(f[6] for _, _, f, _ in sent if len(f) >= 12)
    print("- event_type spellings: " + ", ".join(f"{k} {v}" for k, v in spellings.most_common()))
    other_purchase = sum(value(f) for _, _, f, _ in sent if len(f) >= 12 and f[6] != "purchase")
    print(f"- purchase value under a spelling other than 'purchase': GHS {other_purchase:,.2f}")
    formats = Counter(event_time(f[1].strip())[0] for _, _, f, _ in sent if len(f) >= 12)
    print("- event_time formats: " + ", ".join(f"{k} {v}" for k, v in formats.most_common()))
    print(f"- files without a header: {header_missing}; files with a 13th column: {extra_column}")

    print("\n## Validity")
    pesewas = [f for _, _, f, _ in sent if len(f) >= 12 and f[9].strip() == "GHp"]
    pes_value = sum(value(f) for f in pesewas)
    print(
        f"- prices in pesewas: {len(pesewas)} rows; purchase value GHS {pes_value:,.2f}, "
        f"which would read as GHS {pes_value * 100:,.2f} if taken as cedis"
    )
    unreadable_price = [f for _, _, f, _ in sent if len(f) >= 12 and price_ghs(f[8].strip(), f[9].strip()) is None]
    print(f"- prices unreadable: {len(unreadable_price)} rows")
    catalogue = settings.PRODUCT_CATEGORY
    wrong_cat = [
        f
        for _, _, f, _ in sent
        if len(f) >= 12 and f[4].strip().isdigit() and int(f[4]) in catalogue and f[5] != catalogue[int(f[4])]
    ]
    print(
        f"- category text not the product's own: {len(wrong_cat)} rows; purchase value GHS "
        f"{sum(value(f) for f in wrong_cat):,.2f}"
    )
    region = sum(1 for _, _, f, _ in sent if len(f) >= 12 and "," in f[11])
    print(
        f"- city with ', Greater Accra' added: {region} rows; of them in Accra or Tema: "
        f"{sum(1 for _, _, f, _ in sent if len(f) >= 12 and ',' in f[11] and f[11].split(',')[0] in ('Accra', 'Tema'))}"
    )

    print("\n## Completeness")
    print(f"- rows cut short (fewer than 12 fields): {sum(1 for _, _, f, _ in sent if len(f) < 12)}")
    print(
        f"- product_id empty: {sum(1 for _, _, f, _ in sent if len(f) >= 12 and not f[4].strip())}; "
        f"not in the catalogue: "
        f"{sum(1 for _, _, f, _ in sent if len(f) >= 12 and f[4].strip().isdigit() and int(f[4]) not in catalogue)}"
    )
    print(
        f"- session_id empty: {sum(1 for _, _, f, _ in sent if len(f) >= 12 and not f[2].strip())}; "
        f"quantity 0 or less: {sum(1 for _, _, f, _ in sent if len(f) >= 12 and re.fullmatch(r'-?[0-9]+', f[7].strip()) and int(f[7]) <= 0)}; "
        f"customer_id empty (guests): {sum(1 for _, _, f, _ in sent if len(f) >= 12 and not f[3].strip())}"
    )

    print("\n## Timeliness (every row with a readable time, duplicates included)")
    delays = []
    for _, landed, f, _ in sent:
        if len(f) >= 12:
            _, t = event_time(f[1].strip())
            if t is not None:
                delays.append((landed - t, t, landed, f))
    buckets = [
        ("up to 30 s", timedelta(0), timedelta(seconds=30)),
        ("30 to 60 s", timedelta(seconds=30), timedelta(minutes=1)),
        ("1 to 30 min", timedelta(minutes=1), timedelta(minutes=30)),
        ("30 to 60 min", timedelta(minutes=30), timedelta(hours=1)),
        ("over 1 hour", timedelta(hours=1), timedelta(days=365)),
    ]
    early = sum(1 for d, *_ in delays if d < timedelta(0))
    print(f"- base: {len(delays)} rows; event time after landing (clock difference): {early}")
    for label, low, high in buckets:
        part = [x for x in delays if low <= x[0] < high]
        print(f"- {label}: {len(part)}")
    hours = [x for x in delays if x[0] >= timedelta(hours=1)]
    same_day = sum(1 for _, t, landed, _ in hours if t.date() == landed.date())
    print(
        f"- of the {len(hours)} over an hour: {same_day} on the same calendar day as their file, "
        f"{len(hours) - same_day} on an earlier day; latest {max((d for d, *_ in hours), default=timedelta(0))}"
    )
    print(
        f"- purchase value of rows over 30 minutes late: GHS "
        f"{sum(value(f) for d, _, _, f in delays if d >= timedelta(minutes=30)):,.2f}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
