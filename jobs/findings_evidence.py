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


def official_files(cur, last_batch: int) -> tuple[set, int]:
    cur.execute(
        "SELECT coalesce(sum(rows_read), 0), max(last_landed_at) FROM batch_log "
        "WHERE query_name = 'raw_events' AND batch_id <= %s",
        (last_batch,),
    )
    rows_read, last_landed = cur.fetchone()
    cur.execute(
        "SELECT source_file FROM shopper_events WHERE landed_at <= %s "
        "UNION SELECT source_file FROM quarantined_rows WHERE landed_at <= %s",
        (last_landed, last_landed),
    )
    return {row[0] for row in cur.fetchall()}, rows_read


def find_file(name: str) -> str | None:
    for folder in (settings.LANDING_DIR, os.path.join(settings.ARCHIVE_DIR, "landing")):
        for root, _, names in os.walk(folder):
            if name in names:
                return os.path.join(root, name)
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--last-batch", type=int, default=128, help="last raw batch of the official run")
    args = parser.parse_args()
    with db.connect() as conn, conn.cursor() as cur:
        names, rows_read = official_files(cur, args.last_batch)

    files = sorted((n for n in names if find_file(n)), key=lambda n: os.path.getmtime(find_file(n)))
    seen_content, replayed, header_missing, extra_column = set(), [], 0, 0
    rows = []  # (file, landed_at, fields, replayed)
    for name in files:
        path = find_file(name)
        with open(path, "rb") as fh:
            digest = hashlib.sha256(fh.read()).hexdigest()
        is_replay = digest in seen_content
        seen_content.add(digest)
        if is_replay:
            replayed.append(name)
        landed = datetime.fromtimestamp(os.path.getmtime(path), timezone.utc)
        with open(path, encoding="utf-8", newline="") as fh:
            lines = [line for line in csv.reader(fh) if any(field.strip() for field in line)]
        if lines and lines[0][:1] == ["event_id"]:
            if len(lines[0]) == 13:
                extra_column += not is_replay
            lines = lines[1:]
        else:
            header_missing += not is_replay
        rows += [(name, landed, line, is_replay) for line in lines]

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
    first_id, in_file_content = set(), {}
    dup_exact = dup_recycled = dup_id = 0
    dup_value = Decimal(0)
    for name, _, f, _ in sent:
        if len(f) < 12:
            continue
        key = (name, tuple(f[1:12]))  # the row without its id (and without ab_variant)
        if key in in_file_content:
            if in_file_content[key] == f[0]:
                dup_exact += 1
            else:
                dup_recycled += 1
            dup_value += value(f)
        elif f[0] in first_id:
            dup_id += 1
            dup_value += value(f)
        else:
            in_file_content[key] = f[0]
        first_id.add(f[0])
    print(
        f"- exact copies in the same file: {dup_exact}; the same event under a recycled id (identical to a row in "
        f"its file apart from the id): {dup_recycled}; an earlier event_id with other content: {dup_id}; "
        f"purchase value they would add: GHS {dup_value:,.2f}"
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
