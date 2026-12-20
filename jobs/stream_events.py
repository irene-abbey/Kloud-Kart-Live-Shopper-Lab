"""Kloud Kart live shopper pipeline: one Spark job, two streaming queries.

raw_events  every few seconds, picks up the files that landed (or, with SOURCE=kafka,
            the messages that arrived on the topic), checks every row,
            and writes clean events, quarantined rows and a batch-log row to
            PostgreSQL in one transaction. Keys make a repeated write harmless.
            The events that were new to the table are also written, once, to
            ACCEPTED_DIR, so the scoreboard counts exactly what the table holds.
scoreboard  reads ACCEPTED_DIR and counts views, cart adds and purchases per
            category per minute of event time, keeps each minute open for late
            events up to settings.LATE_THRESHOLD, and replaces the counts in
            PostgreSQL.

Run inside the Spark container:
    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py
    docker compose exec -e SOURCE=kafka spark spark-submit /opt/kloudkart/jobs/stream_events.py   # the queue swap
The tables are created at start if they do not exist (jobs/sql/schema.sql, safe to repeat).
Stop with Ctrl+C. Progress is kept in CHECKPOINT_DIR, so a restart continues
where the last committed batch ended (runbooks/runbook.md).
"""

import hashlib
import json
import os
import signal
import sys
import threading
from datetime import datetime, timezone

from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import clean  # found through the path added above
import db
import settings

EVENT_COLUMNS = [
    "event_id",
    "event_time",
    "event_type",
    "category",
    "product_id",
    "session_id",
    "customer_id",
    "quantity",
    "unit_price_ghs",
    "device",
    "city",
    "ab_variant",
    "data_issue",
    "source_file",
    "landed_at",
]


def read_landing(spark: SparkSession) -> DataFrame:
    """Every line of every new events_*.csv file, with its file name and landing time."""
    return (
        spark.readStream.format("text")
        .option("pathGlobFilter", "events_*.csv")
        # Once a batch is committed, move its files out of the landing folder.
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", os.path.join(settings.ARCHIVE_DIR, "landing"))
        .load(settings.LANDING_DIR)
        .select(
            "value",
            F.col("_metadata.file_name").alias("source_file"),
            F.col("_metadata.file_modification_time").alias("landed_at"),
        )
    )


def read_topic(spark: SparkSession) -> DataFrame:
    """Every message on the topic: one feed row each, with the file it would have been in and its arrival time.

    The same three columns as read_landing, so everything after the source is unchanged.
    The message's broker timestamp is when it arrived on the topic, the queue's landing time.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP)
        .option("subscribe", settings.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("includeHeaders", "true")
        .load()
        .select(
            F.col("value").cast("string").alias("value"),
            F.expr("cast(filter(headers, h -> h.key = 'batch_file')[0].value as string)").alias("source_file"),
            F.col("timestamp").alias("landed_at"),
        )
    )


def create_tables() -> None:
    """Create every table and view the job writes, if missing. The script only creates, never drops."""
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", "schema.sql"), encoding="utf-8") as fh:
        schema = fh.read()
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute(schema)


def raw_query_id() -> str:
    """The raw query's id, from its checkpoint (settings.checkpoint_query_id)."""
    return settings.checkpoint_query_id(settings.RAW_CHECKPOINT)


def scoreboard_checkpoint() -> str:
    """The scoreboard version's checkpoint folder."""
    return os.path.join(settings.CHECKPOINT_DIR, settings.SCOREBOARD_TABLE)


def _copy(cur, table: str, columns: list[str], rows: list[tuple]) -> None:
    with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


def _write_accepted(batch_id: int, accepted: list[tuple]) -> None:
    """Hand the newly loaded events to the scoreboard, once per batch.

    Written before the PostgreSQL commit and never overwritten: if the job dies
    after this file but before the commit, the rerun loads the same new events and
    the file already holds them; if it dies after the commit, the rerun loads none
    and must not replace the file with an empty one.
    """
    # Batch numbers restart at 0 when a checkpoint is deleted or a new source starts, so the
    # name carries the query's id too: a new numbering can never match an old file.
    name = f"batch_{batch_id:09d}_{raw_query_id()}.json"
    path = os.path.join(settings.ACCEPTED_DIR, name)
    # Once the scoreboard has counted a file, Spark moves it to the archive (same path below it).
    archived = os.path.join(settings.ARCHIVE_DIR, "accepted", settings.ACCEPTED_DIR.lstrip("/"), name)
    if os.path.exists(path) or os.path.exists(archived):
        return
    os.makedirs(settings.ACCEPTED_DIR, exist_ok=True)
    tmp = os.path.join(settings.ACCEPTED_DIR, f".{name}.tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.writelines(
            json.dumps(
                {
                    "event_id": event_id,
                    "event_time": event_time.isoformat(),
                    "event_type": event_type,
                    "category": category,
                }
            )
            + "\n"
            for event_id, event_time, event_type, category in accepted
        )
    os.replace(tmp, path)  # appears whole or not at all


def write_raw(batch: DataFrame, batch_id: int) -> None:
    """Write one micro-batch: clean events, quarantined rows and the batch log, all or nothing."""
    started = datetime.now(timezone.utc)
    rows = clean.parse(batch).collect()
    if not rows:
        return

    good, bad, seen_ids = [], {}, set()
    # Oldest file first, so "first seen" means first to land (finding 1).
    for r in sorted(rows, key=lambda r: (r.landed_at, r.source_file)):
        if r.problem:
            key = hashlib.sha256(r.raw_line.encode()).hexdigest()
            bad.setdefault(key, (key, r.problem, r.raw_line, r.source_file, r.landed_at))
            continue
        # A repeated event_id is a duplicate: keep the first (the table's key does the same across batches).
        if r.event_id in seen_ids:
            continue
        seen_ids.add(r.event_id)
        good.append(tuple(r[c] for c in EVENT_COLUMNS))

    landed = [r.landed_at for r in rows]
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE new_events (LIKE shopper_events INCLUDING DEFAULTS) ON COMMIT DROP")
        _copy(cur, "new_events", EVENT_COLUMNS, good)
        cur.execute(
            f"INSERT INTO shopper_events ({', '.join(EVENT_COLUMNS)}) "
            f"SELECT {', '.join(EVENT_COLUMNS)} FROM new_events ON CONFLICT (event_id) DO NOTHING "
            "RETURNING event_id, event_time, event_type, category"
        )
        accepted = cur.fetchall()
        loaded = len(accepted)
        _write_accepted(batch_id, accepted)
        cur.execute("CREATE TEMP TABLE new_bad (LIKE quarantined_rows INCLUDING DEFAULTS) ON COMMIT DROP")
        _copy(cur, "new_bad", ["line_key", "reason", "raw_line", "source_file", "landed_at"], list(bad.values()))
        cur.execute(
            "INSERT INTO quarantined_rows (line_key, reason, raw_line, source_file, landed_at) "
            "SELECT line_key, reason, raw_line, source_file, landed_at FROM new_bad ON CONFLICT (line_key) DO NOTHING"
        )
        quarantined = cur.rowcount
        cur.execute(
            "INSERT INTO batch_log (query_name, query_id, batch_id, files, rows_read, rows_loaded, rows_duplicate, "
            "rows_quarantined, first_landed_at, last_landed_at, started_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (
                settings.RAW_QUERY,
                raw_query_id(),
                batch_id,
                len({r.source_file for r in rows}),
                len(rows),
                loaded,
                len(rows) - loaded - quarantined,
                quarantined,
                min(landed),
                max(landed),
                started,
            ),
        )
    # Leaving the block commits; any error before it rolls everything back.


def scoreboard_counts(spark: SparkSession) -> DataFrame:
    """Per category and minute of event time: views, cart adds, purchases of accepted events."""
    accepted = (
        spark.readStream.schema("event_id string, event_time timestamp, event_type string, category string")
        .option("pathGlobFilter", "batch_*.json")
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", os.path.join(settings.ARCHIVE_DIR, "accepted"))
        .json(settings.ACCEPTED_DIR)
    )
    return (
        accepted.withWatermark("event_time", settings.LATE_THRESHOLD)
        .groupBy(F.window("event_time", settings.SCOREBOARD_WINDOW).alias("w"), "category")
        .agg(
            F.count(F.when(F.col("event_type") == "view", 1)).alias("views"),
            F.count(F.when(F.col("event_type") == "cart_add", 1)).alias("cart_adds"),
            F.count(F.when(F.col("event_type") == "purchase", 1)).alias("purchases"),
        )
        .select("category", F.col("w.start").alias("minute_start"), "views", "cart_adds", "purchases")
    )


def write_scoreboard(batch: DataFrame, batch_id: int) -> None:
    """Replace each changed category-minute with the full counts Spark holds."""
    started = datetime.now(timezone.utc)
    rows = [tuple(r) for r in batch.collect()]
    if not rows:
        return
    with db.connect() as conn, conn.cursor() as cur:
        cur.executemany(
            f"INSERT INTO {settings.SCOREBOARD_TABLE} (category, minute_start, views, cart_adds, purchases) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (category, minute_start) DO UPDATE SET views = EXCLUDED.views, "
            "cart_adds = EXCLUDED.cart_adds, purchases = EXCLUDED.purchases, updated_at = clock_timestamp()",
            rows,
        )
        cur.execute(
            "INSERT INTO batch_log (query_name, query_id, batch_id, files, rows_read, rows_loaded, rows_duplicate, "
            "rows_quarantined, started_at) VALUES (%s, %s, %s, 0, %s, %s, 0, 0, %s) ON CONFLICT DO NOTHING",
            (
                settings.SCOREBOARD_TABLE,
                settings.checkpoint_query_id(scoreboard_checkpoint()),
                batch_id,
                len(rows),
                len(rows),
                started,
            ),
        )


def main() -> int:
    spark = (
        SparkSession.builder.appName("kloudkart_live_shopper")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(settings.ACCEPTED_DIR, exist_ok=True)
    create_tables()
    if settings.SCOREBOARD_VERSION > 1:
        # A new scoreboard version gets its own table, shaped like the first.
        with db.connect() as conn, conn.cursor() as cur:
            cur.execute(f"CREATE TABLE IF NOT EXISTS {settings.SCOREBOARD_TABLE} (LIKE scoreboard INCLUDING ALL)")
    source = read_topic(spark) if settings.SOURCE == "kafka" else read_landing(spark)
    raw = (
        source.writeStream.queryName(settings.RAW_QUERY)
        .foreachBatch(write_raw)
        .option("checkpointLocation", settings.RAW_CHECKPOINT)
        .trigger(processingTime=settings.RAW_TRIGGER)
        .start()
    )
    board = (
        scoreboard_counts(spark)
        .writeStream.queryName("scoreboard")
        .outputMode("update")
        .foreachBatch(write_scoreboard)
        .option("checkpointLocation", scoreboard_checkpoint())
        .trigger(processingTime=settings.SCOREBOARD_TRIGGER)
        .start()
    )
    print(f"Started raw_events ({raw.id}) and scoreboard ({board.id}). Ctrl+C to stop.", flush=True)
    # Ctrl+C (or docker stop) asks for a clean stop: finish waiting, then stop both
    # queries. Spark's own Ctrl+C handler would cancel jobs mid-call and print errors.
    stop_requested = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop_requested.set())
    try:
        while not stop_requested.is_set() and not spark.streams.awaitAnyTermination(2):
            pass
    except StreamingQueryException as error:
        print(f"A query stopped with an error: {error}", file=sys.stderr)
    print("Stopping both queries.", flush=True)
    for q in (raw, board):
        q.stop()
    failed = [q.name for q in (raw, board) if q.exception()]
    if failed:
        print(f"Query failed: {failed}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
