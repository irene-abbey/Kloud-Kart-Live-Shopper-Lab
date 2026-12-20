"""Settings for the Kloud Kart live shopper pipeline, kept in one place.

Paths and database details come from the environment that docker-compose.yml
sets from .env, so no password or machine-specific path is written in code.
"""

import json
import os

# Container-side folders (docker-compose.yml mounts them).
LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")

# Where the raw query reads from: the landing folder (default) or, for the queue
# swap, a Kafka-API topic (docs/decisions, ADR-006). Each source has its own
# checkpoint, because a position in a folder and a position in a topic differ.
SOURCE = os.environ.get("SOURCE", "folder")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "shopper-events")
# The raw query's name in batch_log and its checkpoint folder: raw_events, or raw_events_kafka.
RAW_QUERY = "raw_events" if SOURCE == "folder" else f"raw_events_{SOURCE}"
RAW_CHECKPOINT = os.path.join(CHECKPOINT_DIR, RAW_QUERY)


def checkpoint_query_id(checkpoint: str) -> str:
    """The id Spark keeps in a query's checkpoint. It stays the same across restarts and changes
    when the checkpoint is deleted, so it tells one numbering of batches from the next."""
    with open(os.path.join(checkpoint, "metadata"), encoding="utf-8") as fh:
        return json.loads(fh.readline())["id"][:8]


# Events newly loaded by the raw query, one file per batch, for the scoreboard
# to count. Kept beside the checkpoints, so it moves with them.
ACCEPTED_DIR = os.environ.get("ACCEPTED_DIR", os.path.join(CHECKPOINT_DIR, "accepted_events"))
# Processed files are moved here, so the folders Spark lists every round stay
# small. Listing time grew with the number of files: 262 files took 2.7 s and
# 1,260 took 4 to 7 s on the shared Windows folder (latency report, load test).
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", os.path.join(CHECKPOINT_DIR, "archive"))

# How often each streaming query starts a round (a micro-batch).
RAW_TRIGGER = os.environ.get("RAW_TRIGGER", "5 seconds")
SCOREBOARD_TRIGGER = os.environ.get("SCOREBOARD_TRIGGER", "20 seconds")

# Late data: how long the scoreboard keeps a minute open for late events.
# Measured in the official run: 95.3% of events land within 30 seconds, 546 between 1 and 30
# minutes, none between 30 and 60, and 64 (0.4%) over an hour later (docs/data_findings.md, finding 9).
LATE_THRESHOLD = "30 minutes"
SCOREBOARD_WINDOW = os.environ.get("SCOREBOARD_WINDOW", "1 minute")

# Scoreboard version. A change to how the scoreboard is counted cannot reuse the
# old checkpoint, so each version gets its own checkpoint and table; readers use
# the scoreboard_live view, which is switched to the new table once it is proven
# (runbooks/runbook.md, section 7). Version 1 keeps the original names.
SCOREBOARD_VERSION = int(os.environ.get("SCOREBOARD_VERSION", "1"))
SCOREBOARD_TABLE = "scoreboard" if SCOREBOARD_VERSION == 1 else f"scoreboard_v{SCOREBOARD_VERSION}"

# Freshness: Nana's limit from file landing to rows being queryable.
FRESHNESS_LIMIT_SECONDS = 30
# The alert's rules (ADR-004): check every 5 seconds, fire on the first check over
# the limit, clear after 12 checks (one minute) in a row under it, so a delay
# hovering at the limit does not send a stream of alerts, and remind every 15
# minutes while it stays over.
ALERT_CHECK_SECONDS = 5
ALERT_CLEAR_AFTER_CHECKS = 12
ALERT_REMIND_MINUTES = 15
# The scoreboard writes every 20 seconds while events arrive; four missed rounds while raw
# events are still committing means the scoreboard query has stopped.
SCOREBOARD_STALE_SECONDS = 90
ALERT_SMTP_HOST = os.environ.get("ALERT_SMTP_HOST", "mailpit")
ALERT_SMTP_PORT = int(os.environ.get("ALERT_SMTP_PORT", "1025"))
ALERT_TO = os.environ.get("ALERT_TO", "data-on-call@kloudkart.example")

# The feed's columns, in the order the web team documents them.
CORE_COLUMNS = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]
OPTIONAL_COLUMNS = ["ab_variant"]  # some batches carry it as a 13th column

# Every spelling seen in the feed, reduced to three event types. The key is the
# spelling in lower case with everything but letters removed.
EVENT_TYPES = {
    "view": "view",
    "pageview": "view",
    "productview": "view",
    "addtocart": "cart_add",
    "cartadd": "cart_add",
    "purchase": "purchase",
    "checkout": "purchase",
}

CATEGORIES = ["Phones and Accessories", "Appliances", "Fashion", "Groceries"]

# Product catalogue learned from the feed's correctly spelled rows: every product
# appears under exactly one category (finding 9). Used to correct misspelled or
# wrong category text. To confirm with the product team.
PRODUCT_CATEGORY = {
    **{pid: "Phones and Accessories" for pid in range(9001, 9009)},
    **{pid: "Appliances" for pid in range(9009, 9015)},
    **{pid: "Fashion" for pid in range(9015, 9021)},
    **{pid: "Groceries" for pid in range(9021, 9027)},
}

# Time formats seen in the feed (epoch milliseconds are handled separately).
TIME_FORMATS = ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ssXXX", "dd/MM/yyyy HH:mm"]
