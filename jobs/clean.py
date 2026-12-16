"""Turn raw feed lines into checked, cleaned shopper events.

Every rule that decides what a row means lives here, so the raw-event query and
the scoreboard query cannot disagree. Rows fall into two groups:

- a "problem" (hard): the row cannot be placed at all, so it is quarantined whole:
  cut short, no event_id, unreadable time, unknown event type, unknown category;
- a "data issue" (soft): the event is real but one value was wrong; the value is
  corrected or left empty, and the issue is written next to the row.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

import settings

# Split on commas that are not inside double quotes (prices like "1,240.00" are quoted).
FIELD_SPLIT = ',(?=(?:[^"]*"[^"]*")*[^"]*$)'


def _field(fields: Column, i: int) -> Column:
    """Field i of a split line, without CSV quotes; null when the line is shorter."""
    raw = F.when(F.size(fields) > i, fields.getItem(i))
    unquoted = F.regexp_replace(raw, r'^"(.*)"$', "$1")
    return F.trim(F.regexp_replace(unquoted, '""', '"'))


def _map(mapping: dict) -> Column:
    return F.create_map(*[F.lit(x) for pair in mapping.items() for x in pair])


def _event_time(text: Column) -> Column:
    """Every time format in the feed, read as UTC; null when none fits."""
    epoch_ms = F.when(text.rlike(r"^[0-9]{13}$"), F.timestamp_millis(text.cast("long")))
    formats = [F.try_to_timestamp(text, F.lit(fmt)) for fmt in settings.TIME_FORMATS]
    return F.coalesce(epoch_ms, *formats)


def parse(lines: DataFrame) -> DataFrame:
    """lines: value (one line of a file), source_file, landed_at. Header and blank lines are dropped."""
    data = lines.filter((F.trim("value") != "") & ~F.col("value").startswith("event_id,"))
    fields = F.split(F.col("value"), FIELD_SPLIT, -1)
    f = {name: _field(fields, i) for i, name in enumerate(settings.CORE_COLUMNS + settings.OPTIONAL_COLUMNS)}

    product_number = F.when(f["product_id"].rlike(r"^[0-9]+$"), f["product_id"].cast("int"))
    catalogue_category = _map(settings.PRODUCT_CATEGORY)[product_number]
    text_category = F.lower(F.regexp_replace(f["category"], "&", "and"))
    named_category = _map({c.lower(): c for c in settings.CATEGORIES})[text_category]
    category = F.coalesce(catalogue_category, named_category)

    event_type = _map(settings.EVENT_TYPES)[F.lower(F.regexp_replace(f["event_type"], "[^A-Za-z]", ""))]
    event_time = _event_time(f["event_time"])

    price_number = F.when(f["unit_price"].rlike(r"^[0-9]+(\.[0-9]+)?$"), f["unit_price"].cast("decimal(14,2)"))
    unit_price = (
        F.when(f["currency"] == "GHS", price_number)
        .when(f["currency"] == "GHp", price_number / 100)
        .cast("decimal(12,2)")
    )
    quantity_number = F.when(f["quantity"].rlike(r"^-?[0-9]+$"), f["quantity"].cast("int"))
    city = F.trim(F.regexp_replace(f["city"], ",.*$", ""))

    problem = (
        F.when(~F.size(fields).isin(12, 13), F.concat(F.lit("row cut short: "), F.size(fields), F.lit(" of 12 fields")))
        .when(~f["event_id"].rlike(r"^e-[0-9a-f]+$"), F.lit("missing or malformed event_id"))
        .when(event_time.isNull(), F.lit("unreadable event_time"))
        .when(event_type.isNull(), F.lit("unknown event type"))
        .when(category.isNull(), F.lit("unknown category"))
    )
    issues = F.array_compact(
        F.array(
            F.when(f["currency"] == "GHp", F.lit("price converted from pesewas")),
            F.when(unit_price.isNull(), F.lit("price unreadable")),
            F.when(quantity_number.isNull() | (quantity_number <= 0), F.lit("quantity missing or not positive")),
            F.when(f["product_id"] == "", F.lit("product_id missing")),
            F.when((f["product_id"] != "") & catalogue_category.isNull(), F.lit("product not in catalogue")),
            F.when(catalogue_category.isNotNull() & (f["category"] != catalogue_category), F.lit("category corrected")),
            F.when(f["session_id"] == "", F.lit("session_id missing")),
            F.when(city != f["city"], F.lit("city region removed")),
        )
    )
    return data.select(
        F.col("value").alias("raw_line"),
        "source_file",
        "landed_at",
        problem.alias("problem"),
        f["event_id"].alias("event_id"),
        event_time.alias("event_time"),
        event_type.alias("event_type"),
        category.alias("category"),
        F.when(catalogue_category.isNotNull(), product_number).alias("product_id"),
        F.nullif(f["session_id"], F.lit("")).alias("session_id"),
        F.nullif(f["customer_id"], F.lit("")).alias("customer_id"),
        F.when(quantity_number > 0, quantity_number).alias("quantity"),
        unit_price.alias("unit_price_ghs"),
        F.nullif(f["device"], F.lit("")).alias("device"),
        F.nullif(city, F.lit("")).alias("city"),
        F.nullif(f["ab_variant"], F.lit("")).alias("ab_variant"),
        F.nullif(F.array_join(issues, "; "), F.lit("")).alias("data_issue"),
    )
