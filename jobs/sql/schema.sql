-- Tables the streaming job writes, in Kloud Kart's analytics database.
-- The job runs this file at every start (stream_events.create_tables); it only
-- creates what is missing and never drops or empties anything, so it is safe to repeat.
-- Every table is keyed so that writing the same rows twice changes nothing.

-- One row per shopper event, cleaned. event_id is the key: the first row seen
-- with an id is kept, any later row with that id is a duplicate (finding 1).
CREATE TABLE IF NOT EXISTS shopper_events (
    event_id        text PRIMARY KEY,
    event_time      timestamptz NOT NULL,
    event_type      text NOT NULL CHECK (event_type IN ('view', 'cart_add', 'purchase')),
    category        text NOT NULL,
    product_id      integer,          -- empty when missing or not in the catalogue
    session_id      text,             -- empty when the feed left it blank
    customer_id     text,             -- empty for guests
    quantity        integer,          -- empty when the feed sent 0 or less
    unit_price_ghs  numeric(12, 2),   -- cedis; empty when the price was unreadable
    device          text,
    city            text,
    ab_variant      text,
    data_issue      text,             -- what was corrected or blanked, if anything
    source_file     text NOT NULL,
    landed_at       timestamptz NOT NULL,   -- when the file appeared in the folder
    loaded_at       timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS shopper_events_time ON shopper_events (event_time);

-- Rows that cannot be placed (cut short, no time, unknown event type, no event_id),
-- kept whole with the reason. line_key is a hash of the raw line, so a re-sent
-- copy of the same bad line is recognised as a duplicate.
CREATE TABLE IF NOT EXISTS quarantined_rows (
    line_key        text PRIMARY KEY,
    reason          text NOT NULL,
    raw_line        text NOT NULL,
    source_file     text NOT NULL,
    landed_at       timestamptz NOT NULL,
    quarantined_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Live scoreboard: one row per category per minute of event time. Each write
-- replaces the row's counts with the full counts Spark holds, so writing the
-- same result twice changes nothing.
CREATE TABLE IF NOT EXISTS scoreboard (
    category      text NOT NULL,
    minute_start  timestamptz NOT NULL,
    views         bigint NOT NULL,
    cart_adds     bigint NOT NULL,
    purchases     bigint NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (category, minute_start)
);

-- What Nana's analysts query for the live scoreboard. Switched to a new
-- scoreboard table in one statement once that table is proven (runbook, section 7).
-- Created only if missing, so a restart never points it back at the first version.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_views WHERE viewname = 'scoreboard_live') THEN
        CREATE VIEW scoreboard_live AS SELECT * FROM scoreboard;
    END IF;
END
$$;

-- Improvement (docs/improvement.md): are cart adds turning into purchases, per category,
-- over the last 15 minutes, against the same category's usual rate over the previous day?
-- Flags a category whose carts are not converting, the signal Nana missed in last month's
-- phone accessories sale. Too few cart adds to judge are marked, not flagged.
CREATE OR REPLACE VIEW scoreboard_conversion AS
WITH rolling AS (
    SELECT category, minute_start,
           sum(cart_adds) OVER last_15 AS cart_adds_15m,
           sum(purchases) OVER last_15 AS purchases_15m,
           sum(cart_adds) OVER day_before AS cart_adds_before,
           sum(purchases) OVER day_before AS purchases_before
    FROM scoreboard_live
    WINDOW last_15 AS (PARTITION BY category ORDER BY minute_start
                       RANGE BETWEEN interval '14 minutes' PRECEDING AND CURRENT ROW),
           day_before AS (PARTITION BY category ORDER BY minute_start
                          RANGE BETWEEN interval '24 hours' PRECEDING AND interval '15 minutes' PRECEDING)
)
SELECT category, minute_start, cart_adds_15m, purchases_15m,
       round(purchases_15m::numeric / nullif(cart_adds_15m, 0), 3) AS purchases_per_cart_add,
       round(purchases_before::numeric / nullif(cart_adds_before, 0), 3) AS usual_purchases_per_cart_add,
       CASE
           WHEN cart_adds_15m < 20 OR coalesce(cart_adds_before, 0) < 100 THEN 'too few cart adds to judge'
           WHEN purchases_15m::numeric / cart_adds_15m
                < 0.5 * purchases_before::numeric / nullif(cart_adds_before, 0) THEN 'carts not converting'
           ELSE 'normal'
       END AS signal
FROM rolling;

-- One row per micro-batch of each query: what came in, what went where, and
-- how long the newest file waited. Latency, the freshness alert and the load
-- test all read this table.
-- query_id is the id Spark keeps in the query's checkpoint: if a checkpoint is ever deleted,
-- batch numbers start again at 0 under a new id, so the key never collides with old rows.
CREATE TABLE IF NOT EXISTS batch_log (
    query_name        text NOT NULL,
    query_id          text NOT NULL DEFAULT '',
    batch_id          bigint NOT NULL,
    files             integer NOT NULL,
    rows_read         integer NOT NULL,
    rows_loaded       integer NOT NULL,
    rows_duplicate    integer NOT NULL,
    rows_quarantined  integer NOT NULL,
    first_landed_at   timestamptz,
    last_landed_at    timestamptz,
    started_at        timestamptz NOT NULL,
    committed_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (query_name, query_id, batch_id)
);

-- Tables made before query_id existed: add it (their rows keep '') and widen the key.
ALTER TABLE batch_log ADD COLUMN IF NOT EXISTS query_id text NOT NULL DEFAULT '';
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'batch_log_pkey' AND pg_get_constraintdef(oid) LIKE '%query_id%'
    ) THEN
        ALTER TABLE batch_log DROP CONSTRAINT batch_log_pkey;
        ALTER TABLE batch_log ADD PRIMARY KEY (query_name, query_id, batch_id);
    END IF;
END $$;

-- Landed-to-queryable time per batch, in seconds, for the oldest file in it.
CREATE OR REPLACE VIEW batch_latency AS
SELECT query_name, batch_id, files, rows_read, committed_at,
       EXTRACT(EPOCH FROM committed_at - first_landed_at) AS worst_latency_s,
       EXTRACT(EPOCH FROM committed_at - last_landed_at)  AS best_latency_s
FROM batch_log
WHERE first_landed_at IS NOT NULL;

-- Every freshness alert sent: fired, reminder or cleared, with the delay that
-- triggered it. The record that the alert worked, for the latency report.
CREATE TABLE IF NOT EXISTS alert_log (
    alert_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    check_name   text NOT NULL DEFAULT 'raw data',   -- raw data, scoreboard or database
    kind         text NOT NULL CHECK (kind IN ('fired', 'reminder', 'cleared')),
    lag_seconds  numeric(10, 1) NOT NULL,
    detail       text NOT NULL,
    sent_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- One row per load-test step: the rate asked for, the rate the generator reached,
-- what the raw query read, and how long files waited to become queryable.
CREATE TABLE IF NOT EXISTS load_test_results (
    step_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    asked_rate       numeric(10, 1) NOT NULL,     -- events per second asked of the generator
    generated_rate   numeric(10, 1) NOT NULL,     -- events per second it reached
    rows_generated   integer NOT NULL,
    rows_read        integer NOT NULL,            -- rows the raw query read in the window
    files            integer NOT NULL,
    batches          integer NOT NULL,
    latency_p50_s    numeric(8, 1),
    latency_p95_s    numeric(8, 1),
    latency_max_s    numeric(8, 1),
    backlog_files    integer NOT NULL,            -- files still waiting when the step ended
    started_at       timestamptz NOT NULL,
    ended_at         timestamptz NOT NULL,
    note             text
);

-- Added after the first version of alert_log: which check sent the alert.
ALTER TABLE alert_log ADD COLUMN IF NOT EXISTS check_name text NOT NULL DEFAULT 'raw data';
