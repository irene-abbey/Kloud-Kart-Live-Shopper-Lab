-- Drill 2, route A (runbooks/runbook.md, section 7): compare a rebuilt scoreboard version
-- counting 5-minute windows (scoreboard_v2 unless new_board is set) with the 1-minute board it
-- replaces (scoreboard), summed into the same 5-minute bins. Reads only.
--   Get-Content jobs\sql\compare_scoreboard_versions.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
--   ... psql -U kloudkart -d kloudkart -v new_board=scoreboard_v3   (another version)
-- Only bins the old board had finished are compared: the old board stops when the old job
-- does, while the new one carries on with the live feed (reconcile.py checks those minutes).
-- Every bin should match, except where the old board left out events over 30 minutes late:
-- the new version rebuilds the history in one first round, before its late-data cut-off exists,
-- so it can only be higher, and by events the raw table holds (reconcile.py checks against raw).
-- bins_excess_unexplained checks that per bin: a bin may be higher only by up to its own events
-- over 30 minutes late (landed more than 30 minutes after their event time). It must be 0.
\if :{?new_board}
\else
\set new_board scoreboard_v2
\endif
WITH late AS (
    SELECT category,
           date_bin('5 minutes', event_time, timestamptz '2000-01-01') AS bin,
           count(*) FILTER (WHERE event_time < landed_at - interval '30 minutes') AS late
    FROM shopper_events
    GROUP BY 1, 2
),
old_board AS (
    SELECT category,
           date_bin('5 minutes', minute_start, timestamptz '2000-01-01') AS bin,
           sum(views) AS views, sum(cart_adds) AS cart_adds, sum(purchases) AS purchases
    FROM scoreboard
    GROUP BY 1, 2
),
new_board AS (
    SELECT category, minute_start AS bin, views, cart_adds, purchases
    FROM :"new_board"
)
SELECT count(*) AS bins,
       count(*) FILTER (
           WHERE n.views = o.views AND n.cart_adds = o.cart_adds AND n.purchases = o.purchases
       ) AS bins_equal,
       count(*) FILTER (
           WHERE n.views + n.cart_adds + n.purchases > o.views + o.cart_adds + o.purchases
       ) AS bins_new_higher,
       count(*) FILTER (
           WHERE n.views + n.cart_adds + n.purchases < o.views + o.cart_adds + o.purchases
       ) AS bins_new_lower,
       count(*) FILTER (WHERE o.bin IS NULL) AS bins_only_new,
       count(*) FILTER (
           WHERE coalesce(n.views + n.cart_adds + n.purchases, 0)
                 - coalesce(o.views + o.cart_adds + o.purchases, 0) > coalesce(l.late, 0)
       ) AS bins_excess_unexplained,
       count(*) FILTER (WHERE n.bin IS NULL) AS bins_only_old,
       sum(coalesce(o.views + o.cart_adds + o.purchases, 0)) AS old_total,
       sum(coalesce(n.views + n.cart_adds + n.purchases, 0)) AS new_total
FROM old_board AS o
FULL JOIN new_board AS n USING (category, bin)
LEFT JOIN late AS l USING (category, bin)
WHERE bin < (SELECT date_bin('5 minutes', max(minute_start), timestamptz '2000-01-01') FROM scoreboard);
