-- Drill 2, route A (runbooks/runbook.md, section 7): compare a rebuilt scoreboard version
-- counting 5-minute windows (scoreboard_v2) with the 1-minute board it replaces (scoreboard),
-- summed into the same 5-minute bins. Reads only.
--   Get-Content jobs\sql\compare_scoreboard_versions.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
-- Every bin should match, except where the old board left out events over 30 minutes late:
-- the new version rebuilds the history in one first round, before its late-data cut-off exists,
-- so it can only be higher, and by events the raw table holds (reconcile.py checks against raw).
WITH old_board AS (
    SELECT category,
           date_bin('5 minutes', minute_start, timestamptz '2000-01-01') AS bin,
           sum(views) AS views, sum(cart_adds) AS cart_adds, sum(purchases) AS purchases
    FROM scoreboard
    GROUP BY 1, 2
),
new_board AS (
    SELECT category, minute_start AS bin, views, cart_adds, purchases
    FROM scoreboard_v2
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
       count(*) FILTER (WHERE n.bin IS NULL) AS bins_only_old,
       sum(coalesce(o.views + o.cart_adds + o.purchases, 0)) AS old_total,
       sum(coalesce(n.views + n.cart_adds + n.purchases, 0)) AS new_total
FROM old_board AS o
FULL JOIN new_board AS n USING (category, bin);
