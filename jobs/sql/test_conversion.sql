-- Test of the scoreboard_conversion view (docs/improvement.md), changing nothing:
-- inside one transaction that is rolled back, a made-up category gets a day of
-- normal minutes (10 cart adds, 4 purchases each), then 10 minutes with no purchases.
-- The view must say 'normal' before the drop and 'carts not converting' after it.
--   Get-Content jobs\sql\test_conversion.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
BEGIN;
INSERT INTO scoreboard (category, minute_start, views, cart_adds, purchases)
SELECT 'TEST category', timestamptz '2030-01-01 00:00' + make_interval(mins => g), 100, 10,
       CASE WHEN g >= 1430 THEN 0 ELSE 4 END
FROM generate_series(0, 1439) AS g;
SELECT minute_start, cart_adds_15m, purchases_15m,
       purchases_per_cart_add, usual_purchases_per_cart_add, signal
FROM scoreboard_conversion
WHERE category = 'TEST category' AND minute_start >= timestamptz '2030-01-01 23:45'
ORDER BY minute_start;
ROLLBACK;
