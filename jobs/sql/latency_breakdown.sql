-- Where each load-test step's delay goes, per raw batch (latency report, "Why the final code
-- is slower"). Reads only. A batch's delay (commit minus its oldest file landing) splits into:
--   before_start: from the oldest file landing to the batch's write starting: waiting for the
--                 trigger, Spark listing the folder and planning, and any earlier batch still running;
--   write:        from the write starting to its commit: parsing in Spark (collect), the Python
--                 checks, and the PostgreSQL transaction (started_at is set as the write begins);
--   between:      from the previous batch's commit to this batch's write starting: Spark's own
--                 work between batches (checkpoint and file log writes, listing, planning).
-- Medians per step, with the table's size at the step's start.
--   Get-Content jobs\sql\latency_breakdown.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
WITH raw AS (
    SELECT batch_id, rows_read, first_landed_at, started_at, committed_at,
           lag(committed_at) OVER (PARTITION BY query_id ORDER BY batch_id) AS previous_commit
    FROM batch_log
    WHERE query_name = 'raw_events' AND first_landed_at IS NOT NULL
)
SELECT s.step_id, s.asked_rate AS rate, s.started_at::date AS day,
       (SELECT count(*) FROM shopper_events AS e WHERE e.loaded_at < s.started_at) AS table_rows_before,
       count(*) AS batches,
       round(avg(r.rows_read)) AS rows_per_batch,
       round(percentile_cont(0.5) WITHIN GROUP (
           ORDER BY extract(epoch FROM r.committed_at - r.first_landed_at))::numeric, 1) AS delay_s,
       round(percentile_cont(0.5) WITHIN GROUP (
           ORDER BY extract(epoch FROM r.started_at - r.first_landed_at))::numeric, 1) AS before_start_s,
       round(percentile_cont(0.5) WITHIN GROUP (
           ORDER BY extract(epoch FROM r.committed_at - r.started_at))::numeric, 1) AS write_s,
       round(percentile_cont(0.5) WITHIN GROUP (
           ORDER BY extract(epoch FROM r.started_at - r.previous_commit))::numeric, 1) AS between_s
FROM load_test_results AS s
JOIN raw AS r ON r.first_landed_at >= s.started_at AND r.first_landed_at < s.ended_at
GROUP BY s.step_id, s.asked_rate, s.started_at
ORDER BY s.step_id;
