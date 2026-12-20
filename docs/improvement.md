# Improvement: a live signal when carts stop turning into purchases

## The problem it solves

The example Nana keeps raising is last month's phone accessories sale: shoppers added to cart without checking out, a clear sign the discount was not enough, and nobody saw it in time. The scoreboard shows views, cart adds and purchases per category per minute, but spotting "carts are not converting" from raw minute counts, during a busy sale, means someone doing arithmetic in their head on numbers that jump about from minute to minute. The brief asks for the scoreboard; it does not ask for the signal Nana actually needed.

## What I built

A view, `scoreboard_conversion`, in the analysts' database (`jobs/sql/schema.sql`). For each category and minute it shows:

- cart adds and purchases over the last 15 minutes;
- purchases per cart add over those 15 minutes, and the same category's usual rate over the day before;
- a signal: **carts not converting** when the last 15 minutes' rate is under half the usual rate, **normal** otherwise, and **too few cart adds to judge** when there were fewer than 20 cart adds in the 15 minutes or fewer than 100 in the day before, so a quiet category is never flagged on a handful of shoppers.

It reads `scoreboard_live`, so it moves with the scoreboard when a new version is switched in, and it costs nothing to run until someone looks at it. An analyst asks:

```sql
SELECT category, cart_adds_15m, purchases_15m, purchases_per_cart_add, usual_purchases_per_cart_add, signal
FROM scoreboard_conversion
WHERE minute_start = (SELECT max(minute_start) FROM scoreboard_conversion);
```

## What it is worth

- **For Nana:** the question she could not answer last month, "are people buying what they put in their carts?", answered per category while the sale is still running, in time to change the discount.
- **For the analyst watching the scoreboard:** one column to watch instead of three, and no false alarm from a quiet category.
- **For the fashion sale five weeks out:** the trial's success is judged on that sale; this is the view that shows whether its discount is working.

## Evidence

`jobs/sql/test_conversion.sql` runs against the real view inside a transaction that it rolls back, so it leaves nothing behind. It fills one made-up category with a steady day (10 cart adds and 4 purchases a minute), then stops purchases entirely from 23:50 while cart adds carry on, and lists the last 15 minutes. Run on 20 December 2026 against the trial database:

- 23:45 to 23:56: purchases per cart add fall from 0.400 to 0.213 as the minutes without purchases enter the 15-minute window; signal **normal**.
- **23:57: 0.187 against the usual 0.400, under half: signal carts not converting**, 7 minutes after purchases stopped, and it stays on to 23:59.

So during a sale, a category whose shoppers stop checking out is flagged within minutes, and a single slow minute is not.

## What it cost

- About an hour: one SQL view and its test.
- Its thresholds (half the usual rate, 20 and 100 cart adds) are judgements, not measured truths. Halving is a large drop on purpose: during a sale every number moves, and a smaller threshold would flag ordinary noise. They are easy to change in one place.
- It compares with the previous day, so it says nothing in the first day of a new category.

## Also built beyond the brief, but required in practice

The landing folder is kept small: once a batch is committed, its files move to an archive folder, so the folder Spark lists every round holds only unprocessed files. Without it, listing alone would break the 30-second promise within hours at normal traffic (262 files took 2.7 seconds to list, 1,260 took 4 to 7 seconds). It is described with its before and after in the latency report, as required work rather than an improvement.
