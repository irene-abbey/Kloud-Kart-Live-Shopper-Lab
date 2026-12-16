# Data findings: the live shopper feed

## Summary

The feed is usable, but not as it arrives: 10 problems would change Nana's numbers if loaded as sent, and 3 things that look wrong are not. Every row sent is accounted for (Reconciliation, below).

Counts below are from that official run (cohort `cohort_1`, 16 December 2026) unless a finding says otherwise. Findings are ranked by the risk to Nana's trust in the purchase numbers.

## Reconciliation

In the official 10-minute run, 199 files carried 15,557 rows:

- 15,287 loaded as shopper events;
- 182 skipped as duplicates (128 exact copies, 51 copies under a recycled event_id, 3 copies differing only in an extra column);
- 88 quarantined, kept whole with a reason (48 unreadable times, 40 rows cut short).

15,287 + 182 + 88 = 15,557. The re-upload then sent 7,676 rows again in 99 files; all 7,676 were skipped as duplicates and nothing changed: 23,233 rows read = 15,287 + 7,858 + 88. `reconcile.py` checks these sums after every run.

## Findings

### 1. The same event arrives more than once, sometimes under another id

- **What:** 182 rows repeat an event already sent. 128 are exact copies in the same file. 51 are copies of another row in the same file with an old, recycled event_id put on them. 3 repeat an event and differ only in the extra `ab_variant` column.
- **How found:** grouped rows by event_id. Rows sharing an id but not content looked like separate events. Checking each one showed it identical, field for field apart from the id, to another row in its own file; the recycled id belonged to an event minutes earlier.
- **Effect if uncaught:** views, cart adds and purchases counted twice; 1.2% too many rows, all hidden from a simple id check that only compares whole rows.
- **Decision:** event_id is the key, first row seen wins (ADR-002). Comparing whole rows instead would have counted the 51 recycled-id copies as new events.

### 2. Whole files are re-uploaded

- **What:** the re-upload sent 99 files that had already landed, under new names: 7,676 rows, byte for byte the same.
- **How found:** ran the generator's re-upload and compared file contents.
- **Effect if uncaught:** an afternoon counted twice, exactly the call Nana fears.
- **Decision:** the event_id key makes every repeat harmless. Proven: loaded rows, scoreboard and quarantine unchanged after the re-upload (latency report).

### 3. Eleven spellings for three event types

- **What:** views as view (6,490), product_view (2,210), View (2,204), PAGE_VIEW (2,172); cart adds as add_to_cart (1,179), cart_add (432), AddToCart (382); purchases as purchase (225), PURCHASE (88), Purchase (72), checkout (63).
- **How found:** counted distinct values of event_type.
- **Effect if uncaught:** a count on purchase alone misses 223 of 448 purchases, half of them.
- **Decision:** every spelling reduced to view, cart_add or purchase (`settings.EVENT_TYPES`). checkout is treated as a purchase: it carries a quantity and price like the other purchase spellings and appears where they would. To confirm with the web team.

### 4. Five time formats, 48 times unreadable

- **What:** plain `2026-12-15 14:49:31` (12,392), with a time zone `2026-12-15T14:43:44+00:00` (2,013), milliseconds since 1970 (839), day first with minutes only `15/12/2026 14:50` (253), and 48 that are not times at all (`not_a_date`, empty, impossible dates).
- **How found:** classified every event_time by pattern.
- **Effect if uncaught:** rows dropped or put on the wrong day; day-first dates read month-first would move events by months.
- **Decision:** all four real formats read as UTC; the 48 are quarantined with the reason unreadable event_time. Day-first times lose their seconds, so those 253 events can be up to 59 seconds early in the minute counts.

### 5. Some events arrive hours late

- **What:** 14,737 events (95%) land within 30 seconds of happening, 125 within a minute, 543 between 1 and 30 minutes late, and 64 more than an hour late, from the previous day.
- **How found:** compared each event's time with the time its file landed.
- **Effect if uncaught:** a day's purchases would not match Finance if late events were dropped or put in the wrong day.
- **Decision:** the raw table keeps every event under its own time, so daily totals include late ones. The live scoreboard keeps each minute open 30 minutes (ADR-003): 61 loaded events were later than that, and 58 of them are left off the board; 3 landed before the cut-off existed and were counted.

### 6. Rows cut short

- **What:** 40 rows hold 4 to 11 of the 12 fields.
- **How found:** counted fields per row, respecting quoted commas.
- **Effect if uncaught:** values shifted into the wrong columns, or the job stopping on a bad row.
- **Decision:** quarantined whole with the reason, for example row cut short: 5 of 12 fields.

### 7. Prices in pesewas and prices as text

- **What:** 185 rows priced in pesewas (currency `GHp`), 100 times too large; 106 prices unreadable (`1,240.00`, `GHS 240.00`, `N/A`, `null`, empty).
- **How found:** counted currencies; compared each product's prices, which are otherwise one fixed value per product.
- **Effect if uncaught:** revenue inflated a hundredfold on those rows, or rows failing to load.
- **Decision:** pesewas divided by 100; unreadable prices left empty and noted in `data_issue`. The event still counts; only its value is missing.

### 8. Category text that is wrong for the product

- **What:** 68 rows give a category in a different spelling (`fashion`, `phones & accessories`, `Groceries ` with a trailing space), often naming another category than the product's own. Every correctly spelled row puts each of the 26 products in exactly one category.
- **How found:** cross-counted product and category.
- **Effect if uncaught:** the scoreboard credits views and purchases to the wrong category.
- **Decision:** category taken from the product's known category (`settings.PRODUCT_CATEGORY`), noted as category corrected. To confirm with the product team.

### 9. Missing or unknown products, sessions and cities

- **What:** 59 rows with no product_id, 48 with a product not in the catalogue (ids 50000 and up), 68 with no session_id, 81 with quantity 0 or negative, and 33 cities with a wrong region added (`Sunyani, Greater Accra`).
- **How found:** counted empty and out-of-range values.
- **Effect if uncaught:** funnel counts per product and per session become unreliable.
- **Decision:** the event is kept (it still happened in its category); the value is left empty and noted. Wrong regions are removed and the city kept.

### 10. Files without a header, and an extra column

- **What:** 7 of 199 files have no header line; 2 add a 13th column, `ab_variant`.
- **How found:** compared each file's first line with the documented header.
- **Effect if uncaught:** a reader told every file has a header loses each headerless file's first event; a fixed 12-column reader breaks on the extra column.
- **Decision:** lines are read without assuming a header and header lines dropped; `ab_variant` kept when present.

## Looked wrong, but is not

- **Gaps in file numbers.** Each run skips its first number (`events_000001`). The generator's own totals match what landed (199 files, 15,557 rows), so no file is missing.
- **Lagos.** 1,604 rows (10.3%) come from Lagos, priced in cedis, as regularly as Accra. Odd for a Ghanaian shop, but too steady to be an error; kept.
- **Guests.** 6,573 loaded events (43%) have no customer_id. These are guests, not missing data.

## Could not verify

- **Whether checkout means a purchase.** Treated as one. Holder: the web team. Cost if wrong: 63 purchases in this run would be overstated.
- **The product catalogue.** Learned from the feed's correctly spelled rows, not from a product list. Holder: the product team.
- **Which day Finance counts a late event in.** Raw keeps the event's own time; Finance may count by arrival. Holder: Finance. Cost if they differ: the 64 previous-day events per 10 minutes move between days.
- **Whether Lagos traffic is real.** Holder: the sales or delivery team.
- **What the recycled ids mean at the source.** Treated as duplicates on the evidence of finding 1. Holder: the web team.
- **A recycled id that points at a quarantined event.** Its copy would load once as a new event. Not seen in this data and not caught by `reconcile.py`. Holder: the web team, who can say how ids are reused.
