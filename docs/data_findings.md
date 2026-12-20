# Data findings: the live shopper feed

## Summary

The feed is usable, but not as it arrives: 12 problems would change Nana's numbers if loaded as sent, and 4 things that look wrong are not. Every row sent is accounted for (Reconciliation, below).

All counts are from the official run (cohort `cohort_1`, 16 December 2026: a clean start, the 10-minute feed, then the re-upload), recomputed from the raw files that run read by `jobs/findings_evidence.py` (`docs/evidence/findings_counts.md`). The script checks that the rows it reads equal the rows the job read: 298 files and 23,233 rows, a match. Money is the purchase value the rows carry (quantity times price, in cedis), so each finding says how far it would move purchase revenue. Purchase value sent once, cleaned: **GHS 985,223.47**.

All 12, ranked by danger to revenue: first by the purchase value each would move if uncaught, then, where the value cannot be priced, by how many rows it touches. The details follow, grouped by kind.

1. **Purchases under other spellings** (finding 5): GHS 509,742.48 of purchases missed by a count on `purchase` alone, more than half.
2. **Prices in pesewas, and unreadable prices** (finding 7): GHS 4,960.86 of purchases would read as GHS 496,086.00, adding GHS 491,125.14; 108 more prices unreadable.
3. **Whole files re-uploaded** (finding 2): GHS 390,216.41 counted a second time.
4. **The same event twice in a file** (finding 1): GHS 9,447.20 counted twice.
5. **Events over 30 minutes late** (finding 9): GHS 2,458.68 off the live scoreboard, though kept in the raw table.
6. **Category text wrong for the product** (finding 6): GHS 332.13 of purchases credited to the wrong category.
7. **Unreadable and day-first times** (finding 4): 48 rows unplaceable, 253 that a month-first reading would move by months.
8. **Missing or unknown products, sessions and quantities** (finding 11): 261 rows whose value or funnel step cannot be trusted.
9. **Rows cut short** (finding 10): 40 rows whose values would shift into the wrong columns.
10. **Files without a header, and an extra column** (finding 3): 7 files that would lose their first event, 2 that would break a fixed reader.
11. **Files that appear before they are complete** (finding 12): none read part-written in these runs, but each one would lose rows silently.
12. **A region added to the city** (finding 8): 34 rows placed in the wrong region; no revenue effect.

## Reconciliation

In the official 10-minute run, 199 files carried 15,557 rows:

- 15,287 loaded as shopper events;
- 182 skipped as duplicates (finding 1);
- 88 quarantined, kept whole with a reason (48 unreadable times, 40 rows cut short).

15,287 + 182 + 88 = 15,557. The re-upload then sent 7,676 rows again in 99 files; all 7,676 were skipped as duplicates and nothing changed: 23,233 rows read = 15,287 + 7,858 + 88. `reconcile.py` checks these sums after every run, and passed after every run on 16 and 20 December.

## Uniqueness: the same event more than once

### 1. The same event twice in one file, sometimes under another id

- **What:** 182 rows repeat an event already loaded. 131 are exact copies in the same file. 51 are copies of another row in the same file with an old, recycled event_id put on them. None differ in anything else.
- **How found:** grouped rows by event_id. Rows sharing an id but not content looked like separate events; checking each one showed it identical, field for field apart from the id, to another row in its own file, and the recycled id belonged to an event minutes earlier.
- **Effect if uncaught:** GHS 9,447.20 of purchases counted twice, and views and cart adds with them; hidden from any check that compares whole rows.
- **Decision:** event_id is the key, first row seen wins (ADR-002). Comparing whole rows instead would have counted the 51 recycled-id copies as new events.
- **Left over:** 3 loaded rows have the same content as another loaded row in their file apart from the id. Each is either a genuine repeat (the same shopper, product and second) or a recycled-id copy whose first row was quarantined, so it had no loaded id to collide with. The feed does not say which (Could not verify).

### 2. Whole files re-uploaded

- **What:** the re-upload sent 99 files that had already landed, under new names: 7,676 rows, byte for byte the same.
- **How found:** matched every file's content hash against the files already read; 99 matched.
- **Effect if uncaught:** GHS 390,216.41 of purchases counted a second time: an afternoon counted twice, exactly the call Nana fears.
- **Decision:** the event_id key makes every repeat harmless. Proven twice: on 16 December (7,676 rows) and on 20 December (49 files, 3,903 rows), every re-sent row was skipped, and loaded rows, the scoreboard and quarantine were unchanged (latency report).

## Format: one thing written several ways

### 3. Files without a header, and an extra column

- **What:** 7 of 199 files have no header line; 2 add a 13th column, `ab_variant`.
- **How found:** compared each file's first line with the documented header.
- **Effect if uncaught:** a reader that assumes a header loses each headerless file's first event; a fixed 12-column reader breaks on the extra column.
- **Decision:** lines are read without assuming a header, header lines are dropped, and `ab_variant` is kept when present.

### 4. Five time formats, 48 times unreadable

- **What:** plain `2026-12-15 14:49:31` (12,364 rows), with a time zone `2026-12-15T14:43:44+00:00` (2,013), milliseconds since 1970 (839), day first with minutes only `15/12/2026 14:50` (253), and 48 that are not times at all (`not_a_date`, empty, impossible dates).
- **How found:** classified every event_time by pattern.
- **Effect if uncaught:** rows dropped, or put on the wrong day; day-first dates read month-first would move events by months.
- **Decision:** the four real formats are read as UTC; the 48 are quarantined with the reason unreadable event_time. Day-first times lose their seconds, so those 253 events can be up to 59 seconds early in the minute counts.

### 5. Eleven spellings for three event types

- **What:** views as view (6,490), product_view (2,210), View (2,204), PAGE_VIEW (2,172); cart adds as add_to_cart (1,179), cart_add (432), AddToCart (382); purchases as purchase (225), PURCHASE (88), Purchase (72), checkout (63).
- **How found:** counted distinct values of event_type.
- **Effect if uncaught:** a count on `purchase` alone misses 223 of 448 purchases and GHS 509,742.48 of purchase value, more than half. The largest effect of any finding.
- **Decision:** every spelling is reduced to view, cart_add or purchase (`settings.EVENT_TYPES`). checkout is treated as a purchase: it carries a quantity and price like the other purchase spellings and appears where they would. To confirm with the web team.

## Validity: values that are wrong

### 6. Category text that is wrong for the product

- **What:** 71 rows give a category in a different spelling (`fashion`, `phones & accessories`, `Groceries ` with a trailing space), often naming another category than the product's own. Every correctly spelled row puts each of the 26 products in exactly one category.
- **How found:** cross-counted product and category.
- **Effect if uncaught:** views and purchases credited to the wrong category on the scoreboard: GHS 332.13 of purchases.
- **Decision:** category taken from the product's known category (`settings.PRODUCT_CATEGORY`), noted as category corrected. To confirm with the product team.

### 7. Prices in pesewas, and prices as text

- **What:** 185 rows priced in pesewas (currency `GHp`), 100 times too large; 108 prices unreadable (`1,240.00`, `GHS 240.00`, `N/A`, `null`, empty).
- **How found:** counted currencies; compared each product's prices, which are otherwise one fixed value per product.
- **Effect if uncaught:** the pesewas rows' GHS 4,960.86 of purchases would read as GHS 496,086.00, adding GHS 491,125.14: half again on top of all the real purchase value. The unreadable prices would stop rows loading, or count as zero.
- **Decision:** pesewas divided by 100; unreadable prices left empty and noted in `data_issue`. The event still counts; only its value is missing.

### 8. A region added to the city

- **What:** 34 rows have `, Greater Accra` added to the city, for example `Sunyani, Greater Accra`. 23 of them are cities outside Greater Accra.
- **How found:** counted city values containing a comma.
- **Effect if uncaught:** sales placed in the wrong region, and the same city counted under two names.
- **Decision:** the added region is removed and the city kept, for all 34 (for the 11 in Accra or Tema, see Looked wrong, but is not).

## Timeliness: events that arrive late

### 9. Some events arrive more than a day late

- **What:** of the 15,469 rows with a readable time (duplicates included), measured from the event's time to its file's landing time:
  - up to 30 seconds: 14,740 (95.3%);
  - 30 to 60 seconds: 119;
  - 1 to 30 minutes: 546;
  - 30 to 60 minutes: 0;
  - over 1 hour: 64, of which 14 on the same calendar day as their file and 50 on an earlier day; the latest was 1 day and 6 hours late.

  No event's time was after its landing, so the clocks agree.
- **How found:** compared each event's time with the time its file landed, taken from the tables (`batch_log`), because archiving copies files across the shared folder and resets their modification time.
- **Effect if uncaught:** GHS 2,458.68 of purchases arrive over 30 minutes late. Dropped, they would be missing from the day's total; counted on arrival, they would land in the wrong day.
- **Decision:** the raw table keeps every event under its own time, so daily totals include late ones. The live scoreboard keeps each minute open 30 minutes (ADR-003): the 64 over an hour late miss the board but stay in the raw table, and `reconcile.py` checks that every shortfall on the board is such an event.

## Completeness: values or rows missing

### 10. Rows cut short

- **What:** 40 rows hold 4 to 11 of the 12 fields.
- **How found:** counted fields per row, respecting quoted commas.
- **Effect if uncaught:** values shifted into the wrong columns, or the job stopping on a bad row.
- **Decision:** quarantined whole with the reason, for example row cut short: 5 of 12 fields.

### 11. Missing or unknown products, sessions and quantities

- **What:** 61 rows with no product_id, 49 with a product not in the catalogue (ids 50000 and up), 69 with no session_id, and 82 with a quantity of 0 or less.
- **How found:** counted empty and out-of-range values.
- **Effect if uncaught:** funnel counts per product and per session become unreliable, and a purchase with a quantity of 0 adds an event with no value.
- **Decision:** the event is kept (it still happened, in its category); the value is left empty and noted in `data_issue`.

## Delivery: how files arrive

### 12. Some files appear before they are complete

- **What:** the web team's generator, their model of the production feed, writes most files under a temporary name and renames them into place, but copies about 2% straight into the folder. Those files can be listed while they are still being written.
- **How found:** read the generator's file-writing code while deciding how the job should list files.
- **Effect if uncaught:** a job that reads a half-written file loads its first rows and, because the file is then marked as read, never reads the rest: events lost without any error.
- **Decision:** `reconcile.py` checks that the rows read equal the data lines now in the files, which catches exactly this. It passed after every run once the feed had stopped, so no file was read part-written. If it ever fails, the runbook says how to re-send the file under a new name; the event_id key makes the re-read rows that were already loaded harmless (runbook, section 5). To fix at the source: the web team should always rename, never copy.

## Looked wrong, but is not

- **`, Greater Accra` on Accra and Tema.** 11 of the 34 rows with the added region are in Accra or Tema, which are in Greater Accra, so the text is true. It is removed anyway, so that every row uses the city alone and the same city is never counted under two names.
- **Gaps in file numbers.** Each run skips its first number (`events_000001`). The generator's own totals match what landed (199 files, 15,557 rows), so no file is missing.
- **Lagos.** 1,604 rows (10.3%) come from Lagos, priced in cedis, as steadily as Accra. Odd for a Ghanaian shop, but too steady to be an error; kept.
- **Guests.** 6,675 rows (43%) have no customer_id. These are guests, not missing data.

## Could not verify

- **Whether checkout means a purchase.** Treated as one. Holder: the web team. Cost if wrong: 63 purchases in this run overstated.
- **The product catalogue.** Learned from the feed's correctly spelled rows, not from a product list. Holder: the product team.
- **Which day Finance counts a late event in.** The raw table keeps the event's own time; Finance may count by arrival. Holder: Finance. Cost if they differ: the 50 earlier-day events per 10 minutes move between days.
- **Whether Lagos traffic is real.** Holder: the sales or delivery team.
- **What the recycled ids mean at the source,** and whether the 3 loaded rows that repeat another row's content are genuine repeats or copies of a quarantined row (finding 1). Treated as duplicates and as new events respectively, on the evidence above. Holder: the web team, who can say how ids are reused.
