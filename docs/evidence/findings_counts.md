Official run: 298 files (199 sent once, 99 re-uploaded), 23233 data rows; the raw query read 23233. MATCH

Purchase value sent once, as cleaned: GHS 985,223.47

## Duplicates
- skipped as duplicates (an id already loaded): 182: 131 exact copies in the same file, 51 copies of a row in the same file under a recycled id, 0 with other differences; purchase value they would add: GHS 9,447.20
- rows loaded although another loaded row in the same file has the same content apart from the id: 3. Each is either a genuine repeat (the same shopper, product and second) or a copy under a recycled id whose first row was quarantined; the feed does not say which
- re-upload: 99 files, 7676 rows; purchase value counted again if uncaught: GHS 390,216.41

## Format
- event_type spellings: view 6490, product_view 2210, View 2204, PAGE_VIEW 2172, add_to_cart 1179, cart_add 432, AddToCart 382, purchase 225, PURCHASE 88, Purchase 72, checkout 63
- purchase value under a spelling other than 'purchase': GHS 509,742.48
- event_time formats: plain 12364, with time zone 2013, milliseconds since 1970 839, day first, minutes only 253, unreadable 48
- files without a header: 7; files with a 13th column: 2

## Validity
- prices in pesewas: 185 rows; purchase value GHS 4,960.86, which would read as GHS 496,086.00 if taken as cedis
- prices unreadable: 108 rows
- category text not the product's own: 71 rows; purchase value GHS 332.13
- city with ', Greater Accra' added: 34 rows; of them in Accra or Tema: 11

## Completeness
- rows cut short (fewer than 12 fields): 40
- product_id empty: 61; not in the catalogue: 49
- session_id empty: 69; quantity 0 or less: 82; customer_id empty (guests): 6675

## Timeliness (every row with a readable time, duplicates included)
- base: 15469 rows; event time after landing (clock difference): 0
- up to 30 s: 14740
- 30 to 60 s: 119
- 1 to 30 min: 546
- 30 to 60 min: 0
- over 1 hour: 64
- of the 64 over an hour: 14 on the same calendar day as their file, 50 on an earlier day; latest 1 day, 6:00:00.307000
- purchase value of rows over 30 minutes late: GHS 2,458.68
