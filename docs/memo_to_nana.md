# Memo

**Memo to:** Nana Adjei, Head of Operations, Kloud Kart
**From:** Irene Djagbley Abbey, data engineering
**Date:** 20 December 2026
**Subject:** Live shopper numbers: ready for the fashion sale, fresh within 30 seconds, and nothing counted twice

## The short answer

**Ready for the fashion sale in five weeks: yes.** Shopper actions can be looked up about 5 to 8 seconds after they arrive, and 18 seconds at worst in testing, against your 30. The live scoreboard per category updates about every 20 seconds. Nothing is counted twice, even when an afternoon is sent again.

## What you asked for

- **Seeing carts that do not turn into purchases, while it happens.** Next to the scoreboard there is now a view that compares, per category, purchases with cart adds over the last 15 minutes against that category's usual rate, and flags "carts not converting" when it falls below half. When shoppers stop buying altogether, it shows within about 7 minutes. A weaker drop, such as a discount that converts a third fewer carts, does not reach the half-rate line and is not flagged, so it does not replace looking at the numbers. Quiet categories are marked "too few to judge" rather than flagged.
- **Re-sent files: safe, yes.** Every shopper action carries its own reference number, and a number already recorded is never recorded again. I re-sent 7,676 actions that had already arrived: purchases, the scoreboard and every total stayed exactly the same. The scoreboard only counts actions already recorded, so it is just as safe.
- **Late files: safe.** An action arriving late is recorded on the day it happened, so a day's purchases include it. The scoreboard waits 30 minutes for latecomers; the few later than that (about 4 in 1,000) are in the daily totals but not on the live board.
- **Hearing about problems from the system.** An email goes to the person on call when data is more than 30 seconds behind, when the scoreboard stops, or when the database cannot be reached, then once more when it recovers. It tells them what to check first.
- **Proof, not promises.** A check run after every incident shows that each action sent was recorded once, recognised as a repeat, or set aside with a reason.

## Is the system the right size?

**Bigger than you need for normal days.** It stays within 30 seconds at 19 times today's traffic, and tripled traffic during a flash sale took 13 seconds at worst. One risk: if a flash sale packed a whole extra day of shoppers into two hours, tripled volume in the test feed would reach about 1,000 actions a second, twice what this computer keeps up with; numbers would then arrive late until the rush passed, but none would be lost. At your real order volume, about 16 times lower, it stays well within. Today's traffic would be handled by a much simpler, single program on the same computer. I recommend keeping the current system through the fashion sale, because it is proven, and testing the simpler one in the two weeks after it. No cloud spending is needed either way.

## What I recommend

1. **Fix the duplicates and spellings at the source.** Owner: the website team lead. By 31 January 2027.
2. **Agree which day a late purchase belongs to.** Owner: Finance, with me. By 15 January 2027.
3. **Test the simpler setup after the sale.** Owner: data engineering (me). By 28 February 2027.

## What I could not verify

- **The scoreboard as a daily total:** it leaves out actions more than 30 minutes late. Daily totals for Finance come from the full record.
- **"Checkout" as a purchase, and the product-to-category list:** both inferred from the data, not confirmed by the website or product teams.
- **Whether the test traffic matches yours:** the simulator sends about 16 times more purchases a day than the 4,000 orders you quoted, so the system was tested well above your real volume.
- **The numbers on a server:** they come from one laptop.
