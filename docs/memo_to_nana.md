# Memo

**Memo to:** Nana, Kloud Kart
**From:** Irene Djagbley Abbey, data engineering
**Date:** 16 December 2026
**Subject:** Live shopper numbers: fresh within 30 seconds, and a re-sent afternoon cannot be counted twice

## What I found

- **Fresh:** a shopper's action can be looked up 5 seconds after its file arrives, typically, and about 12 seconds at worst in testing. Your limit is 30.
- **Re-uploads are safe: yes.** I re-sent 7,676 shopper actions that had already arrived. Not one was counted again: purchases, the live scoreboard and every total stayed exactly the same.
- **The right size: more than enough.** It keeps within 30 seconds at 19 times today's traffic. Tripled traffic during a flash sale took 13 seconds at worst.
- **The feed itself is messy.** In ten minutes of traffic, 1 action in 85 was sent twice, sometimes under a recycled reference number; purchases came in four spellings; some prices came in pesewas instead of cedis; 64 actions arrived more than an hour late. Each is now corrected or set aside with a reason, and every action sent is accounted for.

**How sure I am:** for counts, very. A check runs after every incident and proves that each action was either kept once, recognised as a repeat, or set aside. **What would change the picture:** if the website team says checkout is not a purchase, purchases are overstated by about 1 in 7.

## What I built

- A loader that picks up each new file within seconds, cleans it, and records every action once.
- A live scoreboard per product category, updated about every 20 seconds, that only counts actions already recorded.
- An alarm that emails the on-call person when data is more than 30 seconds behind, and once more when it recovers.
- One change you did not ask for: processed files are moved aside. Without it, the system slowed through the day and would have broken the 30-second promise by the evening, at normal traffic.

## What I recommend

1. **Fix the duplicates and spellings at the source.** Owner: the website team lead. By 31 January 2027. The loader copes, but each fix at the source removes a way to be wrong.
2. **Agree which day a late purchase belongs to.** Owner: Finance, with me. By 15 January 2027. I count each action on the day it happened; Finance may count it on the day it arrived.
3. **Test a smaller, simpler setup before the next infrastructure review.** Owner: data engineering (me). By 28 February 2027. Today's traffic does not need the heavy system this runs on; one day's test will show whether a lighter one holds the same promises.

## What I could not stand behind

- **The scoreboard as a daily total.** It leaves out actions more than 30 minutes late, about 4 in 1,000. Daily totals for Finance come from the full record, not the board.
- **Checkout as a purchase, and the product-to-category list.** Both are inferred from the data, not confirmed by the website or product teams.
- **The test numbers on a server.** They come from one laptop; a server should do better, but I have not measured it.
