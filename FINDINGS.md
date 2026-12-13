# FINDINGS

**In one line:** top of book matches ground truth in 31 of 31 markets, but only through a
staleness heuristic that this sample cannot validate. Correct for this snapshot;
conditionally trustworthy in production, for the reasons below.

## 1. Score against ground truth

`scripts/validate.py` compares the public view `book_current` with `ground_truth.json`.
**31/31 markets pass** on best and second bid/ask, spread, level
counts, `is_crossed`, the top-25 ladders and all ten depth bands. The five markets that
ground truth omits are still in the output and flagged: two `bid_only`, three `empty`.

What "match" means, and what it does not cover:
- Ground truth was serialised from floats: our exact price 6799828743.5150204 appears
  there as 6799828743.51502. Prices are therefore compared at float64 precision and
  notionals within 1e-6 per level. A decimal-exact comparison is impossible from that file.
- Gaps, fill impact and `spread_rel` are not in ground truth. They follow the brief's
  definitions but are **unverified**.
- No two resting orders in the sample share a price, so aggregating several orders into one
  level is **not exercised** by the data.

## 2. The defect: orders that never close

The naive book (latest version by LSN, `state = 'active'`, grouped by price) is crossed in
**36 of 36** markets.

- 268 of 1,580 open orders (**17%**) were last updated between 8 Apr and 16 Aug. Every
  other open order was updated on 24 Aug between 10:15 and 12:00. Nothing in between.
- They sit in all 36 markets. 126 of them cross their own market's fresh book. The engine
  would have matched those immediately, so they are not on its book.
- Raw footprint: **537 of 16,308 events (3.3%)**, 4.1% of the 6,604 orders. Each zombie has
  a create and at most one update. No close, cancel or delete ever arrives.
- Their last updates are spread evenly at 2–3 per day: a steady leak, not an outage.

Queries: Appendix A1–A4. The cause cannot be proven from the stream. The order closed in
the engine but the close never became a row change: a lost engine-to-database write, an
out-of-band cleanup, or events lost in CDC. The even spread fits the first best.

## 3. The fix is a heuristic. What it costs

Rule: an order rests only if `updated_at` is within **24 hours of the stream watermark**
(`max(event_ts)`), not the wall clock (`sql/070_order_resting.sql`).

- **Wrongly excludes** genuine orders untouched for more than 24 hours: good-till-cancel
  orders far from the touch, and quiet markets. These sit deep in the book, so depth and
  fill impact suffer before top of book does.
- **Wrongly includes** any zombie younger than 24 hours. If it crosses, `is_crossed = 1`
  exposes it. If it does not, it silently inflates depth.
- **The threshold is unvalidated.** No open order was updated between 16 Aug 18:00 and
  24 Aug 10:15, so any value from 2 hours to 7 days gives the same book. 24 hours is a
  business assumption, not a measurement.
- **The watermark can be corrupted.** One event with a future `event_ts` makes every order
  stale. The sample already shows that `event_ts` is noisy. The event with the latest
  timestamp (12:00:00.339, after the snapshot) has one of the lowest LSNs, and LSN and
  `event_ts` correlate at only 0.31 on the snapshot day. That is fine for a 24-hour clock,
  but useless for ordering events.

## 4. What a trader may act on

- **Act on**, in two-sided markets with `is_crossed = 0` and an acceptable
  `data_lag_seconds`: best bid/ask, spread, second level and gaps. These are verified and
  built from orders touched in the last two hours.
- **Directional only**:
  - Depth bands and fill impact. They are the first hit by wrongly excluded deep orders
    and by undetected zombies, and fill impact is unverified.
  - Level counts.
  - Bot participation. The flags disagree: 80 open-or-closed orders have `bot = true` with
    no `bot_type`, and 174 have `service = 'bot'` with `bot = false`. We do not know
    whether `bot = true` means only our own market makers.
- **Never**: any row with `is_crossed = 1`, or with `book_status` other than `two_sided`.

## 5. Making it genuinely accurate

Outside this pipeline:
1. **Find the leak.** Check whether the 268 ids are still `active` in `order_order` today.
   - If they are, the database disagrees with the engine. Persist closes transactionally
     (an outbox) and run a reconciliation job that closes orphans.
   - If they are not, CDC lost events. Monitor the replication slot, enable heartbeats,
     and repair with a Debezium incremental snapshot.
2. **Get the truth from the engine.** Have the matching engine publish a periodic book
   snapshot or a per-market sequence number. Reconcile against it and retire the heuristic.
3. **Keep money exact everywhere.** Ship it as decimal strings in every artifact, ground
   truth included.

Inside it:
- Alert on stale orders per market and on `is_crossed`.
- Set per-market thresholds from the observed age distribution of live orders.
- Ignore any `event_ts` that runs ahead of the Kafka timestamp when computing the watermark.

---

## Appendix A: measurement queries (ClickHouse)

```sql
-- A1  open orders, stale ones, share of all orders
SELECT count() AS open_orders, countIf(is_stale) AS stale,
       round(100 * stale / open_orders, 1) AS pct_open,
       uniqExactIf(market_id, is_stale) AS markets_with_stale,
       (SELECT uniqExact(id) FROM order_mirror) AS all_orders,
       round(100 * stale / all_orders, 1) AS pct_all
FROM order_open;
-- 1580 | 268 | 17 | 36 | 6604 | 4.1

-- A2  naive book: crossed markets
WITH tob AS (
  SELECT market_id, maxIf(price, side = 'buy') AS bb, minIf(price, side = 'sell') AS ba,
         countIf(side = 'buy') > 0 AND countIf(side = 'sell') > 0 AS two
  FROM order_open GROUP BY market_id)
SELECT countIf(two) AS two_sided, countIf(two AND bb >= ba) AS crossed FROM tob;
-- 36 | 36

-- A3  stale orders that cross their market's fresh book
WITH fresh AS (
  SELECT market_id, maxIf(price, side = 'buy') AS bb, minIf(price, side = 'sell') AS ba,
         countIf(side = 'buy') AS nb, countIf(side = 'sell') AS na
  FROM order_resting GROUP BY market_id)
SELECT count() AS stale,
       countIf((o.side = 'buy'  AND f.na > 0 AND o.price >= f.ba)
            OR (o.side = 'sell' AND f.nb > 0 AND o.price <= f.bb)) AS crossing
FROM order_open AS o LEFT JOIN fresh AS f USING market_id
WHERE o.is_stale;
-- 268 | 126

-- A4  the empty gap that makes any threshold from 2 h to 7 d equivalent
SELECT maxIf(updated_at, is_stale) AS newest_stale,
       minIf(updated_at, NOT is_stale) AS oldest_fresh,
       any(watermark) AS watermark
FROM order_open;
-- 2026-08-16 18:00:00 | 2026-08-24 10:15:03 | 2026-08-24 12:00:00.339

-- A5  rejected messages (dead letter)
SELECT error, count() FROM order_dead_letter FINAL GROUP BY error;
-- invalid_json 19 | bad:price 6 | bad:market_id 1
```

The raw-event footprint (537 events) was counted over `data/events.json` by order id,
because the mirror keeps only the latest version of each order.

## Appendix B: other stream defects (all handled)

- **Rejected messages.** 26 were captured in `order_dead_letter`; the consumer never stopped.
  - Seven of them can be read. Each is older than, or equal to, the latest valid version
    of its order, so dropping them changes no state.
  - The other 19 are truncated before `__LSN`. If one of them was an order's close, that
    order is another zombie; the data cannot rule this out.
- **Redelivery and ordering**, measured on the raw file:
  - 223 exact redeliveries.
  - 8,170 events out of LSN order.
  - 1,336 orders where `max(updated_at)` picks the wrong version.

  Deduplication is by `(id, LSN)`: `ReplacingMergeTree(lsn, is_deleted)`. An independent
  Python reference agrees on all 5,836 surviving orders.
- **Bot attribution.** Orders are classified by `bot`. `bot_type` gives the family
  (`unknown` when empty). `service = 'bot'` is ignored as a bot signal.
