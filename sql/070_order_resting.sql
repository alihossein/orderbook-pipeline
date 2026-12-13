-- Which orders rest on the book.
--
-- order_open     every order whose latest version still looks open, plus an
--                is_stale flag. Kept so the stale ones stay visible and countable.
-- order_resting  the resting predicate: open AND NOT stale. The book is built from this.
--
-- Resting predicate, one line per condition:
--   latest version by LSN, not deleted  ReplacingMergeTree(lsn, is_deleted) + FINAL
--   state = 'active'                     closed orders are off the book
--   mode = 'limit'                       market orders execute or die; stop_limit and oco
--                                        wait off-book until triggered
--   NOT req_to_cancel                    cancel requested: on its way out, not matchable
--   NOT settled_in_match                 fully settled by the matching engine
--   amount1 > exchanged1                 something is left to fill
--   price > 0                            a limit order without a price cannot rest
--   updated_at >= watermark - 24 hours   not stale (see below)
--
-- In this sample the first six conditions already agree with state = 'active'.
-- They are kept on purpose: each one is a real way an order leaves the book, and the
-- predicate should not depend on the upstream state column always being right.
--
-- Staleness. 268 orders are still 'active' but were last touched between 8 Apr and
-- 16 Aug, while every other open order was touched on 24 Aug. They cross the fresh book
-- in every market: their close events never reached the stream. An order is stale when
-- its last update is more than 24 hours older than the watermark.
--   watermark   newest commit time seen in the stream (max event_ts), not wall clock,
--               so a replay or a paused consumer does not mark the whole book stale.
--   updated_at  the row's own last-modified time. It survives a Debezium re-snapshot
--               (op = 'r'), which would give an old order a fresh event_ts.
--   24 hours    the sample has no open order updated between 16 Aug 18:00 and
--               24 Aug 10:15, so any value from 2 hours to 7 days gives the same book.
--               24 hours is a business choice: it drops a real order that rests untouched
--               for more than a day. See FINDINGS.md.

CREATE OR REPLACE VIEW orderbook.order_open
AS
WITH
    (SELECT max(event_ts) FROM orderbook.order_mirror) AS watermark
SELECT
    market_id,
    id,
    type                                    AS side,       -- 'buy' = bid, 'sell' = ask
    price,
    amount1 - exchanged1                    AS remaining_base,
    -- Decimal256: remaining (18 dp) * price (7 dp) needs 25 dp and can exceed Decimal128.
    toDecimal256(amount1 - exchanged1, 18) * toDecimal256(price, 7) AS remaining_quote,
    user_id,
    bot,
    if(bot, if(bot_type = '', 'unknown', bot_type), '') AS bot_family,
    created_at,
    updated_at,
    lsn,
    watermark,
    updated_at < watermark - INTERVAL 24 HOUR AS is_stale
FROM orderbook.order_mirror FINAL
WHERE state = 'active'
  AND mode = 'limit'
  AND NOT req_to_cancel
  AND NOT settled_in_match
  AND amount1 > exchanged1
  AND price > 0;

CREATE OR REPLACE VIEW orderbook.order_resting
AS
SELECT *
FROM orderbook.order_open
WHERE NOT is_stale;
