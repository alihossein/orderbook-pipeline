-- The current book, one row per market, side and price: the shape a charting tool wants.
--
-- book_snapshots stores each ladder as an array; this view unrolls the arrays of the
-- current snapshot (book_current), so it inherits the same freshness bound.
--
-- level           1 = touch, growing away from it
-- size_quote      unfilled remainder at this price, quote currency
-- cum_size_quote  running total from the touch: the curve of a depth chart

CREATE OR REPLACE VIEW orderbook.book_levels_current
AS
SELECT
    market_id, market, quote_ccy, snapshot_at, as_of,
    'bid'                        AS side,
    level,
    lv.price                     AS price,
    lv.size_quote                AS size_quote,
    cum                          AS cum_size_quote
FROM orderbook.book_current
ARRAY JOIN
    bids                         AS lv,
    arrayEnumerate(bids)         AS level,
    arrayCumSum(bids.size_quote) AS cum

UNION ALL

SELECT
    market_id, market, quote_ccy, snapshot_at, as_of,
    'ask'                        AS side,
    level,
    lv.price                     AS price,
    lv.size_quote                AS size_quote,
    cum                          AS cum_size_quote
FROM orderbook.book_current
ARRAY JOIN
    asks                         AS lv,
    arrayEnumerate(asks)         AS level,
    arrayCumSum(asks.size_quote) AS cum;
