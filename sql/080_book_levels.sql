-- Price levels: one row per market, side, price.
--
-- A level's size is the sum of the UNFILLED REMAINDER of the orders resting at that
-- price (amount1 - exchanged1), not the sum of their original sizes. It is reported
-- in quote notional (remaining * price, IRT or USDT), so sizes compare across markets,
-- and in base units for reference.
--
-- level = 1 is the touch: the highest bid, the lowest ask. Level numbers grow away
-- from the touch on each side.

CREATE OR REPLACE VIEW orderbook.book_levels
AS
SELECT
    r.market_id                              AS market_id,
    m.code                                   AS market,
    m.quote_ccy                              AS quote_ccy,
    if(r.side = 'buy', 'bid', 'ask')         AS side,
    r.price                                  AS price,
    row_number() OVER (
        PARTITION BY r.market_id, side
        ORDER BY if(side = 'bid', -r.price, r.price)
    )                                        AS level,
    sum(r.remaining_quote)                   AS size_quote,       -- unfilled remainder, quote ccy
    sum(r.remaining_base)                    AS size_base,        -- unfilled remainder, base units
    count()                                  AS order_count,      -- orders resting at this price
    countIf(r.bot)                           AS bot_order_count,  -- of those, flagged bot = true
    sumIf(r.remaining_quote, r.bot)          AS bot_size_quote    -- part of size_quote from bots
FROM orderbook.order_resting AS r
LEFT JOIN orderbook.markets AS m ON m.market_id = r.market_id
GROUP BY r.market_id, m.code, m.quote_ccy, side, r.price;
