-- One row per market describing its current book: ladders and the metrics of brief §05.
--
-- Every market in the markets table gets a row, even one with an empty or one-sided
-- book: a market we could not build is marked (book_status, is_crossed), never dropped.
--
-- Definitions
--   best_bid / best_ask       highest resting bid, lowest resting ask
--   second_bid / second_ask   next distinct price on that side; NULL with one level
--   spread                    best_ask - best_bid, price units
--   spread_rel                spread / mid price
--   bid_gap / ask_gap         |best - second| on that side; NULL with one level
--   n_bid_levels / n_ask_lv   total distinct price levels on the side
--   bid_depth / ask_depth     per band k: levels whose price is within k of the touch
--                             (bid: price >= best_bid * (1 - k), ask: price <= best_ask * (1 + k),
--                             boundary included) and their summed size_quote
--   fill_impact_bid / _ask    per threshold T (quote currency): walk the ladder from the
--                             touch adding size_quote until the sum >= T, report
--                             |price at that level - touch| / touch. NULL if the whole side
--                             cannot absorb T. Thresholds depend on the quote currency.
--   is_crossed                1 when both sides exist and best_bid >= best_ask
--   book_status               two_sided, bid_only, ask_only, empty
--   stale_orders_excluded     open orders dropped by the staleness rule (see 070)
--   as_of                     stream watermark the book was built at
--
-- Money stays Decimal. Only ratios (spread_rel, fill impact) are Float64: they are not money.

CREATE OR REPLACE VIEW orderbook.book_metrics
AS
WITH
    [toDecimal64('0.001', 3), toDecimal64('0.005', 3), toDecimal64('0.01', 3),
     toDecimal64('0.02', 3),  toDecimal64('0.05', 3)]                     AS bands,
    ['0.001', '0.005', '0.01', '0.02', '0.05']                            AS band_names,
    CAST([50000000, 100000000, 200000000, 500000000,
          1000000000, 2000000000, 5000000000, 10000000000], 'Array(UInt64)') AS irt_thresholds,
    CAST([500, 2000, 5000, 10000, 20000, 50000, 100000], 'Array(UInt64)')    AS usdt_thresholds,

    -- One row per market and side, ladder sorted from the touch outwards.
    sides AS
    (
        SELECT
            market_id,
            side,
            arraySort((p, l) -> l, groupArray(price), groupArray(level))      AS prices,
            arraySort((s, l) -> l, groupArray(size_quote), groupArray(level)) AS sizes
        FROM orderbook.book_levels
        GROUP BY market_id, side
    ),
    stale AS
    (
        SELECT market_id, countIf(is_stale) AS stale_orders_excluded
        FROM orderbook.order_open
        GROUP BY market_id
    ),
    books AS
    (
        SELECT
            m.market_id                                   AS market_id,
            m.code                                        AS market,
            m.quote_ccy                                   AS quote_ccy,
            -- anyIf picks the side's arrays; a missing side gives an empty array.
            anyIf(s.prices, s.side = 'bid')               AS bid_prices,
            anyIf(s.sizes,  s.side = 'bid')               AS bid_sizes,
            anyIf(s.prices, s.side = 'ask')               AS ask_prices,
            anyIf(s.sizes,  s.side = 'ask')               AS ask_sizes,
            arrayCumSum(bid_sizes)                        AS bid_cum,
            arrayCumSum(ask_sizes)                        AS ask_cum,
            if(m.quote_ccy = 'IRT', irt_thresholds, usdt_thresholds) AS thresholds
        FROM orderbook.markets AS m
        LEFT JOIN sides AS s ON s.market_id = m.market_id
        GROUP BY m.market_id, m.code, m.quote_ccy
    )
SELECT
    b.market_id                                                         AS market_id,
    b.market                                                            AS market,
    b.quote_ccy                                                         AS quote_ccy,
    (SELECT max(event_ts) FROM orderbook.order_mirror)                  AS as_of,

    length(b.bid_prices)                                                AS n_bid_levels,
    length(b.ask_prices)                                                AS n_ask_levels,
    multiIf(n_bid_levels > 0 AND n_ask_levels > 0, 'two_sided',
            n_bid_levels > 0,                      'bid_only',
            n_ask_levels > 0,                      'ask_only',
                                                   'empty')            AS book_status,

    if(n_bid_levels >= 1, b.bid_prices[1], NULL)                        AS best_bid,
    if(n_ask_levels >= 1, b.ask_prices[1], NULL)                        AS best_ask,
    if(n_bid_levels >= 2, b.bid_prices[2], NULL)                        AS second_bid,
    if(n_ask_levels >= 2, b.ask_prices[2], NULL)                        AS second_ask,

    best_ask - best_bid                                                 AS spread,
    toFloat64(spread) / ((toFloat64(best_ask) + toFloat64(best_bid)) / 2) AS spread_rel,
    best_bid - second_bid                                               AS bid_gap,
    second_ask - best_ask                                               AS ask_gap,

    toUInt8(book_status = 'two_sided' AND best_bid >= best_ask)         AS is_crossed,

    -- Depth bands: Map(band -> (levels, notional)), same shape as ground_truth.json.
    mapFromArrays(band_names, arrayMap(k -> (
        arrayCount(p -> p >= best_bid * (1 - k), b.bid_prices),
        arraySum(arrayFilter((s, p) -> p >= best_bid * (1 - k), b.bid_sizes, b.bid_prices))
    ), bands))                                                          AS bid_depth,
    mapFromArrays(band_names, arrayMap(k -> (
        arrayCount(p -> p <= best_ask * (1 + k), b.ask_prices),
        arraySum(arrayFilter((s, p) -> p <= best_ask * (1 + k), b.ask_sizes, b.ask_prices))
    ), bands))                                                          AS ask_depth,

    -- Fill impact: Map(threshold -> relative move), NULL when the side is too thin.
    mapFromArrays(b.thresholds, arrayMap(t -> if(
        arrayFirstIndex(c -> c >= t, b.bid_cum) = 0, NULL,
        toFloat64(best_bid - b.bid_prices[arrayFirstIndex(c -> c >= t, b.bid_cum)]) / toFloat64(best_bid)
    ), b.thresholds))                                                     AS fill_impact_bid,
    mapFromArrays(b.thresholds, arrayMap(t -> if(
        arrayFirstIndex(c -> c >= t, b.ask_cum) = 0, NULL,
        toFloat64(b.ask_prices[arrayFirstIndex(c -> c >= t, b.ask_cum)] - best_ask) / toFloat64(best_ask)
    ), b.thresholds))                                                     AS fill_impact_ask,

    -- Full ladders, touch first: Array((price, size_quote)).
    arrayZip(b.bid_prices, b.bid_sizes)                                 AS bids,
    arrayZip(b.ask_prices, b.ask_sizes)                                 AS asks,

    ifNull(st.stale_orders_excluded, 0)                                 AS stale_orders_excluded
FROM books AS b
LEFT JOIN stale AS st ON st.market_id = b.market_id;
