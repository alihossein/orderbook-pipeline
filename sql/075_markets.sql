-- Market reference table: market_id -> code (BTC_IRT) and quote currency.
-- Stands in for the markets table of the source database. Loaded from
-- data/markets.json, which compose mounts into the migrate container only.
--
-- FROM INFILE is read by clickhouse-client, not the server, so the server never needs
-- a mount of data/. (A read-only mount under /var/lib/clickhouse also breaks the
-- image's first-start chown.) The file is one JSON object, so it lands as one String
-- row in markets_raw and is unpacked into rows in SQL.
--
-- Reloaded on every migrate run (TRUNCATE + INSERT), so editing markets.json and
-- running migrate again is enough. In production this would be a CDC mirror or a
-- dictionary of the real markets table.

CREATE TABLE IF NOT EXISTS orderbook.markets
(
    market_id UInt16,
    code      LowCardinality(String),
    quote_ccy LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY market_id;

-- Staging: the raw file as one row. Emptied after every load.
CREATE TABLE IF NOT EXISTS orderbook.markets_raw
(
    json String
)
ENGINE = Memory;

TRUNCATE TABLE orderbook.markets_raw;

INSERT INTO orderbook.markets_raw FROM INFILE '/data/markets.json' FORMAT JSONAsString;

TRUNCATE TABLE orderbook.markets;

INSERT INTO orderbook.markets
SELECT
    toUInt16(kv.1)                       AS market_id,
    JSONExtractString(kv.2, 'code')      AS code,
    JSONExtractString(kv.2, 'quote_ccy') AS quote_ccy
FROM orderbook.markets_raw
ARRAY JOIN JSONExtractKeysAndValuesRaw(json) AS kv;

TRUNCATE TABLE orderbook.markets_raw;
