-- Retention for the mirror: what it keeps and for how long.
--
-- Keeps   every order whose latest version is open (state = 'active'), however old.
-- Drops   an order 8 days after its closing or deleting version was ingested.
--
-- Why the book needs nothing else: only open orders rest. A closed order is kept for a
-- while only so that its closing version keeps winning against older versions of
-- itself (deduplication by LSN). Once it is gone, an older 'active' version of the same
-- order that is still around, or redelivered, would win instead and come back to life
-- as a zombie. Two rules stop that:
--   8 days > Kafka retention (7 days): no redelivered message can be older than the
--            closing version it would beat; Kafka has already dropped it.
--   staleness (24 h, see 070): anything that does come back carries an updated_at
--            more than 8 days old, so order_resting ignores it.
--
-- Why ingested_at and not updated_at: ClickHouse evaluates TTL against the wall clock.
-- A TTL on updated_at would delete a replay of August data in December the moment it
-- merged. ingested_at is wall-clock time, and in production it trails updated_at by
-- seconds, so the two give the same result there.
--
-- No partition key, on purpose. ReplacingMergeTree only deduplicates inside a partition,
-- so all versions of an order must share one. A time partition on a column that changes
-- between versions (updated_at) would split an order across partitions; a constant one
-- (created_at) would make "drop old partitions" delete long-resting orders that are
-- still alive. The table stays small anyway: open orders plus 8 days of closed ones.
--
-- What it costs:
--   * history of closed orders is gone after 8 days (fills, cancellations). The book
--     does not need it; trade analytics would need their own table.
--   * a zombie (open forever, never closed) is never dropped. It is kept, flagged
--     is_stale and counted in book_metrics.stale_orders_excluded.
--
-- materialize_ttl_after_modify = 0: do not rewrite existing parts each time migrate
-- runs; merges apply the TTL as they happen.

ALTER TABLE orderbook.order_mirror
    MODIFY TTL toDateTime(ingested_at) + INTERVAL 8 DAY
        DELETE WHERE state = 'closed' OR is_deleted = 1
SETTINGS materialize_ttl_after_modify = 0;
