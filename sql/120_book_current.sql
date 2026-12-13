-- The current book: the latest snapshot of every market that is still being computed.
--
-- Freshness bound: a market appears only if its latest snapshot is at most 15 seconds
-- old (3 refresh intervals of 5 s, so one slow or skipped refresh does not blank the
-- book). If the refresh stops, for all markets or for one, the rows age past 15 s and
-- drop out on their own: no cleanup job, nothing lingers.
--
-- The bound is on snapshot_at (did we compute it?), not on as_of (how recent is the
-- data?). Data lag is exposed as data_lag_seconds so a consumer can judge it; filtering
-- on it would empty the book during a replay or a consumer backlog, which is a different
-- alarm (see monitoring in the README).
--
-- Crossed or one-sided markets are kept and flagged (is_crossed, book_status).

CREATE OR REPLACE VIEW orderbook.book_current
AS
SELECT
    *,
    dateDiff('second', as_of, snapshot_at) AS data_lag_seconds
FROM orderbook.book_snapshots
WHERE snapshot_at >= now64(3, 'Asia/Tehran') - INTERVAL 15 SECOND
ORDER BY market_id, snapshot_at DESC
LIMIT 1 BY market_id;
