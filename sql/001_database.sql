-- Applied in file-name order by the migrate service (see compose.yaml).
-- Every statement is idempotent (IF NOT EXISTS), so re-running is safe.

CREATE DATABASE IF NOT EXISTS orderbook;
