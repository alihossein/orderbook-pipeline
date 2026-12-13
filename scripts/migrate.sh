#!/bin/sh
# Applies sql/*.sql to ClickHouse in file-name order (001, 010, 020, ...).
# Every file uses IF NOT EXISTS, so running this again is safe.
# Stops at the first file that fails.

set -eu

HOST="${CH_HOST:-clickhouse}"
USER="${CH_USER:-orderbook}"
PASSWORD="${CH_PASSWORD:-orderbook}"

for f in /sql/*.sql; do
  echo "applying $(basename "$f")"
  clickhouse-client --host "$HOST" --user "$USER" --password "$PASSWORD" \
    --multiquery --queries-file "$f"
done

echo "all migrations applied"
