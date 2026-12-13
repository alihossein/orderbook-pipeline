#!/bin/sh
# Replays data/events.json into the Kafka topic, standing in for Debezium.
#
# - Every line is sent exactly as it is in the file, corrupt lines included.
#   Rejecting bad messages is the consumer's job (ClickHouse), not the producer's.
# - Message key = order id, so all versions of one order go to one partition.
#   Lines with no readable id get an empty key.
# - Lines are sent in file order, which is already out of commit (LSN) order.
# - Safe to re-run: if the topic already holds messages, it does nothing.
#   Set FORCE=1 to send everything again (simulates a full redelivery).
#
# Runs inside the apache/kafka image (see the producer service in compose.yaml).

set -eu

BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"
TOPIC="${TOPIC:-order_order}"
FILE="${FILE:-/data/events.json}"
BIN=/opt/kafka/bin
TAB="$(printf '\t')"

# Sum the end offsets of all partitions = number of messages ever written.
existing=$("$BIN/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
  | awk -F: '{ s += $3 } END { print s + 0 }')

if [ "$existing" -gt 0 ] && [ "${FORCE:-0}" != "1" ]; then
  echo "Topic $TOPIC already has $existing messages; nothing to do (set FORCE=1 to resend)."
  exit 0
fi

lines=$(wc -l < "$FILE")
echo "Sending $lines lines from $FILE to $TOPIC ..."

# Build "<key><TAB><original line>". The console producer splits on the first
# TAB: the left part becomes the key, the rest is the value, untouched.
#
# The file contains binary garbage (NUL bytes) on purpose. busybox awk treats a
# NUL as a line break and would split one bad message into two, so the original
# lines never pass through awk: keys are computed separately (NULs stripped) and
# glued back with GNU paste, which only splits on newline.
#
# Key: valid lines start with {"id":<digits>, so take the text between the first
# ':' and the first ','. Anything that is not all digits becomes an empty key.
KEYS=/tmp/keys.txt
cut -d, -f1 "$FILE" | cut -d: -f2 | tr -d '\000' \
  | awk '{ if ($0 ~ /^[0-9]+$/) print $0; else print "" }' > "$KEYS"

if [ "$(wc -l < "$KEYS")" -ne "$lines" ]; then
  echo "Key count does not match line count; refusing to send." >&2
  exit 1
fi

paste -d "$TAB" "$KEYS" "$FILE" \
| "$BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TOPIC" \
    --property parse.key=true \
    --property "key.separator=$TAB" \
    --producer-property acks=all \
    --producer-property enable.idempotence=true

total=$("$BIN/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
  | awk -F: '{ s += $3 } END { print s + 0 }')
echo "Done. Topic $TOPIC now holds $total messages:"
"$BIN/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC"
