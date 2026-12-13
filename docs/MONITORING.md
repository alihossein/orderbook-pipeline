# Monitoring (part E)

What I would alert on, with the threshold and the query behind each alert. Nobody watches
a dashboard, so every alert is a query that returns **no rows when healthy** and one row per
problem otherwise. A scheduler runs it and sends a notification when it returns rows.

This is a design. The queries were run against this stack: each one returns nothing on
the healthy sample, and each one fires once its threshold is forced (for example
`> 30` changed to `> -1`). The scheduler and the notification routing were not set up.

## 1. Where it runs

Two kinds of signal, two tools:

- **Data and pipeline health** (is the book fresh, correct, complete?) lives in ClickHouse
  tables, so the alert is SQL. Grafana Alerting with the ClickHouse data source runs each
  query on a schedule and routes the result to Slack, Telegram or PagerDuty. No dashboard is
  needed for this; an alert rule is just a query, a condition and a contact point.
- **Infrastructure** (Kafka consumer lag, disk, memory, part counts) is metrics, so the
  standard path is Prometheus and Alertmanager: `kafka_exporter` for consumer-group lag, and
  ClickHouse's built-in Prometheus endpoint (the `<prometheus>` server setting, port 9363,
  not enabled in this compose file).

Consumer lag needs the second path. ClickHouse knows what it consumed, but not how far
behind the end of the topic it is; only Kafka knows the log-end offset.

Severity:

- **page**: someone acts now; the book is wrong or stale for traders.
- **ticket**: looked at during working hours; quality or capacity is drifting.

Thresholds assume production: a snapshot every 10 s (5 s in this stack), a
source-to-ClickHouse lag of a few seconds, and 70 M CDC rows per 7 days, about 116 messages
per second on average.

## 2. Alerts

| # | Alert | Threshold | Severity |
|---|---|---|---|
| A1 | Snapshot is stale | newest snapshot older than 30 s | page |
| A2 | Refresh is failing | exception or retry on the refresh view | page |
| A3 | Refresh is getting slow | last refresh took more than half the interval | ticket |
| A4 | Ingestion lag | p99 `ingested_at − event_ts` over 30 s in the last 5 min | page |
| A5 | Kafka consumer is broken | an exception in the last 5 min, or no poll for 60 s | page |
| A6 | Kafka consumer lag | more than 10,000 messages behind for 2 min | page |
| A7 | Market is crossed | `is_crossed = 1` in the last two snapshots of a market | page |
| A8 | Dead-letter rate | more than 0.1 % of messages in the last 15 min | ticket |
| A9 | New kind of bad message | an error value not seen before the last hour | ticket |
| A10 | Stale orders are growing | 5 or more new stale orders in a market within an hour | ticket |
| A11 | A market lost its book | two-sided 10 min ago and not now, or levels halved | ticket |
| A12 | Order split across shards | any order with versions on two shards (cluster only) | page |

### A1. Snapshot is stale (page)

The consumer-facing guarantee. `book_current` already hides snapshots older than 15 s; this
alert says so before a user notices an empty book. 30 s is three missed refreshes at the
production cadence.

```sql
SELECT dateDiff('second', max(snapshot_at), now64(3, 'Asia/Tehran')) AS age_s
FROM orderbook.book_snapshots
HAVING age_s > 30;
```

### A2. Refresh is failing (page)

Catches the cause behind A1: the refresh is erroring or retrying.

```sql
SELECT view, status, retry, exception, last_success_time
FROM system.view_refreshes
WHERE database = 'orderbook'
  AND (exception != '' OR retry > 0 OR last_success_time < now() - INTERVAL 30 SECOND);
```

### A3. Refresh is getting slow (ticket)

The scale risk named in the README: each refresh reads the whole mirror with `FINAL`, so its
duration grows with the mirror. Half the interval leaves room before refreshes start to
overlap. 2,500 ms is half of 5 s; in production it is 5,000 ms. Today it takes about 90 ms
for 26 k rows read.

```sql
SELECT view, last_success_duration_ms, read_rows
FROM system.view_refreshes
WHERE database = 'orderbook' AND view = 'mv_book_snapshot_refresh'
  AND last_success_duration_ms > 2500;
```

### A4. Ingestion lag (page)

`ingested_at − event_ts` is the time from the source commit to ClickHouse, per row. The brief
puts production at a few seconds; 30 s at the 99th percentile means traders see a book that
is half a minute old.

```sql
SELECT
    count()                                                               AS rows_5m,
    quantile(0.99)(dateDiff('millisecond', event_ts, ingested_at)) / 1000 AS p99_lag_s
FROM orderbook.order_mirror
WHERE ingested_at > now64(3, 'Asia/Tehran') - INTERVAL 5 MINUTE
HAVING p99_lag_s > 30;
```

In this sample the lag is months (the data is from August), so with a wider window this
fires; with the 5-minute window it is silent because nothing new arrives. That second case
is the real weakness: **when ingestion stops, A4 goes quiet, not red.** A5 and A6 cover it.

### A5. Kafka consumer is broken (page)

```sql
SELECT table, last_poll_time,
       arrayFilter(t -> t > now() - INTERVAL 5 MINUTE, exceptions.time) AS recent_errors
FROM system.kafka_consumers
WHERE database = 'orderbook'
  AND (last_poll_time < now() - INTERVAL 60 SECOND OR length(recent_errors) > 0);
```

`exceptions` keeps old entries: this stack still lists the "brokers are down" errors from its
first start, a day ago. Hence the 5-minute filter instead of "any exception".

### A6. Kafka consumer lag (page)

From Kafka, via `kafka_exporter` and Prometheus:

```promql
sum by (consumergroup) (kafka_consumergroup_lag{consumergroup="clickhouse-order-mirror"}) > 10000
```

for 2 minutes. 10,000 messages is about 90 s of traffic at the average rate. The same number
by hand:

```bash
kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group clickhouse-order-mirror
```

Here it shows lag 0 on all three partitions (5,383 + 5,482 + 5,443 = 16,308 messages).

### A7. Market is crossed (page)

A crossed book is wrong, whatever the cause: zombies, lost events, a bug. Two consecutive
snapshots, so a race inside one refresh does not page anyone.

```sql
SELECT market
FROM
(
    SELECT market, is_crossed
    FROM orderbook.book_snapshots
    WHERE snapshot_at > now64(3, 'Asia/Tehran') - INTERVAL 1 MINUTE
    ORDER BY market, snapshot_at DESC
    LIMIT 2 BY market
)
GROUP BY market
HAVING count() = 2 AND min(is_crossed) = 1;
```

It is not enough on its own. SHARDING.md shows a failure (split orders) that is badly wrong
and never crosses.

### A8. Dead-letter rate (ticket)

Debezium should not produce malformed messages at all, so a steady rate means a producer or
schema problem upstream. Ticket, not page: bad messages are kept and the book is built from
the good ones.

```sql
WITH
    (SELECT count() FROM orderbook.order_dead_letter
     WHERE received_at > now64(3, 'Asia/Tehran') - INTERVAL 15 MINUTE) AS bad,
    (SELECT count() FROM orderbook.order_mirror
     WHERE ingested_at > now64(3, 'Asia/Tehran') - INTERVAL 15 MINUTE) AS good
SELECT bad, good, bad / (bad + good) AS dead_letter_rate
WHERE bad > 0 AND dead_letter_rate > 0.001;
```

The denominator is approximate: the mirror merges versions, so it can undercount. This
sample would fire (26 bad out of 16,308 messages, 0.16 %), which is right: it was seeded with
corruption on purpose.

### A9. New kind of bad message (ticket)

A new `error` value is a new failure mode: a schema change upstream, or a new rule that
rejects good data.

```sql
SELECT error, count() AS n, min(received_at) AS first_seen
FROM orderbook.order_dead_letter
WHERE received_at > now64(3, 'Asia/Tehran') - INTERVAL 1 HOUR
  AND error NOT IN (
      SELECT DISTINCT error FROM orderbook.order_dead_letter
      WHERE received_at <= now64(3, 'Asia/Tehran') - INTERVAL 1 HOUR
  )
GROUP BY error;
```

### A10. Stale orders are growing (ticket)

The defect from FINDINGS: orders that stay `active` because their close never reached the
stream. The 268 in the sample are history; new ones mean the leak is still open. 5 in an
hour per market is a starting point, to be tuned from what production shows.

```sql
SELECT market, before, after, after - before AS new_stale
FROM
(
    SELECT market,
           argMin(stale_orders_excluded, snapshot_at) AS before,
           argMax(stale_orders_excluded, snapshot_at) AS after
    FROM orderbook.book_snapshots
    WHERE snapshot_at > now64(3, 'Asia/Tehran') - INTERVAL 65 MINUTE
    GROUP BY market
)
WHERE after >= before + 5;
```

### A11. A market lost its book (ticket)

A market that suddenly goes one-sided or empty, or loses half its levels, is either a real
market event or lost data. Either way someone should look.

```sql
SELECT market, before_status, now_status, before_levels, now_levels
FROM
(
    SELECT market,
           argMin(book_status, snapshot_at)                 AS before_status,
           argMax(book_status, snapshot_at)                 AS now_status,
           argMin(n_bid_levels + n_ask_levels, snapshot_at) AS before_levels,
           argMax(n_bid_levels + n_ask_levels, snapshot_at) AS now_levels
    FROM orderbook.book_snapshots
    WHERE snapshot_at > now64(3, 'Asia/Tehran') - INTERVAL 10 MINUTE
    GROUP BY market
)
WHERE (before_status = 'two_sided' AND now_status != 'two_sided')
   OR now_levels < before_levels / 2;
```

### A12. Order split across shards (page, cluster only)

The invariant from SHARDING.md section 6. A split order makes the book silently wrong, and
no other alert sees it.

```sql
SELECT count() AS split_orders
FROM (
    SELECT id
    FROM orderbook.order_mirror_distributed
    GROUP BY id
    HAVING uniqExact(_shard_num) > 1
)
HAVING split_orders > 0;
```

## 3. Infrastructure, from Prometheus

Standard rules, not specific to this pipeline: disk above 80 % on any ClickHouse node; active
parts per partition above 300 (inserts outrunning merges; ClickHouse rejects inserts at
3,000 by default); replication queue growing on a replica; Kafka under-replicated partitions
above 0 once the topic has more than one replica.

## 4. Upstream guardrail

A8 and A9 exist because the topic carries free-form JSON. With Debezium's Avro or Protobuf
converter and a schema registry, malformed messages are rejected at the producer and schema
changes are checked for compatibility before they ship. ClickHouse reads that directly
(`kafka_format = 'AvroConfluent'` with `format_avro_schema_registry_url`). The dead letter
would still be needed for values that are well-typed but wrong, such as a price of 0 on a
limit order, so A8 and A9 would stay, at a much lower expected rate.
