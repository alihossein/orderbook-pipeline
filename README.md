# Reconstruct the Book

A Debezium-style CDC stream of `order_order` goes through Kafka into ClickHouse, where SQL
alone turns it into a per-market order book. The book is recomputed every 5 seconds,
served with a freshness bound and kept as history.

Read **[FINDINGS.md](FINDINGS.md)** first: it says how far the output can be trusted and why.

## Run it

You need Docker with Compose v2. Nothing else is needed on the host.

```bash
docker compose up -d
```

That single command:

1. starts Kafka (single broker, KRaft) and creates the `order_order` topic (3 partitions,
   7-day retention);
2. replays `data/events.json` into the topic, standing in for Debezium (`producer`);
3. starts ClickHouse and applies `sql/*.sql` in file order (`migrate`). The last
   ingestion file starts the Kafka consumer, and the book refreshes every 5 seconds.

After about a minute, check the result:

```bash
python3 scripts/validate.py
```

Expected output: one PASS line per ground-truth market, then `31/31 markets pass`, exit
code 0. The script uses only the Python standard library. Without Python on the host:

```bash
docker compose run --rm validate
```

Look at the book:

```bash
docker compose exec clickhouse clickhouse-client -u orderbook --password orderbook \
  -q "SELECT market, book_status, best_bid, best_ask, spread, is_crossed, data_lag_seconds FROM orderbook.book_current"
```

`data_lag_seconds` will be large: the sample is from August 2026, so the data is months
older than the moment it is served. In production it would be seconds.

Other useful commands:

| Command | Effect |
|---|---|
| `docker compose down -v` | Stop and delete all data (Kafka and ClickHouse volumes) |
| `FORCE=1 docker compose up producer` | Send the whole file again: a full redelivery. The book does not change |
| `docker compose run --rm migrate` | Re-apply the DDL. Every file is idempotent |
| http://localhost:8080 | Kafka UI, read-only |

**If bridge networking does not work on your machine** (for example behind a full-tunnel
VPN that captures 172.16.0.0/12), use host networking. Service names and DDL stay the same:

```bash
docker compose -f compose.yaml -f compose.hostnet.yaml up -d
```

The compose file is named `compose.yaml`, the current default name; `docker compose`
finds it without `-f`.

## Shape of the system

```
data/events.json
   │  producer (key = order id)
   ▼
Kafka topic order_order (3 partitions, 7 d)
   │
   ▼
order_queue            Kafka engine, every message as a raw string
   │  mv_queue_to_parsed       parse once, never throw (OrNull / OrZero)
   ▼
order_events_parsed    Null engine: a fan-out point, stores nothing
   ├─ mv_parsed_to_mirror        rows that parsed  ─►  order_mirror
   └─ mv_parsed_to_dead_letter   rows that did not ─►  order_dead_letter
                                                       │
order_mirror   ReplacingMergeTree(lsn, is_deleted), one current row per id with FINAL
   │
   ▼
order_open ─► order_resting    views: resting predicate + 24 h staleness rule
   │  + markets (reference table)
   ▼
book_levels, book_metrics      views: ladders and section 05 metrics, computed on read
   │  mv_book_snapshot_refresh    REFRESH EVERY 5 SECOND, APPEND
   ▼
book_snapshots         history, partitioned by day, TTL 30 days
   │
   ├─► book_current          latest snapshot per market, hidden if older than 15 s
   └─► book_levels_current   the same, one row per price level
```

The four concerns of the brief map to four layers:

| Concern | Where |
|---|---|
| Land the stream losslessly | `order_queue` → `order_events_parsed` → mirror or dead letter |
| One authoritative version per order | `order_mirror` (dedup by LSN) and `order_resting` |
| Derive the book on a cadence | `book_metrics` + `mv_book_snapshot_refresh` |
| Serve with a freshness guarantee | `book_current`, `book_levels_current` |

### DDL files, in apply order

Numbers go up in steps of 10, so a file can be inserted later without renaming others
(`075` was). Destinations are created before their sources, so the consumer (`060`) starts
only when everything downstream exists. A change to an existing table is a new `ALTER`
file (`140`), never an edit of an applied one.

| File | Creates |
|---|---|
| `001_database.sql` | database `orderbook` |
| `010_order_dead_letter.sql` | rejected messages, raw text plus the reason |
| `020_order_mirror.sql` | the mirror, `ReplacingMergeTree(lsn, is_deleted)`, money as `Decimal` |
| `030_order_events_parsed.sql` | the Null fan-out table |
| `040`, `041` | MVs: parsed rows to the mirror, rejected rows to the dead letter |
| `050_order_queue.sql` | the Kafka engine table |
| `060_mv_queue_to_parsed.sql` | parsing; starts consumption |
| `070_order_resting.sql` | `order_open`, `order_resting`: what rests on the book |
| `075_markets.sql` | reference table loaded from `markets.json` |
| `080_book_levels.sql` | one row per (market, side, price) |
| `090_book_metrics.sql` | one row per market: all metrics of section 05 |
| `100_book_snapshots.sql` | history table |
| `110_mv_book_snapshot_refresh.sql` | the 5 s refresh |
| `120`, `130` | serving views |
| `140_order_mirror_retention.sql` | TTL on the mirror |

Every file starts with a comment that explains its decisions. The ones most worth reading
are `060` (parsing and poison messages), `070` (the resting predicate), `090` (metric
definitions) and `140` (retention).

## Key decisions

- **Dedup key `(id, LSN)`.** The LSN is the only true commit order. `event_ts` and
  `updated_at` both pick the wrong version for some orders (see FINDINGS, Appendix B).
  `is_deleted` turns Debezium deletes into removals.
- **Never stop the consumer.** Every field is parsed with `OrNull` / `OrZero`. Rows that
  fail go to `order_dead_letter` with the raw text and the reason, in the same insert.
  Kafka offsets are committed after the write, so delivery is at-least-once and the LSN
  dedup absorbs the repeats.
- **Money is never `Float64`.** Prices and amounts are `Decimal` from the wire string on.
  `remaining × price` is computed in `Decimal256`. History stores prices as `Decimal(38,7)`
  and notionals as `Decimal(38,8)`. Only ratios (`spread_rel`, fill impact) are floats.
- **Timestamps** are stored in `Asia/Tehran`.
- **Staleness rule, 24 h against the stream watermark** (`max(event_ts)`), not the wall
  clock, so a replay of old data gives the same book. This is the heuristic FINDINGS
  discusses at length.
- **Refresh every 5 seconds.** One recomputation reads the mirror with `FINAL`: about
  70–130 ms and 70 MiB here, around 2% of one core. Its cost grows with the size of the
  mirror (open orders plus 8 days of closed ones), not with the number of markets. At the
  brief's production scale (about 70 million CDC rows a week) that is tens of millions of
  rows per refresh, which this design would not sustain every 5 s; see "With another day".
- **Freshness bound 15 s** (three refresh intervals). `book_current` returns nothing for a
  market whose latest snapshot is older, so a stalled refresh shows up as missing rows,
  not as a silently old book. It is tested by stopping the view: rows vanish within about
  20 s and return when it restarts. `data_lag_seconds` shows how old the data inside the
  snapshot is; on this replayed sample it is months, because the events are from August.
- **History:** partitioned by day, 30-day TTL, whole partitions dropped
  (`ttl_only_drop_parts`). Identical consecutive snapshots compress to about 35 bytes per
  row here, so 36 markets cost about 20 MB a day. A live book changes more, so plan for
  several times that.
- **Mirror retention:** closed or deleted orders are dropped 8 days after ingestion.
  8 days is longer than Kafka's 7-day retention, so a redelivered old version can never
  outlive the close that beats it. No partition key: background merges never cross
  partitions, so a time-based partition would keep old versions forever, make every
  `FINAL` refresh slower, and dropping a partition could bring a closed order back.

## Part E: sharding

[docs/SHARDING.md](docs/SHARDING.md) describes how the tables shard on 3 shards × 2 replicas
and what breaks in the part B query when one order's versions end up on different shards.
The damage is measured, not argued: `scripts/shard_split_sim.py` replays the sample with
versions scattered across shards. 2,127 closed orders come back, best bid or ask is wrong
in 27 of 33 markets, and `is_crossed` catches none of it.

```bash
python3 scripts/shard_split_sim.py
```

## Part E: monitoring

[docs/MONITORING.md](docs/MONITORING.md) lists 12 alerts, each with a threshold, a severity
(page or ticket) and the query behind it. Every query returns no rows when healthy. Data
alerts are SQL run by Grafana Alerting on ClickHouse; consumer lag and host metrics come
from Prometheus, since only Kafka knows how far behind the end of the topic the consumer
is. The queries were run against this stack, healthy and with each threshold forced; the
scheduler and notification routing were not set up.

## Isolation of ground truth

The pipeline never reads `ground_truth.json`. The ClickHouse server mounts nothing from
`data/`; `markets.json` is mounted into the `migrate` container only and loaded client-side. The
only container that mounts the ground truth is `validate`, which is a tool, not part of the
pipeline. It sits behind a compose profile, so `docker compose up` does not start it.

## What I cut

- **Part E**, except sharding and monitoring: per-order distance to touch, and bot
  participation by user and day.
- **Daily rollup** from the reference topology. Snapshot history covers 30 days; nothing
  downsamples it.
- **Verification of gaps, fill impact and `spread_rel`.** They follow the brief's
  definitions, but ground truth does not include them and I did not build an independent
  check.

## What was and was not tested

- **Verified:** the default bridge-network setup, from a fresh clone with no VPN:
  `docker compose down -v && docker compose up -d`, everything up and migrated in
  about 30 s, and validation passes 31/31. On that machine published ports answered
  on the host's LAN address but not on `localhost` (a host-side loopback restriction:
  Docker's own DNS lookups to 127.0.0.53 failed the same way), so the check ran with
  `CH_URL=http://<host-ip>:8123 python3 scripts/validate.py`. With the VPN on, traffic
  between containers fails and `kafka-init` times out; most development runs therefore
  used `compose.hostnet.yaml`, which changes only the networking.
- **Verified:** a clean start, checked with `docker compose down -v && docker compose up -d` (host
  networking): everything is up and migrated in about 25 s, and validation passes 31/31.
- **Not verified:** `docker compose run --rm validate`. The `python:3.12-slim` image could not be pulled
  here. The same script, run from the host, passes 31/31.

## With another day

1. **A rebalance test for the sharding design**: restart a consumer during a replay on a
   real 3-shard cluster and run the split check from `docs/SHARDING.md`.
2. **Wire up the alerts** from `docs/MONITORING.md`: Grafana Alerting on the ClickHouse
   queries, `kafka_exporter` and Prometheus for consumer lag, and a contact point.
3. **Per-market staleness thresholds** from the age distribution of live orders, and a
   watermark that ignores `event_ts` values ahead of the Kafka timestamp.
4. **A real migration tool** with a tracking table, so applied files are recorded instead
   of relying on every file being idempotent.
5. **Make the refresh independent of closed orders.** Today every refresh reads the whole
   mirror with `FINAL`, closed orders included, because the filter on `state` can only run
   after deduplication. At production volume I would feed a second, book-only table from
   the same parsed stream, with a much shorter TTL for closed orders: 24 h (the staleness
   threshold) plus a margin. A redelivered version older than that is stale anyway, and
   any younger one still meets its close. The refresh then reads roughly the open orders
   only, and the full mirror keeps its 8 days for audit. Then measure at 340 markets, and
   if it is still close to the interval, split the refresh by market range.
6. **Tests for level aggregation.** No two orders in the sample share a price, so
   summing orders into one level is not exercised. I would add a synthetic case.
