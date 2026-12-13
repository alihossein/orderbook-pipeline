# Sharding (part E)

How this pipeline would run on the production cluster: **3 shards × 2 replicas**. This is a
design write-up, not a running setup. The one measured claim, what happens when an order's
versions split across shards, comes from `scripts/shard_split_sim.py`.

## 1. The rule everything follows

`ReplacingMergeTree` and `FINAL` deduplicate **inside one table part set on one server**.
On a cluster, that means inside one shard. So the invariant is:

> All versions of one order must live on the same shard.

The book is correct if and only if this holds. Everything below is about keeping it.

## 2. How each table is laid out

| Table | Local engine | Sharding |
|---|---|---|
| `order_mirror` | `ReplicatedReplacingMergeTree(lsn, is_deleted)` | `cityHash64(id)` |
| `order_dead_letter` | `ReplicatedReplacingMergeTree` | `cityHash64(kafka_partition, kafka_offset)` |
| `markets` | `ReplicatedMergeTree` | not sharded: a full copy on every node |
| `book_snapshots` | `ReplicatedMergeTree` | not sharded: one copy per replica, written once |

Each sharded table gets a `Distributed` table on top with the same sharding key. Replicas
of a shard hold identical data (replication is by part, merges are coordinated through
Keeper), so replication does not affect deduplication; only sharding does.

**Why `id` and not `market_id`.** Both keep an order's versions together, because neither
changes between versions. `market_id` would make the part B query entirely local, which is
attractive. I chose `id` because:

- A market cannot be split. The busiest market caps at one shard's capacity, and on real
  exchanges a few markets (BTC, USDT) carry most of the flow. This sample cannot show that:
  its orders are spread almost evenly over the 36 markets (1.9–3.6% each), so this is an
  assumption about production, not a measurement.
- With `id`, the extra cost is small and bounded. Each shard aggregates its orders into
  levels, and the initiator adds up at most a few hundred levels per market (section 4).

If production skew turns out to be mild, `market_id` with an explicit market-to-shard map
is the simpler option and I would switch.

**Dead letter** is keyed by Kafka position, so a redelivered bad message lands on the shard
that already has it and deduplicates there.

**Snapshots** are small (one row per market per 5 s). They are not worth sharding, and
keeping a full copy everywhere makes `book_current` a local read on any node.

## 3. Ingestion: the trap

Today one Kafka-engine table writes into local tables. On a cluster, the obvious move is a
Kafka table on each shard in the same consumer group, each writing locally. **That breaks
the invariant.** Kafka assigns partitions to consumers, and a rebalance (restart, deploy,
node loss) moves a partition to another shard. The next version of an order in that
partition is then written to a different shard than its earlier versions.

The producer key does not help. It is the order id, so an order stays in one Kafka
partition, but the partition does not stay on one shard.

The fix: the materialized views write into the **`Distributed`** tables, which route every
row by `cityHash64(id)` no matter which node consumed it. Two settings matter:

- `distributed_foreground_insert = 1`: the insert returns only after the shards have the
  rows, so Kafka offsets are still committed after the data is safe (at-least-once, as
  today).
- `insert_quorum = 2` on the local tables, if losing a not-yet-replicated block on a
  crashed replica is unacceptable.

## 4. The part B query on a cluster

With the invariant held, `FINAL` on each shard gives each order's true latest version, and
the book can be computed in two steps:

1. **On each shard:** apply the resting predicate to `order_mirror FINAL` and aggregate by
   `(market_id, side, price)`: size and order count. Sums can be added across shards, so
   partial levels are safe to merge.
2. **On the initiator:** add the partial levels by price, then rank levels, take best
   prices, cumulative sums, depth bands and fill impact. Those are not additive, so they
   must run after the merge.

`book_levels` already has this shape: aggregation first, ranking and metrics after. Over a
`Distributed` mirror, ClickHouse runs the `GROUP BY` as a two-stage aggregation on its own.

Two details:

- **The watermark** (`max(event_ts)`) must be global. Each shard's own maximum would differ,
  and a lagging shard would mark its orders stale. It is computed once over the
  `Distributed` table and passed into the shard queries.
- **The refresh** must run on one node, not on all six. With the database engine
  `Replicated`, refreshable materialized views coordinate so one replica runs each refresh;
  otherwise the view is created on one node only.

## 5. What breaks when one order's versions are on different shards

Each shard's `FINAL` keeps its own local winner. Shard A may hold the `active` version
while shard B holds the later `closed` one. A returns the order as resting; B returns
nothing. Summed over shards, the order is on the book.

Two failures follow:

- **Closed orders come back.** Any order with an older `active` version on another shard
  rests again: a zombie made by the cluster itself.
- **Orders count twice.** An order partly filled across shards rests on two shards with two
  different remaining sizes, and the level adds both.

Measured on this sample by `scripts/shard_split_sim.py`, assigning a random shard to every
version (what `rand()` sharding or repeated rebalances would do):

| Placement | Resting rows | Orders that should not rest | Best bid or ask wrong | Resting notional |
|---|---|---|---|---|
| One shard (today) | 1,312 | 0 | 0 of 33 markets | 1.00× |
| Shard by `id` | 1,312 | 0 | 0 of 33 | 1.00× |
| Versions scattered | 3,913 | 2,127 | 27 of 33 | 2.63× |

474 rows are orders counted twice. Worst of all, **no market is crossed**: the revived
orders are old versions of orders that sat at or near the touch and were then filled, so
they do not cross. `is_crossed`, the guard that catches the zombies in FINDINGS, does not
see this at all. The book is silently wrong.

## 6. Detecting and repairing a split

The invariant can be checked directly. A healthy cluster returns zero:

```sql
SELECT count() AS split_orders
FROM (
    SELECT id
    FROM orderbook.order_mirror_distributed
    GROUP BY id
    HAVING uniqExact(_shard_num) > 1
);
```

This becomes an alert (any value above 0), next to the stale-order and `is_crossed` alerts.

If a split happens anyway, there are two ways out:

- **Global deduplication**: `argMax(tuple(...), lsn) GROUP BY id` over the `Distributed`
  table. It is correct whatever the placement, but every order id crosses the network on
  every refresh. Fine for a repair, too costly as the normal path.
- **Re-sharding**: copy the affected ids to their correct shard
  (`INSERT INTO order_mirror_distributed SELECT ... WHERE id IN (...)`), then delete them
  from the wrong one. LSN deduplication makes the copy idempotent.

## 7. What I would check before trusting this

- The real skew per market, which decides between `id` and `market_id`.
- Refresh time with the two-stage aggregation at production volume.
- A rebalance test: restart one consumer during a replay and run the split check above.
