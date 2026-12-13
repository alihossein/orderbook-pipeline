#!/usr/bin/env python3
"""What happens to the part B book when one order's versions land on different shards.

Analysis for docs/SHARDING.md, not part of the pipeline. Reads data/events.json only.
Each shard keeps its own latest version per id (what FINAL does locally); the shards'
resting orders are then added up, as a Distributed query would. Three placements:

    one shard            the reference: what the pipeline computes today
    shard by id          every version of an order on the same shard
    versions scattered   shard chosen per version (like rand(), or a consumer rebalance)

The resting predicate and the 24 h staleness rule are the same as sql/070.

    python3 scripts/shard_split_sim.py [path/to/events.json]
"""

import hashlib
import json
import sys
from datetime import datetime
from decimal import Decimal

SHARDS = 3
DAY_MS = 86_400_000


def load(path):
    events = []
    with open(path, "rb") as f:
        for line in f:
            try:
                e = json.loads(line)
                events.append(dict(
                    id=int(e["id"]), lsn=int(e["__LSN"]), op=e["__op"],
                    market=int(e["market_id"]), side=e["type"], mode=e["mode"],
                    state=e["state"], req_to_cancel=e["req_to_cancel"],
                    settled=e["settled_in_match"], amount1=Decimal(e["amount1"]),
                    exchanged1=Decimal(e["exchanged1"]), price=Decimal(e["price"]),
                    updated_ms=datetime.fromisoformat(e["updated_at"].replace("Z", "+00:00")).timestamp() * 1000,
                    event_ms=int(e["__EVENT_TS"]),
                ))
            except Exception:
                continue  # corrupt line: the pipeline sends it to the dead letter
    return events


def shard(*key):
    return int(hashlib.md5(repr(key).encode()).hexdigest(), 16) % SHARDS


def resting_orders(events, shard_of, watermark):
    """Latest version per (shard, id), then the resting predicate, union over shards."""
    latest = {}
    for e in events:
        k = (shard_of(e), e["id"])
        if k not in latest or e["lsn"] > latest[k]["lsn"]:
            latest[k] = e
    return [v for v in latest.values()
            if v["op"] != "d" and v["state"] == "active" and v["mode"] == "limit"
            and not v["req_to_cancel"] and not v["settled"]
            and v["amount1"] > v["exchanged1"] and v["price"] > 0
            and v["updated_ms"] >= watermark - DAY_MS]


def top_of_book(rows):
    tob = {}
    for r in rows:
        bid, ask = tob.get(r["market"], (None, None))
        if r["side"] == "buy":
            bid = r["price"] if bid is None else max(bid, r["price"])
        else:
            ask = r["price"] if ask is None else min(ask, r["price"])
        tob[r["market"]] = (bid, ask)
    return tob


def notional(rows):
    return sum((r["amount1"] - r["exchanged1"]) * r["price"] for r in rows)


def main():
    events = load(sys.argv[1] if len(sys.argv) > 1 else "data/events.json")
    watermark = max(e["event_ms"] for e in events)
    placements = {
        "one shard": lambda e: 0,
        "shard by id": lambda e: shard(e["id"]),
        "versions scattered": lambda e: shard(e["id"], e["lsn"]),
    }
    ref = resting_orders(events, placements["one shard"], watermark)
    ref_tob, ref_ids = top_of_book(ref), {r["id"] for r in ref}
    print(f"{len(events)} valid events, {len(ref_tob)} markets with a book\n")
    for name, shard_of in placements.items():
        rows = resting_orders(events, shard_of, watermark)
        tob = top_of_book(rows)
        ids = [r["id"] for r in rows]
        crossed = sum(1 for b, a in tob.values() if b is not None and a is not None and b >= a)
        print(f"{name}:")
        print(f"  resting rows {len(rows)}, distinct orders {len(set(ids))}, "
              f"orders that should not rest {len(set(ids) - ref_ids)}")
        print(f"  markets whose best bid or ask differs {sum(1 for m in ref_tob if tob.get(m) != ref_tob[m])}, "
              f"crossed markets {crossed}, resting notional x{float(notional(rows) / notional(ref)):.2f}")


if __name__ == "__main__":
    main()
