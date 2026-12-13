#!/usr/bin/env python3
"""Compare the current book in ClickHouse with ground_truth.json, market by market.

This script is the check, not the pipeline: it is the only place that reads
ground_truth.json. It reads the book through the public view book_current, the
same one a downstream consumer would use.

    python3 scripts/validate.py                      # from the host
    docker compose run --rm validate                 # from a container

Compared per market:
    best_bid, best_ask, second_bid, second_ask           same float64 (see below)
    spread                                               within 4 ulps of the price
    n_bid_levels, n_ask_levels, is_crossed               exact
    bids, asks  (the levels ground truth lists, top 25)  price same float64, size within tolerance
    bid_depth, ask_depth  (5 bands)                      levels exact, notional within tolerance

Prices: ground_truth.json was written from float64, so 6799828743.5150204 (our exact
7 dp Decimal) appears there as 6799828743.51502, its shortest float64 form. A price
matches when our Decimal converts to exactly the same float64: as strict as the file
allows, and nothing looser.

Notional tolerance is 1e-6 of the quote currency per level: ground truth rounds each
level's notional to about 6 dp and its depth figures add those rounded values up, so a
band of n levels may be off by up to n * 1e-6. The snapshot table stores 8 dp.

Exit code 0 when every ground-truth market passes, 1 otherwise. Standard library only.
"""

import json
import math
import os
import sys
import urllib.parse
import urllib.request
from decimal import Decimal

CH_URL = os.environ.get("CH_URL", "http://localhost:8123")
CH_USER = os.environ.get("CH_USER", "orderbook")
CH_PASSWORD = os.environ.get("CH_PASSWORD", "orderbook")
GROUND_TRUTH = os.environ.get(
    "GROUND_TRUTH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "ground_truth.json"),
)

NOTIONAL_TOL = Decimal("0.000001")

QUERY = """
SELECT market_id, market, book_status, snapshot_at, as_of,
       best_bid, best_ask, second_bid, second_ask, spread,
       n_bid_levels, n_ask_levels, is_crossed,
       bids, asks, bid_depth, ask_depth
FROM orderbook.book_current
FORMAT JSONEachRow
"""


def fetch_book():
    """Rows of book_current keyed by market_id (as a string, like ground truth)."""
    params = urllib.parse.urlencode({
        # Decimals as strings, so nothing passes through a float on the way.
        "output_format_json_quote_decimals": 1,
    })
    req = urllib.request.Request(f"{CH_URL}/?{params}", data=QUERY.encode())
    req.add_header("X-ClickHouse-User", CH_USER)
    req.add_header("X-ClickHouse-Key", CH_PASSWORD)
    with urllib.request.urlopen(req, timeout=30) as resp:
        lines = resp.read().decode().splitlines()
    rows = [json.loads(line, parse_float=Decimal) for line in lines if line]
    return {str(r["market_id"]): r for r in rows}


def dec(value):
    return None if value is None else Decimal(str(value))


def same_price(ours, truth):
    """Equal at the precision ground truth was written with (float64)."""
    if ours is None or truth is None:
        return ours is None and truth is None
    return float(Decimal(str(ours))) == float(truth)


def compare_market(ours, gt):
    """List of human-readable differences; empty means the market passes."""
    diffs = []

    for field in ("best_bid", "best_ask", "second_bid", "second_ask"):
        a, b = ours[field], gt[field]
        if not same_price(a, b):
            diffs.append(f"{field}: ours {a} vs truth {b}")

    # Ground truth's spread is float(best_ask) - float(best_bid), so it carries the
    # rounding of two floats: allow 4 ulps of the price (~4e-6 at 7e9 IRT).
    a, b = ours["spread"], gt["spread"]
    if (a is None) != (b is None) or (
        a is not None and abs(float(Decimal(str(a))) - float(b)) > 4 * math.ulp(float(gt["best_ask"]))
    ):
        diffs.append(f"spread: ours {a} vs truth {b}")

    for field in ("n_bid_levels", "n_ask_levels", "is_crossed"):
        a, b = int(ours[field] or 0), int(gt[field])
        if a != b:
            diffs.append(f"{field}: ours {a} vs truth {b}")

    for side in ("bids", "asks"):
        truth = gt[side]
        mine = ours[side][: len(truth)]
        if len(mine) < len(truth):
            diffs.append(f"{side}: ours has {len(mine)} levels, truth lists {len(truth)}")
        for i, (lv, (t_price, t_size)) in enumerate(zip(mine, truth), start=1):
            if not same_price(lv["price"], t_price):
                diffs.append(f"{side}[{i}] price: ours {lv['price']} vs truth {t_price}")
                break
            if abs(dec(lv["size_quote"]) - dec(t_size)) > NOTIONAL_TOL:
                diffs.append(f"{side}[{i}] size: ours {lv['size_quote']} vs truth {t_size}")
                break

    for side in ("bid_depth", "ask_depth"):
        for band, t in gt[side].items():
            mine = ours[side].get(band)
            if mine is None:
                diffs.append(f"{side}[{band}]: missing")
                continue
            if int(mine["levels"]) != int(t["levels"]):
                diffs.append(f"{side}[{band}] levels: ours {mine['levels']} vs truth {t['levels']}")
            if abs(dec(mine["notional"]) - dec(t["notional"])) > NOTIONAL_TOL * max(1, int(t["levels"])):
                diffs.append(f"{side}[{band}] notional: ours {mine['notional']} vs truth {t['notional']}")

    return diffs


def main():
    with open(GROUND_TRUTH) as f:
        truth = json.load(f, parse_float=Decimal)
    gt_markets = truth["markets"]

    try:
        book = fetch_book()
    except OSError as e:
        print(f"cannot read book_current from {CH_URL}: {e}")
        return 1

    print(f"ground truth snapshot: {truth['snapshot_ts']}")
    if book:
        any_row = next(iter(book.values()))
        print(f"our book: as_of {any_row['as_of']}, computed at {any_row['snapshot_at']}")
    print()

    passed = 0
    for market_id in sorted(gt_markets, key=int):
        gt = gt_markets[market_id]
        ours = book.get(market_id)
        if ours is None:
            print(f"FAIL  {market_id:>3} {gt['market']:<10} not in book_current (no fresh snapshot)")
            continue
        diffs = compare_market(ours, gt)
        if diffs:
            print(f"FAIL  {market_id:>3} {gt['market']:<10} {len(diffs)} difference(s)")
            for d in diffs:
                print(f"        {d}")
        else:
            passed += 1
            print(f"PASS  {market_id:>3} {gt['market']:<10} "
                  f"bid {ours['best_bid']}  ask {ours['best_ask']}  "
                  f"levels {ours['n_bid_levels']}/{ours['n_ask_levels']}")

    extra = sorted((m for m in book if m not in gt_markets), key=int)
    if extra:
        print()
        print("not in ground truth (not scored):")
        for m in extra:
            r = book[m]
            print(f"  -   {m:>3} {r['market']:<10} {r['book_status']}, crossed={r['is_crossed']}")

    total = len(gt_markets)
    print()
    print(f"{passed}/{total} markets pass")
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
