# Dataset notes

`events.jsonl` — one CDC change event per line, as delivered by the consumer.

| field | meaning |
|---|---|
| `id` | order id. **Not** unique per line — one id has many versions. |
| `__op` | `c` insert, `u` update, `d` delete, `r` snapshot read |
| `__LSN` | source-database commit sequence. Total order of truth. |
| `__EVENT_TS` | commit time, epoch ms |
| `__KAFKA_EVENT_TS` | broker append time, epoch ms. Always >= `__EVENT_TS`. |
| `type` | `buy` = bid, `sell` = ask |
| `mode` | `limit`, `market`, `stop_limit`, `oco`. Only `limit` rests. |
| `state` | `active`, `closed` |
| `price` | decimal-as-string, 7 dp |
| `amount1` / `exchanged1` | base ordered / base filled, 18 dp |
| `amount2` / `exchanged2` | quote ordered / quote filled, 18 dp |
| `req_to_cancel` | cancel requested; order is on its way out |
| `settled_in_match` | fully settled by the matching engine |
| `service` | `main`, `margin`, `bot` — several share one `market_id` |
| `bot` / `bot_type` | algorithmic order flag and family |

`markets.json` — `market_id` -> code (`BTC_IRT`) and quote currency.

`ground_truth.json` — the book the matching engine really held at
`snapshot_ts`. Provided so you can check yourself. Reproducing it from
`events.jsonl` is the exercise.

Timestamps are `Asia/Tehran` (+03:30). Money is decimal — treat it as such.
