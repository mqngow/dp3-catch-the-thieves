# Card-swipe stream: message schema

The generator is a WebSocket server (`ws://<host>/practice?token=<your-token>`; a missing or unknown token is refused with HTTP 401). Every client receives the same stream. Nothing is replayed, so a client that is not connected misses data.

## Rounds

- A round starts at :00, :20, and :40 past each hour (UTC).
- Each round replays one simulated day (00:00 to 24:00) of a fictional city in about 19 real minutes. The message rate grows exponentially through the round, from roughly 40 to roughly 480 msg/s: 200,000 swipes plus about 90 cardholder notes per round, plus about 1,000 duplicate deliveries.
- After the last swipe the server sends `EOS`, then idles until the next round. Every delayed event is delivered before `EOS`.

Simulated time is compressed and not linear in real time. Use `event_time` and never your wall clock.

## Messages

All messages are JSON text frames with a `type` field.

### `HELLO`: on connect

Sent once, only to you, as soon as you connect. It confirms your token and tells you when the next round starts, so you can tell an idle connection between rounds from a dead one.

```json
{"type":"HELLO","endpoint":"practice","student_id":"abc1de","server_time":"2026-11-22T14:11:31Z","status":"waiting",
 "round_id":"20261122T142000Z","round_start":"2026-11-22T14:20:00Z","starts_in_secs":509}
```

The round fields describe the round this connection will receive. `status` is `"waiting"` (that round has not started; if you connected while another round was streaming, this is the next round, and nothing is sent until its `BOS`), `"streaming"` (you reconnected during a round whose `BOS` you already received, and you rejoin it where the stream is now; `starts_in_secs` is 0) or `"preparing"` (server just started; round fields are null). `endpoint` is `"practice"` or `"production"`. On `/production`, `HELLO` also has `production_run`: `"unused"` (your one run starts with the next `BOS`) or `"in_progress"` (you reconnected to your run). Production round IDs start with `prod-`. `HELLO` is not a data message and is not counted in `EOS.total_events`. Ignore it in your producer, or log it, but do not write it to the swipe topic.

### `BOS`: start of round

```json
{"type":"BOS","round_id":"20261116T142000Z","sim_date":"2030-01-08",
 "venue_events":[{"merchant_id":"M-98999","merchant_name":"Iron Corner venue","event_start":"2030-01-08T14:45:00.000Z"}]}
```

`venue_events` lists the scheduled events at stadiums and concert venues for the day.

### `swipe`: one card transaction

```json
{"type":"swipe","txn_id":"tx093b93ee7595","card_id":"C-017747","merchant_id":"M-91327",
 "merchant_name":"Willow Street retail","category":"retail","channel":"in_person",
 "amount":24.4,"currency":"USD","lat":38.09871,"lon":-78.52898,
 "event_time":"2030-01-08T09:14:01.077Z"}
```

| field | notes |
|---|---|
| `txn_id` | unique per transaction; carries no ordering information |
| `card_id` | about 3,000 cards per round |
| `category` | e.g. `grocery`, `restaurant`, `electronics`, `gift_card`, `transit`, `venue`, `online_retail` |
| `channel` | `in_person` or `online` |
| `lat`, `lon` | merchant location. For `online` this is the merchant's registered address, not where the card was |
| `event_time` | when the swipe happened (UTC, ms). Arrival order differs from event order |

### `cardholder_note`: free-text message from a cardholder

```json
{"type":"cardholder_note","note_id":"nt3f09a1c2b4","card_id":"C-017747",
 "text":"Heads up: my husband will be using our card in Phoenix from today through Friday. I'm staying home.",
 "event_time":"2030-01-08T11:16:10.512Z"}
```

| field | notes |
|---|---|
| `note_id` | unique per note |
| `card_id` | the card the note is about |
| `text` | free text written by the cardholder. Dates may be absolute ("Jan 6 to Jan 12", "01/06-01/12") or relative to the note's date ("from today through Sunday", "in about 3 weeks") |
| `event_time` | when the note was posted (UTC, ms) |

There are 90 notes per practice round (82–98 on production), arriving at no more than about 15 per real minute. Some are about travel and some are not.

### `EOS`: end of round

```json
{"type":"EOS","total_events":201080,"swipes":200000,"notes":90,"duplicates":990}
```

`total_events` is the exact number of data messages sent between `BOS` and `EOS` (`swipes` + `notes` + `duplicates`).

### Duplicate deliveries

About 0.5% of swipes are sent twice (at-least-once delivery). The copy is identical, including `txn_id`, and arrives 0 to 3 simulated seconds after the original. `EOS.duplicates` gives the count. Process each `txn_id` once.

## Delivery

Events arrive with network delay. Most are delayed by a few simulated seconds. A share (about 3.7%) arrives minutes late, and a small number from offline terminals arrive hours late in simulated time. Practice rounds always have the same number of delayed events; production rounds vary it slightly.

## Patterns to detect

1. **Impossible travel.** Two consecutive `in_person` swipes on the same card, consecutive by `event_time`, whose distance over elapsed time exceeds 900 km/h. Online purchases have no physical location. A cardholder note can explain swipes in another city (see `INSTRUCTIONS.md`).
2. **Card testing.** 5 or more transactions under $2.00 on one card within any 10-minute window of event time.
3. **Test then cash-out.** One or two tiny transactions followed within minutes by a large purchase at an electronics or gift-card merchant.
4. **Merchant burst.** A merchant suddenly sees dozens of distinct cards within a few minutes, far above its normal rate.

Each pattern has legitimate look-alikes in the stream.
