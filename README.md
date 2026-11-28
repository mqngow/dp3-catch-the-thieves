# DP3: Catch the Thieves :credit_card:

[![](https://img.shields.io/badge/Copy%20this%20Repo-%E2%86%92-1f883d?style=for-the-badge&logo=github&labelColor=197935)](https://github.com/uvasds-systems/dp3-catch-the-thieves/generate)

A server streams a full day of credit card swipes from a fictional city, sped up to about 19 minutes. Hidden in that stream are four kinds of fraud. Your job is to build a pipeline that catches them while the stream is running and reports each one to a grader.

The fraud rules themselves are simple. The hard part is the data: it comes in fast (up to about 480 messages a second), some of it arrives late and out of order, some of it is sent twice, and you can't rewind the stream if you miss something.

## How it fits together

```mermaid
flowchart LR
    A[WebSocket stream] --> B[Producer]
    B --> C[(Kafka: swipes)]
    C --> D[Detectors]
    D <--> R[(Redis)]
    D --> E[(Kafka: fraud-alerts)]
    E --> F[Alert sender]
    F --> G[Grader]
```

Everything runs in Docker and starts with `docker compose up`. Details are in [What to build](#what-to-build).

## Steps

1. **Get your token.** See [Authentication](#authentication).
2. **Build the stack:** a producer, one or more detectors, and an alert sender. See [What to build](#what-to-build).
3. **Write the four detectors.** See [Detecting fraud patterns 1–4](#detecting-fraud-patterns-14).
4. **Practice.** Run your stack against the practice stream as many times as you like. Each practice round tells you how you scored. See [Submission](#submission).
5. **Do your one graded run** against the production stream, no later than the round that starts at **11:40 pm Eastern on Wednesday, December 9**. You only get one.
6. **Answer the Canvas questions and turn in your code.** See [Deliverables](#deliverables).

## Things to know up front

- A new round starts at **:00, :20 and :40** past every hour. Each round opens with a `BOS` message and ends with an `EOS` message.
- The stream starts slow and speeds up over the 19 minutes, from about 40 messages a second at the start to about 480 at the end. Roughly half of all messages come in the last 5 minutes, so test that your pipeline can handle at least 500 a second.
- Each swipe has an `event_time`. Use it as your clock, not the time on your computer.
- Send each alert as soon as you find it. After `EOS`, you have **60 seconds** to send your final submission.
- Your whole stack must run within **2 CPUs and 4 GiB of memory**.

## Contents

- [The stream](#the-stream)
- [What to build](#what-to-build)
- [Keeping up with the stream](#keeping-up-with-the-stream)
- [Detecting fraud patterns 1–4](#detecting-fraud-patterns-14)
  - [Rules that apply to every pattern](#rules-that-apply-to-every-pattern)
  - [1. Impossible travel](#1-fraud-type-impossible-travel)
  - [2. Card testing](#2-fraud-type-card-testing)
  - [3. Test then cash-out](#3-fraud-type-test-then-cash-out)
  - [4. Merchant burst](#4-fraud-type-merchant-burst)
  - [Summary of detection rules](#summary-of-detection-rules)
- [Deliverables](#deliverables)
- [Submission](#submission)

---

## The stream

### Authentication

An authentication token has been generated for each student. Visit `http://8zbjmo41-data.pods.uvarc.io/token/<your-computing-id>` to retrieve yours.

### Stream / Endpoint Details

- **Practice server:** `ws://8zbjmo41-data.pods.uvarc.io/practice?token=<your-token>`. Connections without a valid token are refused with HTTP 401. On connect the server sends one `HELLO` message with your student ID and the seconds remaining until the next round starts; it is not a data message and is not counted in `EOS.total_events`. **You can connect to this as many times as you like.**
- **Production server:** `ws://8zbjmo41-data.pods.uvarc.io/production?token=<your-token>`. Production rounds run on the same schedule as practice rounds, as a separate stream. The structure is identical to practice (message formats, schedule, connection handling); only the content varies. **Counts are the same in every practice round, and different in production.** Every practice round has the same number of fraud cases per pattern, decoys, minutes-late events and cardholder notes. Each production round changes them: fraud cases and decoys by up to ±10%, minutes-late events and notes by up to ±9%. Do not hard-code or tune to the practice counts. **You get exactly one production run:**
  - Connect while a production round is *waiting* to start. Your run begins when your connection receives that round's `BOS`. Connecting and disconnecting before the `BOS` does not use your run.
  - You cannot start a run in the middle of a round. If you connect while a production round is already streaming, your connection waits for the next round, and your run begins with that round's `BOS`.
  - If your connection drops during your run, reconnect right away: you rejoin your own round where the stream is now. Anything sent while you were disconnected is lost.
  - After your round's `EOS`, the server closes your connection. Any later connection is refused (HTTP 403, "you have already used your one production run").
  - One connection per token at a time; a second simultaneous connection is refused (HTTP 409).
  - Only you can send alerts and submit for your production round.
  - **Production closes at 11:59 pm Eastern on Wednesday, December 9.** No production round starts after that time: the last one starts at **11:40 pm Eastern** (04:40 UTC on December 10) and its final submission is due by midnight. After that, `/production` refuses all connections (HTTP 403, "production is closed"). Do not wait for the last round; if something goes wrong there is no later one.
- A new round starts at **:00, :20 and :40** past every hour (UTC). Each round replays one simulated day of city activity (200,000 swipes from about 3,000 cards, plus about 90 free-text cardholder notes) in about 19 real minutes. The message rate grows steadily through the round.
- Both endpoints handle connections the same way. On connect you receive a `HELLO` message naming the round your connection will receive and the seconds until it starts. After that you receive nothing until that round's `BOS`. If you connect while a round is already streaming, you wait for the next round. The exception is a reconnect: if your connection drops during a round whose `BOS` you received, you rejoin that round where the stream is now. On `/production`, `HELLO` also says whether your run is `"unused"` or `"in_progress"` (see [Message formats](#message-formats)).
- Every round opens with a `BOS` message and closes with an `EOS` message giving the exact number of data messages sent in that round, e.g. `{"type":"EOS","total_events":201080,"swipes":200000,"notes":90,"duplicates":990}` (`total_events` counts duplicate deliveries). Every delayed event is delivered before `EOS`. Write your producer to listen for the `BOS` signal to begin recording a full run until `EOS`.
- **Nothing is replayed.** If your producer is not connected when a round starts, or drops messages, that data is gone.

**Reconnect if the WebSocket drops.** Wrap your connection in a loop: if it closes or errors before `EOS`, connect again with the same URL and token within a second or two. During a round you already joined, the reconnect puts you back in that round (on `/production`, the same run; `HELLO` says `"in_progress"`). Messages sent while you were disconnected are not resent, so reconnect quickly and count what you received. On `/production`, a reconnect can briefly get HTTP 409 while the server still holds your old connection; keep retrying. Stop on 401 or 403 (bad token, run already used, production closed). A minimal Python producer loop with the `websocket-client` library:

```python
import json, os, time
import websocket   # pip install websocket-client

URL = f"{os.environ['WS_URL']}?token={os.environ['WS_TOKEN']}"

def stream(handle):
    """Call handle(raw, msg) for every message from BOS through EOS, reconnecting on drops."""
    while True:
        try:
            ws = websocket.create_connection(URL)
            ws.settimeout(60)                        # no message for 60 s: treat the connection as dead
            while True:
                raw = ws.recv()
                msg = json.loads(raw)
                if msg["type"] == "HELLO":
                    print("HELLO", msg)              # not data; do not write it to Kafka
                    continue
                handle(raw, msg)                     # e.g. producer.produce("swipes", value=raw)
                if msg["type"] == "EOS":
                    ws.close()
                    return
        except websocket.WebSocketBadStatusException as e:
            if e.status_code in (401, 403):
                raise                                # bad token, run used, or production closed
            print("refused", e.status_code, "- retrying")   # 409 or 503
        except (OSError, websocket.WebSocketException) as e:
            print("connection lost:", e, "- reconnecting")
        time.sleep(1)
```

The fields you will see most:

| field | meaning |
|---|---|
| `type` | `"HELLO"`, `"BOS"`, `"swipe"`, `"cardholder_note"` or `"EOS"` |
| `txn_id` | unique transaction ID (no ordering information) |
| `card_id` | the card used |
| `merchant_id`, `merchant_name`, `category` | where it was used. `category` values include `grocery`, `restaurant`, `electronics`, `gift_card`, `transit`, `venue`, `online_retail` |
| `channel` | `"in_person"` or `"online"` |
| `amount`, `currency` | amount and currency (always `"USD"`) |
| `lat`, `lon` | merchant location (for `online`, the merchant's registered address) |
| `event_time` | when the swipe happened or the note was posted (UTC, ms). **This is the clock you work in.** |
| `note_id`, `text` | (`cardholder_note` only) the note's ID and the cardholder's free text. Dates in the text may be absolute ("Jan 6 to Jan 12", "01/06-01/12") or relative to the note's date ("from today through Sunday") |

#### Message formats

All messages are JSON text frames with a `type` field.

**`HELLO`**, sent once, only to you, on connect:

```json
{"type":"HELLO","endpoint":"practice","student_id":"abc1de","server_time":"2026-11-22T14:11:31Z","status":"waiting",
 "round_id":"20261122T142000Z","round_start":"2026-11-22T14:20:00Z","starts_in_secs":509}
```

The round fields describe the round this connection will receive. `status` is one of:

- `"waiting"`: that round has not started. If you connected while another round was streaming, this is the next round, and nothing is sent until its `BOS`.
- `"streaming"`: you reconnected during a round whose `BOS` you already received, and you rejoin it where the stream is now. `starts_in_secs` is 0.
- `"preparing"`: the server just started. The round fields are null.

On `/production`, `HELLO` also has `production_run`: `"unused"` (your one run starts with the next `BOS`) or `"in_progress"` (you reconnected to your run). Production round IDs start with `prod-`. Do not write `HELLO` to your swipe topic.

**`BOS`**, start of round. `venue_events` lists the day's scheduled events at stadiums and concert venues (used by pattern 4):

```json
{"type":"BOS","round_id":"20261116T142000Z","sim_date":"2030-01-08",
 "venue_events":[{"merchant_id":"M-98999","merchant_name":"Iron Corner venue","event_start":"2030-01-08T14:45:00.000Z"}]}
```

**`swipe`**, one card transaction:

```json
{"type":"swipe","txn_id":"tx093b93ee7595","card_id":"C-017747","merchant_id":"M-91327",
 "merchant_name":"Willow Street retail","category":"retail","channel":"in_person",
 "amount":24.4,"currency":"USD","lat":38.09871,"lon":-78.52898,
 "event_time":"2030-01-08T09:14:01.077Z"}
```

**`cardholder_note`**, free text from a cardholder about a card:

```json
{"type":"cardholder_note","note_id":"nt3f09a1c2b4","card_id":"C-017747",
 "text":"Heads up: my husband will be using our card in Phoenix from today through Friday. I'm staying home.",
 "event_time":"2030-01-08T11:16:10.512Z"}
```

**`EOS`**, end of round. `total_events` is the exact number of data messages sent between `BOS` and `EOS` (`swipes` + `notes` + `duplicates`):

```json
{"type":"EOS","total_events":201080,"swipes":200000,"notes":90,"duplicates":990}
```

## What to build

A stack that starts with `docker compose up` and contains at least:

1. **Producer:** connects to the WebSocket and writes every message, losslessly, to a Kafka topic (for example `swipes`).
2. **Detector(s):** A consumer of `swipes`, keep state in Redis, and write alerts to a `fraud-alerts` topic.
3. **Alert sender and submitter:** sends each alert from `fraud-alerts` to the grader **as soon as it is raised**, during the round. When `EOS` arrives, it waits for your consumers to finish, sends any remaining alerts, and then POSTs a final "done" message (see [Submission](#submission)). This must run automatically. You may not assemble the answer by hand. **You may run more than one consumer.** 
4. **Metrics log:** records running message counts throughout the run. Your Canvas answers depend on it (see [Canvas questions](#2-canvas-questions)).

You choose how to design your Python modules, topic partitioning, Redis data structures and topic TTLs. You will explain those choices in your Canvas answers.

### Reference code

The course repo, [uvasds-systems/ds3022](https://github.com/uvasds-systems/ds3022), has working examples of each piece of this stack. Start from these instead of from scratch.

**Producer**
- [`06_kafka/bluesky/bluesky-producer.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/bluesky/bluesky-producer.py): reads a WebSocket and publishes to Kafka with quixstreams, and reconnects with backoff when the connection drops. The Kafka publishing is commented out; the notes at the top of the file explain how to turn it on.
- [`06_kafka/throughput/backpressure-threaded.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/throughput/backpressure-threaded.py): buffers incoming messages so slow processing doesn't hold up reading from the socket.
- [`06_kafka/throughput/`](https://github.com/uvasds-systems/ds3022/tree/main/06_kafka/throughput): files `1-` through `5-` each show a common mistake that makes a producer fall behind.

**Detectors**
- [`06_kafka/bluesky/bluesky-consumer.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/bluesky/bluesky-consumer.py): a quixstreams consumer that keeps counts in Redis.
- [`06_kafka/partitions/consume.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/partitions/consume.py): several consumers splitting a topic's partitions in one consumer group.
- [`06_kafka/windowing/synthetic_sliding_windows.py`](https://github.com/uvasds-systems/ds3022/blob/main/06_kafka/windowing/synthetic_sliding_windows.py): sliding windows on event time, with a grace period for late events (useful for pattern 2).

**Redis**
- [`07_redis/basics.py`](https://github.com/uvasds-systems/ds3022/blob/main/07_redis/basics.py): setting keys and expiry times (TTLs).
- [`07_redis/geosearch.py`](https://github.com/uvasds-systems/ds3022/blob/main/07_redis/geosearch.py): Redis geo commands, including distance between points (useful for pattern 1).

These examples connect to a 3-broker cluster from your laptop (`127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092`). In this project there is one broker. From inside a container, connect to `redpanda-0:9092` for Kafka and `redis:6379` for Redis. From your laptop, use `127.0.0.1:19092` and `127.0.0.1:6379`.

**If you use Claude Code or another coding assistant:** clone the course repo next to this one (`git clone https://github.com/uvasds-systems/ds3022.git`) and tell your assistant to read the files listed above before writing your producer and detectors. They show the libraries and patterns used in this course (quixstreams, redis-py, `websocket-client`), and your assistant will match them more closely if it reads them first.

**Limit Docker Desktop to 2 CPUs and 4 GB of memory.** Go to Settings → Resources and set the CPU limit to 2 and the memory limit to 4 GB. Build and test with those limits in place. Your whole stack has to run inside them.

## Keeping up with the stream

- **Throughput.** The send rate climbs from about 40 to about 480 messages per second, and the last 5 minutes of a round carry roughly half of all messages. Your pipeline must sustain at least **500 msg/s**, or it will fall behind at the end of the round, exactly when you need to flush and submit within 60 seconds. Every practice submission reports `secs_after_eos`, so measure your margin before the graded run.
- **Common causes of falling behind:** one Redis round trip per operation (use pipelining), committing Kafka offsets after every message (commit in batches), and calling the LLM from the swipe path.
- **Memory.** To stay within the Docker Desktop limits (see [What to build](#what-to-build)), give each Redpanda broker a memory budget (`--memory`) and set Redis `maxmemory` so neither grows until the container is killed. Check usage with `docker stats`.
- **Multiple partitions and consumers.** Partitioning `swipes` and running several consumers is a good way to scale. If you do:
  - Choose the partition key to fit your detectors. Keying by `card_id` keeps each card's swipes and notes together. Merchant-based detection then needs a second topic keyed by `merchant_id`, or shared Redis structures.
  - `EOS` is a single message, so it lands on only one partition unless you send it to every partition. Your submitter must confirm that every consumer has finished before it collects alerts.
  - Writing `EOS` to every partition is one approach. You are welcome to devise other ways to determine that the stream has stopped reaching the other partitions, for example no messages for N seconds, or zero consumer lag on every partition. Explain the method you chose in your Canvas answers.

---

# Detecting fraud patterns 1–4

These four patterns are the only ones you detect and alert on, and the only ones graded. Each pattern below has legitimate activity planted next to it that looks similar. You are scored on **precision** (your alerts are real fraud) and **recall** (you found the fraud, in time), separately for each pattern, combined as F1 (see [How you are scored](#how-you-are-scored)).

## Rules that apply to every pattern

1. **Use `event_time`, never arrival time or your wall clock.** Simulated time runs far faster than real time and not at a constant rate. Any window measured in real seconds is wrong.
2. **Arrival order is not event order.** Most swipes arrive a few seconds after their `event_time`. Thousands arrive minutes late, and a few hundred arrive hours late (in simulated time). Before comparing swipes, order them by `event_time` within the relevant key (`card_id` or `merchant_id`). A late swipe must be inserted into its correct place in history, not appended to the end.
3. **Separate message types.** Only `"type":"swipe"` messages are transactions. `"cardholder_note"` messages are free text used by pattern 1 (see [Cardholder notes](#cardholder-notes-and-the-llm)). `BOS` starts a round and `EOS` ends it.
4. **Flush at `EOS`.** Every event has been delivered when `EOS` arrives. Evaluate any windows or partial sequences you are still holding at that point. Some fraud happens late in the simulated day, and you will miss it if you wait for data that will never come.
5. **Bound your state.** Keep only as much history per key as your longest rule needs, plus an allowance for late data, and expire the rest (for example with Redis TTLs).
6. **Expect duplicates.** About 0.5% of swipes are delivered twice, the copy arriving with the same `txn_id`. A duplicate always arrives within 5 simulated seconds of the original (not real seconds). Count each `txn_id` once. A duplicated probe or transit tap that is counted twice can push a legitimate card over a threshold and cost you a false positive.
7. **Alert only once per incident.** A single fraud incident can satisfy a rule several times as more swipes arrive. Deduplicate so each incident produces only one alert.

---

## 1. Fraud Type: Impossible travel

**What it is:** the same card is used in person at two places that are too far apart for the time between the swipes.

| step | attribute | rule |
|---|---|---|
| Filter | `channel` | keep only `"in_person"`. Drop every `"online"` swipe |
| Key by | `card_id` | |
| Order by | `event_time` | ascending, within each card |
| Compare | `lat`, `lon`, `event_time` | each swipe with the **previous in-person swipe on the same card by event time** |
| Compute | distance | great-circle (haversine) distance in km, Earth radius 6371 km |
| Compute | speed | `distance_km / hours_between_event_times` |
| Alert if | speed | **greater than 900 km/h** (also alert if the time difference is 0 and the distance is above 0) |

**Report:** `card_id`, the `txn_id` of the later swipe in the pair, and its `event_time`.

**Look-alikes to avoid:**
- **Online purchases.** For `"online"` swipes, `lat`/`lon` is the merchant's registered address, often in another city. It is not where the card was. Including online swipes produces thousands of false alerts.
- **Legitimate travelers.** Cardholders fly to other cities. A city swipe followed hours later by a swipe 1,000+ km away is normal at plane speed. Only the computed speed separates the two.
- **Shared cards.** Some cards are also carried by an authorized user (a spouse, child or business partner) who is in another city, while the owner keeps swiping at home. These swipes fail the speed check but are legitimate. The only evidence is a `cardholder_note` on that card, posted earlier, naming the city and dates. Suppress an alert only when a note on the same `card_id` names the city the remote swipe is in **and** its dates include the swipe's date. A note about a trip next month explains nothing today.
- **Late arrivals.** If a delayed swipe arrives after a newer one, comparing it with "the last swipe received", or using arrival time as the clock, invents false impossibilities. When a late swipe arrives, place it by `event_time` and check it against both its predecessor and its successor.

**State per card:** recent in-person swipes (`event_time`, `lat`, `lon`, `txn_id`), ordered by `event_time`, kept for a few simulated hours; plus any notes on the card that cover today (city, location, date range), kept until the end of the round.

### Cardholder notes and the LLM

Notes matter only for pattern 1: they are how you tell an authorized user's legitimate remote swipes from fraud. Patterns 2–4 never need the LLM. Notes are free text, so extracting the city and dates reliably is a job for a language model. A note that explains remote swipes is always posted (by `event_time`) before those swipes, and notes are never delayed, so if you process notes as they arrive you will usually have the answer before you need it. Use a free hosted model from NVIDIA:

- **Get a key.** Sign in at [build.nvidia.com](https://build.nvidia.com), open any model's page, and generate a free API key. The API is OpenAI-compatible: base URL `https://integrate.api.nvidia.com/v1`.
- **Pick a model.** Good choices for short JSON extraction: `meta/llama-3.3-70b-instruct` (most reliable), `qwen/qwen3-next-80b-a3b-instruct`, or `meta/llama-3.1-8b-instruct` (fastest).

Keep these constraints in mind:

- **Rate limit.** The free account allows **40 requests per minute**, shared across all your calls, so choose when to call wisely. There are about 90 notes per round, at no more than about 15 per real minute, so one call per note fits. **Never call the model per swipe.**
- **Structured output.** Ask for JSON such as `{"is_travel": true, "city": "Phoenix", "start": "2030-01-06", "end": "2030-01-10"}`, and give the model the note's `event_time` so it can resolve "today" and "Sunday". Validate the reply and retry or skip on malformed output; do not let one bad reply crash the consumer.
- **Latency and failure.** A call takes seconds and can fail. Call the model asynchronously, or from a separate consumer of the notes, so swipe processing never waits on it. Decide what happens to a pattern 1 alert while its card's note is still being processed.
- **Location.** Turn the extracted city into coordinates (the model can return approximate `lat`/`lon`, or use a small lookup table) and treat a remote swipe within about 100 km of it as matching.
- **Reproducibility.** Use temperature 0 and record the model name you used.


---

## 2. Fraud Type: Card testing

**What it is:** a thief checks that a stolen card works by making many tiny purchases in a short time.

| step | attribute | rule |
|---|---|---|
| Filter | `amount` | keep swipes with **`amount < 2.00`** (strictly less than) |
| Channel | `channel` | include both `"online"` and `"in_person"` |
| Key by | `card_id` | |
| Order by | `event_time` | ascending, within each card |
| Window | `event_time` | any **10-minute** span. Use a sliding window, not fixed clock-aligned buckets, which can split a burst across two buckets |
| Alert if | count | **5 or more** tiny swipes on one card within 10 minutes |

**Report:** `card_id`, the `txn_id`s in the window, and as `event_time` the time of the swipe that completed the count (the fifth tiny swipe).

**Look-alikes to avoid:**
- **Transit commuters.** `category` `"transit"` fares are small and recur several times a day on the same card, but they are at one or two merchants and spaced 30+ minutes apart. A rule that counts tiny swipes per day, or ignores the 10-minute window, flags them.
- **Out-of-order probes.** One probe in a burst may arrive minutes late. If you count by arrival, the burst can look like 4 swipes and then 1 more, and you miss it.

Card-testing probes usually hit a different `merchant_id` each time. That is consistent with the fraud, but it is not required for the rule.

**State per card:** `event_time` (and `txn_id`) of tiny swipes from the last 10+ minutes.

---

## 3. Fraud Type: Test then cash-out

**What it is:** a thief makes one or two tiny test purchases, then, within minutes, a large purchase of something easy to resell.

| step | attribute | rule |
|---|---|---|
| Key by | `card_id` | |
| Order by | `event_time` | ascending, within each card |
| Step A (probe) | `amount` | **1 or 2** swipes with `amount < 2.00` |
| Step B (cash-out) | `amount`, `category` | a swipe with **`amount >= 500.00`** and `category` **`"electronics"` or `"gift_card"`** |
| Sequence | `event_time` | step B comes **after** step A, **within about 15 minutes** of the last probe |
| Channel | `channel` | either step can be online or in person |
| Alert on | step B | |

**Report:** `card_id`, the `txn_id` of the large purchase, and its `event_time`.

**Look-alikes to avoid:**
- **Legitimate big purchases.** People buy laptops and gift cards. A large electronics or gift-card purchase with **no** tiny swipe shortly before it is not fraud.
- **Card testing.** Five or more tiny swipes is pattern 2. Cash-out needs one or two probes followed by the large purchase.
- **Order of arrival.** The large purchase can arrive before its probes. Hold a large purchase for a short while so a late probe can still complete the sequence, and decide at `EOS` at the latest.

This is a small per-card state machine (no probe → probe seen → cash-out). Consider sharing the per-card tiny-swipe history with pattern 2 instead of building it twice.

**State per card:** recent tiny swipes (last ~15 minutes) and any recent large electronics or gift-card purchase waiting to be matched.

---

## 4. Fraud Type: Merchant burst

**What it is:** a compromised merchant terminal suddenly processes a spike of many **different** cards in a few minutes, far above that merchant's normal traffic.

| step | attribute | rule |
|---|---|---|
| Key by | `merchant_id` | **not** `card_id` |
| Order by | `event_time` | ascending, within each merchant |
| Count | `card_id` | **distinct** cards per merchant in a short sliding window (a few minutes) |
| Baseline | `merchant_id`, `event_time` | that merchant's own normal distinct-card rate, for example over the preceding hours |
| Alert if | ratio | the short-window count is **dozens of cards** and **many times** that merchant's own baseline |
| Exclude | `category`, `BOS.venue_events` | swipes at `category` `"venue"` around the scheduled `event_start` times listed in the `BOS` message |

**Report:** `merchant_id`, and as `event_time` the time of the swipe that pushed the count over your threshold (a swipe inside the spike, not the start of your window).

**Look-alikes to avoid:**
- **Busy merchants.** Popular grocery stores and coffee shops routinely see dozens of cards in 10 minutes at peak hours. One fixed threshold for all merchants flags them. Compare each merchant with its own baseline.
- **Venue rushes.** Stadiums and concert venues see a legitimate surge of cards before each scheduled event. The `BOS` message at the start of each round includes `venue_events`, a list of that day's scheduled events, each with the venue's `merchant_id` and the event's `event_start` time. A surge of cards at that merchant in the hour around `event_start` is a legitimate crowd, not a burst.
- **Repeat cards.** Count distinct `card_id`s, not swipes.

**Partitioning:** if your swipes topic is keyed by `card_id`, one merchant's swipes are spread across partitions and consumers. Either repartition into a second topic keyed by `merchant_id`, or explain in your Canvas answers what approximation you accept instead.

**State per merchant:** `card_id`s seen in the short window, plus a rolling count or rate for the baseline.

---

## Summary of detection rules

Here are some rules for detecting patterns in fraud types 1–4 from above, in one table.

| # | key | filter | window / sequence | alert when |
|---|---|---|---|---|
| 1 | `card_id` | `channel == "in_person"` | consecutive swipes by `event_time` | speed > 900 km/h, unless a note on the card names that city and covers today |
| 2 | `card_id` | `amount < 2.00` | sliding 10 min | count ≥ 5 |
| 3 | `card_id` | `amount < 2.00`, then `amount >= 500.00` with `category in ("electronics","gift_card")` | probe(s) then large within ~15 min | 1–2 probes followed by large |
| 4 | `merchant_id` | exclude venues at scheduled events | short sliding window vs. own baseline | dozens of distinct cards, many times normal |

Patterns 1 and 2 have exact thresholds. Patterns 3 and 4 are described more loosely on purpose, so tune them against the practice rounds.

---

# Deliverables

| # | deliverable | when |
|---|---|---|
| 1 | **Graded-run alerts and submission** (automatic, from your stack) | alerts during the round; final submission within 60 seconds of the graded round's `EOS` |
| 2 | **Canvas questions** (7 questions) | after the graded run, by the deadline announced in class |
| 3 | **Code repository** | with your Canvas answers |

### 1. Graded-run submission

The graded run is your one production run (see [Stream / Endpoint Details](#stream--endpoint-details)), in any production round you choose that starts by **11:40 pm Eastern on Wednesday, December 9** (the last production round; production closes at 11:59 pm). Each production round uses a seed nobody has seen. You get one attempt: bring your stack up, connect to `/production` before a round starts, and let it run. Alerts are scored only if they arrive in time (see [Submission](#submission)), and your final submission must arrive within **60 seconds of `EOS`**.

For the graded round, the grader confirms that your submission was received but does **not** return scores. Scores are released after the Canvas deadline.

### 2. Canvas questions

Answer these in Canvas after your graded run, before you see your scores. Part B asks for numbers from your own logs, so during the graded run your stack must record, at least every 10 seconds of real time, running totals of swipes produced to Kafka and alerts written to `fraud-alerts`.

Part C is graded partly on how closely your predictions match your actual scores. Your production numbers will not equal your practice numbers (see [How you are scored](#how-you-are-scored)), so base your predictions on the range you saw across practice rounds and say how you expect production to differ.

**Part A: Your design**

1. In one answer, give a couple of sentences on each of the following: your Kafka topics; their partition counts and partition keys; the Redis TTLs you chose and why each is long enough but no longer; what your pipeline does when `EOS` arrives (including how your submitter knows the detectors have finished); and how you handle late events (how long, in simulated time, you wait before deciding, and what happens to a swipe that arrives after that).

**Part B: Your graded run (from your logs)**

2. What was `EOS.total_events`, and what was your `events_received` (data messages received from the WebSocket, duplicates included)? If they differ, where was data lost (WebSocket, producer, Kafka or consumer), and how do you know?
3. How many alerts did you submit for each pattern (1–4)?

**Part C: Predictions**

4. Predict your precision and recall for each of patterns 1–4 (eight numbers). For each value below 0.95, explain the specific mechanism you expect to cause it.
5. Which pattern do you expect to be your weakest? Describe one specific case or kind of swipe sequence your code would get wrong, and why.

**Part D: Reasoning**

6. Suppose your detector process crashed 15 minutes into the round and restarted 30 seconds later. Which alerts would be lost, duplicated, or still correct? Which state survives in Redis and which is lost, and how does your offset-commit strategy affect the result?
7. Suppose a new message type, `reversal`, could cancel an earlier swipe and arrive up to six simulated hours after it. Reversed swipes must not count toward any pattern. What would change in your code, state and TTLs?

### 3. Code repository

- `docker compose up` brings up the whole stack with no manual steps.
- A `README.md` explaining how to run it and how to point it at a different WebSocket URL and grader URL (use environment variables).
- Your code must not contain hard-coded answers, `card_id`s, `merchant_id`s or seeds from practice rounds.

### Grading

The project is worth 100 points.

**Graded run (50, scored automatically)**

| item | points | how it is measured |
|---|---|---|
| Detection accuracy | 40 | 10 per pattern (1–4): 10 × F1 ÷ 0.90, capped at 10. An F1 of 0.90 or higher earns full credit. |
| Lossless capture | 5 | your `events_received` equals `EOS.total_events` |
| On-time final submission | 5 | your first `/submit` after `EOS` arrives within 60 seconds; late or missing earns 0 |

**Code repository (25)**

| item | points |
|---|---|
| `docker compose up` starts the whole stack with no manual steps, within the 2 CPU / 4 GiB limit | 5 |
| Producer, detector(s), alert sender/submitter and the running-totals log are separate components, and Kafka topics are used as described in [What to build](#what-to-build) | 5 |
| State is kept in Redis with bounded TTLs; detectors use event time and handle late events | 5 |
| `EOS` handling: pending state is flushed, and the submitter confirms all consumers have finished before it submits | 5 |
| `README.md`, URLs set by environment variables, readable code, no hard-coded IDs, answers or seeds | 5 |

**Canvas answers (25)**

| item | points |
|---|---|
| Part A (question 1): your design | 7 |
| Part B (questions 2–3): your numbers, checked against the server's records of your run | 5 |
| Part C (questions 4–5): 3 for the reasoning, 2 for how close your predictions are to your actual scores | 5 |
| Part D (questions 6–7): 4 each | 8 |

---

# Submission

Your stack talks to the grader in two ways, both with your token:

```
Authorization: Bearer <your token>
Content-Type: application/json
```

**Reuse one HTTP connection, and retry on failure.** Opening a new connection occasionally takes 1 to 3 seconds; a reused connection takes tens of milliseconds per request. In Python, create one `requests.Session()` (or `httpx.Client()`) when your sender starts and send every request through it. The server or ingress may still close an idle connection, so catch connection errors and timeouts and retry the request a few times with a short pause. Retrying is safe: an identical alert sent twice is stored once (it is reported under `duplicates`). For your production `/submit`, a 409 saying a submission is already recorded means an earlier attempt got through.

```python
import os, time
import requests

GRADER = os.environ.get("GRADER_URL", "http://8zbjmo41-data.pods.uvarc.io")
session = requests.Session()                         # one session for the whole run
session.headers["Authorization"] = f"Bearer {os.environ['TOKEN']}"

def post(path, body, tries=5):
    """POST JSON to /alert or /submit, retrying on connection errors, timeouts and 5xx."""
    for i in range(tries):
        try:
            r = session.post(GRADER + path, json=body, timeout=10)
            if r.status_code < 500:
                return r                             # 200, or a 4xx to read and log
        except requests.RequestException as e:
            print(path, "failed:", e)
        time.sleep(0.5 * (i + 1))
    raise RuntimeError(f"{path} failed after {tries} tries")
```

### During the round: send each alert as soon as you raise it

```
POST http://8zbjmo41-data.pods.uvarc.io/alert
```

The body is one alert, or a JSON array of alerts. Every alert includes the `round_id` from that round's `BOS` message:

```json
{"round_id": "20261204T142000Z", "pattern": "impossible_travel", "card_id": "C-017747", "txn_ids": ["tx093b93ee7595"], "event_time": "2030-01-08T09:14:01.077Z"}
```

Other patterns use the same shape:

```json
{"round_id": "...", "pattern": "card_testing", "card_id": "C-552019", "txn_ids": ["tx...", "tx..."], "event_time": "2030-01-08T11:02:45.310Z"}
{"round_id": "...", "pattern": "test_then_cashout", "card_id": "C-310442", "txn_ids": ["tx..."], "event_time": "2030-01-08T15:40:12.004Z"}
{"round_id": "...", "pattern": "merchant_burst", "merchant_id": "M-44120", "event_time": "2030-01-08T19:31:07.880Z"}
```

- `pattern` is one of `impossible_travel`, `card_testing`, `test_then_cashout`, `merchant_burst`. Any other value is rejected with HTTP 400.
- `event_time` must be the event time of a swipe that is part of the incident: the triggering swipe for patterns 1 and 3, and the swipe that crossed your threshold for patterns 2 and 4. A time before the incident's first swipe or after its last does not match the case and counts as a false positive.
- `txn_ids` is optional and is not used for scoring, but it helps you debug.
- **Alerts cannot be taken back.** Once sent, an alert counts, right or wrong. Decide before you send.
- You can send at most **5,000 distinct alerts per round**. There are only a few hundred planted cases, so hitting the limit means a detector is misfiring.

**What `/alert` sends back.** A successful reply (HTTP 200):

```json
{"accepted": 1, "duplicates": 0, "stream_time": "2030-01-08T09:41:12.330Z"}
```

- `accepted`: alerts stored from this request.
- `duplicates`: alerts identical to ones you already sent this round. They are stored once and count once.
- `stream_time`: how far the stream had progressed, in simulated time, when your alert arrived. Compare it with your alert's `event_time` to see how quickly you are alerting.
- The reply never says whether an alert is correct.

Errors (the reply body is `{"error": "..."}` with a message explaining the problem):

| HTTP | meaning |
|---|---|
| 400 | malformed alert: bad JSON, missing `round_id` or `event_time`, unknown `pattern`, or mixed `round_id`s in one request |
| 401 | missing or unknown token |
| 404 | unknown `round_id` (only the last 12 rounds are accepted) |
| 409 | the round has not started yet |
| 429 | `"alert limit reached (5000 per round); your detector is producing too many alerts"`. The reply also gives `accepted`, `duplicates` and `rejected` counts for that request. Alerts beyond the limit are discarded. |

### After `EOS`: send a final submission within 60 seconds

```
POST http://8zbjmo41-data.pods.uvarc.io/submit
```

```json
{"student_id": "abc1de", "round_id": "20261204T142000Z", "events_received": 201080}
```

- `events_received` is the number of data messages (swipes and notes, duplicates included) your producer received from the WebSocket and wrote to Kafka. Compare it with `EOS.total_events`. A mismatch means you lost data.
- Do not put alerts in this message. Send every alert to `/alert`, including the ones you flush at `EOS`, before you submit.
- **Submit within 60 seconds of `EOS`.** An on-time submission of your graded run is worth 5 points (see [Grading](#grading)); a late or missing one earns 0 of those 5. Your accuracy score is the same either way.
- **You get one `/submit` for your production run.** The server accepts the first one after `EOS` and refuses any later one with HTTP 409, so make sure your alerts are all sent first. Practice rounds accept as many submissions as you like.

**What `/submit` sends back.** For practice rounds (HTTP 200):

```json
{
  "status": "received",
  "round_id": "20261204T142000Z",
  "student_id": "abc1de",
  "secs_after_eos": 4.2,
  "on_time": true,
  "events_received": 201080,
  "total_events": 201080,
  "alerts_received": 412,
  "score": {
    "score": 0.812,
    "patterns": {
      "card_testing": {
        "alerts": 120, "false_positives": 15,
        "cases": 107, "cases_found": 98, "cases_found_late": 4,
        "precision": 0.875, "recall": 0.916, "f1": 0.895
      },
      "impossible_travel": { "...": "same fields" },
      "test_then_cashout": { "...": "same fields" },
      "merchant_burst":    { "...": "same fields" }
    }
  }
}
```

- `secs_after_eos` and `on_time`: when your `/submit` arrived; on time means within 60 seconds of `EOS`.
- `score.score` is the round score (see [How you are scored](#how-you-are-scored)).
- `total_events` is the round's `EOS.total_events`, for comparison with your `events_received`.
- `alerts_received`: distinct alerts you sent to `/alert` for this round.
- Per pattern: `alerts` you sent; `false_positives` (alerts matching no case); `cases` planted; `cases_found` (caught on time); `cases_found_late` (matched, but too late to count toward recall); `precision` (share of your alerts that matched a case, on time or late); `recall` (share of cases caught on time); and `f1`.
- For your production round, `/submit` returns only a receipt: `status`, `round_id`, `student_id`, `secs_after_eos`, `on_time` and `alerts_received`. Scores are released after the Canvas deadline.

Errors: 400 (bad JSON, missing `round_id`, or alerts included), 401 (token), 404 (unknown `round_id`), 409 (`EOS` has not been sent yet for that round, or your production run already has a submission).

### How you are scored

**Matching.** Each planted fraud case has an identifying card (or merchant, for bursts) and an event-time window that runs from the case's first swipe to its last. An alert matches a case if it has the same pattern, names that card or merchant, and its `event_time` falls inside the window. Each case counts once, no matter how many alerts match it. An alert that matches no case is a false positive.

**Timeliness.** Fraud has to be stopped while it is happening. A case becomes detectable when the stream sends its last swipe. Your alert is **on time** if it arrives before the stream has moved more than **2 simulated hours** past that point. For cases near the end of the day, alerts sent within 60 seconds after `EOS` are also on time. A late alert that matches a case is not a false positive, but it does not count toward recall.

Two simulated hours lasts anywhere from about 3 real minutes (the busy morning, early in the round) down to about 25 real seconds (the late evening, when the stream is fastest). Collecting alerts and sending them all at `EOS` will score almost nothing.

**Score.** For each of patterns 1–4:

| measure | definition |
|---|---|
| precision | alerts that match a case (on time or late) ÷ alerts you sent |
| recall | cases caught on time ÷ cases planted |
| F1 | 2 × precision × recall ÷ (precision + recall); 0 if you sent no alerts or caught nothing |

Your **round score** is the average of the four F1 values, from 0 to 1. Each pattern counts equally, however many cases it has. Precision and recall both matter: an alert on everything has high recall and almost no precision, and a very cautious rule has the reverse; either way F1 is low. A second alert on a case already matched is not a false positive. [Grading](#grading) explains how F1 becomes points.

**Expect your production numbers to differ from practice.** Every round is new data: different cards, merchants, timing and late events. Production rounds also vary the number of fraud cases and decoys (up to ±10%), minutes-late events and cardholder notes (up to ±9%). Practice rounds all have the **same counts** (cases, decoys, late events, notes) but different content, so your practice scores also move from round to round. Production rounds have **different counts** from practice as well as different content. Run several practice rounds and look at the range, not your best round. Your production precision and recall will be higher on some patterns and lower on others, and a rule tuned too tightly to practice data will lose more.

**Practice rounds.** For practice rounds, `/submit` replies with your score: the round score, and for each pattern your alerts, false positives, cases found on time and late, precision, recall and F1. (For the graded round it only confirms receipt.) You can submit for any of the last 12 practice rounds, as often as you like. Use this to check your whole pipeline, and your timing, before the graded run.
