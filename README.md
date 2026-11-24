# DP3: Catch the Thieves :credit_card:

In this project you will build a streaming pipeline that watches a live feed of credit card swipes from a fictional city and raises fraud alerts as they happen. The detection rules are not difficult. The challenge is doing it correctly when data arrives late and out of order, when the stream cannot be replayed, and when memory must stay bounded.

## The stream

A single 20-minute stream simulates 24 hours' worth of data (sped up 72x):

- Connect to the `/practice` endpoint to develop your producer and consumer(s).
- Send fraud alerts to the `/alert` endpoint as they are found.
- Finalize your round by submitting answers to the `/submit` endpoint. Practice rounds will get feedback on accuracy.
- Once you have refined your stack, run it ONCE against the `/production` endpoint, submit your fraud alerts and final submission for grading.

### Authentication

An authentication token has been generated for each student. Visit `http://8zbjmo41-data.pods.uvarc.io/token/<your-computing-id>` to retrieve yours.

### Stream / Endpoint Details

- **Practice server:** `ws://8zbjmo41-data.pods.uvarc.io/practice?token=<your-token>`. Connections without a valid token are refused with HTTP 401. On connect the server sends one `HELLO` message with your student ID and the seconds remaining until the next round starts (see GENERATOR-SCHEMA.md); it is not a data message and is not counted in `EOS.total_events`. **You can connect to this as many times as you like.**
- **Production server:** `ws://8zbjmo41-data.pods.uvarc.io/production?token=<your-token>`. Production rounds run on the same schedule as practice rounds, as a separate stream. The structure is identical to practice (message formats, schedule, connection handling); only the content varies. Each production round has a slightly different number of fraud cases and decoys (up to ±10%), minutes-late events and cardholder notes (up to ±9%), and duplicate deliveries. **You get exactly one production run:**
  - Connect while a production round is *waiting* to start. Your run begins when your connection receives that round's `BOS`. Connecting and disconnecting before the `BOS` does not use your run.
  - You cannot start a run in the middle of a round. If you connect while a production round is already streaming, your connection waits for the next round, and your run begins with that round's `BOS`.
  - If your connection drops during your run, reconnect right away: you rejoin your own round where the stream is now. Anything sent while you were disconnected is lost.
  - After your round's `EOS`, the server closes your connection. Any later connection is refused (HTTP 403, "you have already used your one production run").
  - One connection per token at a time; a second simultaneous connection is refused (HTTP 409).
  - Only you can send alerts and submit for your production round.
  - **Production closes at 11:59 pm Eastern on Wednesday, December 9.** No production round starts after that time: the last one starts at **11:40 pm Eastern** (04:40 UTC on December 10) and its final submission is due by midnight. After that, `/production` refuses all connections (HTTP 403, "production is closed"). Do not wait for the last round; if something goes wrong there is no later one.
- A new round starts at **:00, :20 and :40** past every hour (UTC). Each round replays one simulated day of city activity (200,000 swipes from about 3,000 cards, plus about 90 free-text cardholder notes) in about 19 real minutes. The message rate grows steadily through the round.
- Both endpoints handle connections the same way. On connect you receive a `HELLO` message naming the round your connection will receive and the seconds until it starts. After that you receive nothing until that round's `BOS`. If you connect while a round is already streaming, you wait for the next round. The exception is a reconnect: if your connection drops during a round whose `BOS` you received, you rejoin that round where the stream is now. On `/production`, `HELLO` also says whether your run is `"unused"` or `"in_progress"` (see GENERATOR-SCHEMA.md).
- Every round opens with a `BOS` message and closes with an `EOS` message giving the exact number of data messages sent in that round, e.g. `{"type":"EOS","total_events":201080,"swipes":200000,"notes":90,"duplicates":990}` (`total_events` counts duplicate deliveries). Every delayed event is delivered before `EOS`. Write your producer to listen for the `BOS` signal to begin recording a full run until `EOS`.
- **Nothing is replayed.** If your producer is not connected when a round starts, or drops messages, that data is gone.

The full message format is in `GENERATOR-SCHEMA.md`. The fields you will see most:

| field | meaning |
|---|---|
| `type` | `"HELLO"`, `"BOS"`, `"swipe"`, `"cardholder_note"` or `"EOS"` |
| `txn_id` | unique transaction ID (no ordering information) |
| `card_id` | the card used |
| `merchant_id`, `merchant_name`, `category` | where it was used |
| `channel` | `"in_person"` or `"online"` |
| `amount` | USD |
| `lat`, `lon` | merchant location (for `online`, the merchant's registered address) |
| `event_time` | when the swipe happened or the note was posted (UTC, ms). **This is the clock you work in.** |
| `note_id`, `text` | (`cardholder_note` only) the note's ID and the cardholder's free text |

## What to build

A stack that starts with `docker compose up` and contains at least:

1. **Producer:** connects to the WebSocket and writes every message, losslessly, to a Kafka topic (for example `swipes`).
2. **Detector(s):** A consumer of `swipes`, keep state in Redis, and write alerts to a `fraud-alerts` topic.
3. **Alert sender and submitter:** sends each alert from `fraud-alerts` to the grader **as soon as it is raised**, during the round. When `EOS` arrives, it waits for your consumers to finish, sends any remaining alerts, and then POSTs a final "done" message (see [Submission](#submission)). This must run automatically. You may not assemble the answer by hand. **You may run more than one consumer.** 
4. **Metrics log:** records running message counts throughout the run. Your Canvas answers depend on it (see [Canvas questions](#2-canvas-questions)).

You choose how to design your Python modules, topic partitioning, Redis data structures and topic TTLs. You will explain those choices in your Canvas answers.

## Keeping up with the stream

- **Throughput.** The send rate climbs from about 40 to about 480 messages per second, and the last 5 minutes of a round carry roughly half of all messages. Your pipeline must sustain at least **500 msg/s**, or it will fall behind at the end of the round, exactly when you need to flush and submit within 60 seconds. Every practice submission reports `secs_after_eos`, so measure your margin before the graded run.
- **Common causes of falling behind:** one Redis round trip per operation (use pipelining), committing Kafka offsets after every message (commit in batches), and calling the LLM from the swipe path.
- **Resources.** Your whole stack must run within **2 CPUs and 4 GiB of memory**. In Docker Desktop, set Settings → Resources → CPU limit to 2 and Memory limit to 4 GiB, then develop and test under that cap. Give each Redpanda broker a memory budget (`--memory`) and set Redis `maxmemory` so neither grows until the container is killed. Check usage with `docker stats`.
- **Multiple partitions and consumers.** Partitioning `swipes` and running several consumers is a good way to scale. If you do:
  - Choose the partition key to fit your detectors. Keying by `card_id` keeps each card's swipes and notes together. Merchant-based detection then needs a second topic keyed by `merchant_id`, or shared Redis structures.
  - `EOS` is a single message, so it lands on only one partition unless you send it to every partition. Your submitter must confirm that every consumer has finished before it collects alerts.
  - Writing `EOS` to every partition is one approach. You are welcome to devise other ways to determine that the stream has stopped reaching the other partitions, for example no messages for N seconds, or zero consumer lag on every partition. Explain the method you chose in your Canvas answers.

---

# Detecting fraud patterns 1–4

Each pattern below has legitimate activity planted next to it that looks similar. You are scored on **precision** (your alerts are real fraud) and **recall** (you found the fraud), separately for each pattern.

## Rules that apply to every pattern

1. **Use `event_time`, never arrival time or your wall clock.** Simulated time runs far faster than real time and not at a constant rate. Any window measured in real seconds is wrong.
2. **Arrival order is not event order.** Most swipes arrive a few seconds after their `event_time`. Thousands arrive minutes late, and a few hundred arrive hours late (in simulated time). Before comparing swipes, order them by `event_time` within the relevant key (`card_id` or `merchant_id`). A late swipe must be inserted into its correct place in history, not appended to the end.
3. **Separate message types.** Only `"type":"swipe"` messages are transactions. `"cardholder_note"` messages are free text used by pattern 1 (see [Cardholder notes](#cardholder-notes-and-the-llm)). `BOS` starts a round and `EOS` ends it.
4. **Flush at `EOS`.** Every event has been delivered when `EOS` arrives. Evaluate any windows or partial sequences you are still holding at that point. Some fraud happens late in the simulated day, and you will miss it if you wait for data that will never come.
5. **Bound your state.** Keep only as much history per key as your longest rule needs, plus an allowance for late data, and expire the rest (for example with Redis TTLs).
6. **Expect duplicates.** About 0.5% of swipes are delivered twice, the copy arriving a few seconds after the original with the same `txn_id`. Count each `txn_id` once. A duplicated probe or transit tap that is counted twice can push a legitimate card over a threshold and cost you a false positive.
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

Notes are free text, so extracting the city and dates reliably is a job for a language model. Use a free hosted model from NVIDIA:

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

**Report:** `card_id`, the `txn_id`s in the window, and the window's first and last `event_time`.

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

**Report:** `merchant_id`, plus the first and last `event_time` of the spike.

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

## Anything else?

*Patterns 1–4 are not the only suspicious behavior in the stream.* If you find something else that looks coordinated and fraudulent, alert on it with `"pattern": "other"` and describe it in your Canvas answers (question 8). Correct finds earn bonus credit.

---

# Deliverables

| # | deliverable | when |
|---|---|---|
| 1 | **Graded-run alerts and submission** (automatic, from your stack) | alerts during the round; final submission within 60 seconds of the graded round's `EOS` |
| 2 | **Canvas questions** (8 questions) | after the graded run, by the deadline announced in class |
| 3 | **Code repository** | with your Canvas answers |

### 1. Graded-run submission

The graded run is your one production run (see [Stream / Endpoint Details](#stream--endpoint-details)), in any production round you choose that starts by **11:40 pm Eastern on Wednesday, December 9** (the last production round; production closes at 11:59 pm). Each production round uses a seed nobody has seen. You get one attempt: bring your stack up, connect to `/production` before a round starts, and let it run. Alerts are scored only if they arrive in time (see [Submission](#submission)), and your final submission must arrive within **60 seconds of `EOS`**.

For the graded round, the grader confirms that your submission was received but does **not** return scores. Scores are released after the Canvas deadline.

### 2. Canvas questions

Answer these in Canvas after your graded run, before you see your scores. Part B asks for numbers from your own logs, so during the graded run your stack must record, at least every 10 seconds of real time, running totals of swipes produced to Kafka and alerts written to `fraud-alerts`.

Part C is graded partly on how closely your predictions match your actual scores.

**Part A: Your design**

1. In one answer, give a couple of sentences on each of the following: your Kafka topics; their partition counts and partition keys; the Redis TTLs you chose and why each is long enough but no longer; what your pipeline does when `EOS` arrives (including how your submitter knows the detectors have finished); and how you handle late events (how long, in simulated time, you wait before deciding, and what happens to a swipe that arrives after that).

**Part B: Your graded run (from your logs)**

2. What was `EOS.total_events`, and what was your `events_received` (data messages received from the WebSocket, duplicates included)? If they differ, where was data lost (WebSocket, producer, Kafka or consumer), and how do you know?
3. How many alerts did you submit for each pattern (1–4, and `other`)?

**Part C: Predictions**

4. Predict your precision and recall for each of patterns 1–4 (eight numbers). For each value below 0.95, explain the specific mechanism you expect to cause it.
5. Which pattern do you expect to be your weakest? Describe one specific case or kind of swipe sequence your code would get wrong, and why.

**Part D: Reasoning**

6. Suppose your detector process crashed 15 minutes into the round and restarted 30 seconds later. Which alerts would be lost, duplicated, or still correct? Which state survives in Redis and which is lost, and how does your offset-commit strategy affect the result?
7. Suppose a new message type, `reversal`, could cancel an earlier swipe and arrive up to six simulated hours after it. Reversed swipes must not count toward any pattern. What would change in your code, state and TTLs?
8. Did you find any suspicious pattern beyond 1–4? If so, describe it, the evidence you found for it in practice rounds, and how your code detects it. If not, describe what you looked for. (Bonus credit for a correct `other` pattern.)

### 3. Code repository

- `docker compose up` brings up the whole stack with no manual steps.
- A `README.md` explaining how to run it and how to point it at a different WebSocket URL and grader URL (use environment variables).
- Your code must not contain hard-coded answers, `card_id`s, `merchant_id`s or seeds from practice rounds.

---

# Submission

Your stack talks to the grader in two ways, both with your token:

```
Authorization: Bearer <your token>
Content-Type: application/json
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
{"round_id": "...", "pattern": "other", "card_ids": ["C-..."], "merchant_ids": ["M-..."], "event_time": "2030-01-08T21:12:00.000Z", "note": "short description"}
```

- `pattern` is one of `impossible_travel`, `card_testing`, `test_then_cashout`, `merchant_burst`, `other`.
- `event_time` is the event time of the swipe that triggered the alert (for bursts, the start of the spike).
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
- **Submit late and you lose part of your savings.** Every `/submit` is recorded; the first one after `EOS` is the one that counts for timing. It sets your `submit_credit`, the share of your saved dollars you keep:

  | first `/submit` after `EOS` | `submit_credit` |
  |---|---|
  | within 60 seconds | 100% |
  | within 5 minutes | 90% |
  | within 20 minutes | 75% |
  | later, or never | 0% |

  The credit scales only the dollars you saved; false-positive costs apply in full. Your graded score is `credited_net_usd` = saved × `submit_credit` − false-positive cost. Submitting again does not change anything.

**What `/submit` sends back.** For practice rounds (HTTP 200):

```json
{
  "status": "received",
  "round_id": "20261204T142000Z",
  "student_id": "abc1de",
  "secs_after_eos": 4.2,
  "on_time": true,
  "submit_credit": 1.0,
  "events_received": 201080,
  "total_events": 201080,
  "alerts_received": 412,
  "score": {
    "net_usd": 184230.5,
    "saved_usd": 190130.5,
    "false_positive_cost_usd": 5900.0,
    "submit_credit": 1.0,
    "credited_net_usd": 184230.5,
    "patterns": {
      "card_testing": {
        "alerts": 120, "false_positives": 15,
        "cases": 107, "cases_found": 98, "cases_found_late": 4,
        "precision": 0.875, "recall": 0.916,
        "saved_usd": 49000.0, "false_positive_cost_usd": 1500.0, "net_usd": 47500.0
      },
      "impossible_travel": { "...": "same fields" },
      "test_then_cashout": { "...": "same fields" },
      "merchant_burst":    { "...": "same fields" },
      "other":             { "...": "same fields" }
    }
  }
}
```

- `secs_after_eos` and `on_time`: when your `/submit` arrived; on time means within 60 seconds of `EOS`. `submit_credit` is the share of saved dollars you keep at that submission time (see the table above).
- `score.net_usd` is saved minus false-positive cost before the credit; `score.credited_net_usd` applies the credit and is the number that counts.
- `total_events` is the round's `EOS.total_events`, for comparison with your `events_received`.
- `alerts_received`: distinct alerts you sent to `/alert` for this round.
- Per pattern: `alerts` you sent; `false_positives` (alerts matching no case); `cases` planted; `cases_found` (caught on time); `cases_found_late` (matched, but too late to earn anything); `precision` (share of your alerts that matched a case, on time or late); `recall` (share of cases caught on time); and the dollars.
- For your production round, `/submit` returns only a receipt: `status`, `round_id`, `student_id`, `secs_after_eos`, `on_time`, `submit_credit` and `alerts_received`. Scores are released after the Canvas deadline.

Errors: 400 (bad JSON, missing `round_id`, or alerts included), 401 (token), 404 (unknown `round_id`), 409 (`EOS` has not been sent yet for that round).

### How you are scored

**Matching.** Each planted fraud case has an identifying card (or merchant, for bursts) and an event-time window. An alert matches a case if it has the same pattern, names that card or merchant, and its `event_time` falls inside the window. Each case counts once, no matter how many alerts match it. An alert that matches no case is a false positive.

**Timeliness.** Fraud has to be stopped while it is happening. A case becomes detectable when the stream sends its last swipe. Your alert is **on time** if it arrives before the stream has moved more than **2 simulated hours** past that point. For cases near the end of the day, alerts sent within 60 seconds after `EOS` are also on time. A late alert that matches a case is not a false positive, but it earns nothing.

Two simulated hours lasts anywhere from about 3 real minutes (the busy morning, early in the round) down to about 25 real seconds (the late evening, when the stream is fastest). Collecting alerts and sending them all at `EOS` will score almost nothing.

**Dollars.** Your score is the net dollars your detectors saved the bank:

| | value |
|---|---|
| each case caught on time | the fraud dollars in that case (card testing: a flat **$500**, the follow-on fraud prevented) |
| each false positive | **−$100** (a blocked card and an angry customer call) |

Your score is then adjusted for a late final submission (see the `submit_credit` table under [After `EOS`](#after-eos-send-a-final-submission-within-60-seconds)).

So a detector is worth running only if it is right often enough. For example, an impossible-travel case is worth about $550, so a rule that is right less than about 1 time in 6 loses money.

**Practice rounds.** For practice rounds, `/submit` replies with your score: net dollars, and for each pattern your alerts, false positives, cases found on time and late, precision and recall. (For the graded round it only confirms receipt.) You can submit for any of the last 12 practice rounds, as often as you like. Use this to check your whole pipeline, and your timing, before the graded run.
