"""
Detectors for fraud pattern 2 (card testing) and pattern 3 (test then cash-out).

Both share the per-card tiny-swipe history in Redis (`tiny:{card_id}`), stored as a sorted set
ordered by event_time (ms) with member = txn_id. Pattern 3 also stores candidate large purchases
in `cashout:{card_id}` so late-arriving probes can still match an earlier cash-out swipe.
"""

TINY_MAX_AMOUNT = 2.00
CARD_TESTING_WINDOW_MS = 10 * 60 * 1000   # 10 simulated minutes
CARD_TESTING_MIN_COUNT = 5                # 5+ tiny swipes in window

CASHOUT_MIN_AMOUNT = 500.00
CASHOUT_CATEGORIES = {"electronics", "gift_card"}
CASHOUT_WINDOW_MS = 15 * 60 * 1000        # ~15 simulated minutes after probes
CASHOUT_MIN_PROBES = 1
CASHOUT_MAX_PROBES = 2

HISTORY_MS = 12 * 60 * 60 * 1000          # keep 12 simulated hours per card
KEY_TTL = 30 * 60                         # real seconds backstop (a round is ~19 min)


def find_burst(items):
    """
    Scan sorted (ms, txn_id) pairs for at least CARD_TESTING_MIN_COUNT tiny swipes within
    CARD_TESTING_WINDOW_MS. Returns (fifth_ms, fifth_txn_id, window_txn_ids) or None.
    """
    left = 0
    for right, (ms, _) in enumerate(items):
        while ms - items[left][0] > CARD_TESTING_WINDOW_MS:
            left += 1
        if right - left + 1 >= CARD_TESTING_MIN_COUNT:
            fifth_ms, fifth_txn_id = items[left + CARD_TESTING_MIN_COUNT - 1]
            txn_ids = [tid for _, tid in items[left:right + 1]]
            return fifth_ms, fifth_txn_id, txn_ids
    return None


def detect_card_testing(r, tiny_swipes):
    """
    Store new tiny swipes in `tiny:{card_id}` and check each one's ±10-minute sliding window
    for 5+ tiny swipes (Pattern 2). Uses one Redis pipeline for the whole batch.
    """
    if not tiny_swipes:
        return []

    pipe = r.pipeline(transaction=False)
    for s in tiny_swipes:
        key = f"tiny:{s['card_id']}"
        pipe.zadd(key, {s["txn_id"]: s["ms"]})
        pipe.zremrangebyscore(key, "-inf", s["ms"] - HISTORY_MS)
        pipe.expire(key, KEY_TTL)
    for s in tiny_swipes:
        pipe.zrangebyscore(
            f"tiny:{s['card_id']}",
            s["ms"] - CARD_TESTING_WINDOW_MS,
            s["ms"] + CARD_TESTING_WINDOW_MS,
            withscores=True,
        )
    lookups = pipe.execute()[3 * len(tiny_swipes):]

    suspects = []
    for s, raw in zip(tiny_swipes, lookups):
        items = sorted((int(score), txn_id) for txn_id, score in raw)
        burst = find_burst(items)
        if burst:
            fifth_ms, fifth_txn_id, txn_ids = burst
            suspects.append({
                "card_id": s["card_id"],
                "txn_id": fifth_txn_id,
                "txn_ids": txn_ids,
                "ms": fifth_ms,
                "count": len(txn_ids),
            })
    return suspects


def detect_test_then_cashout(r, tiny_swipes, cashout_swipes):
    """
    Match large electronics/gift_card swipes against 1-2 preceding tiny probes within
    CASHOUT_WINDOW_MS (Pattern 3), excluding Pattern 2 card-testing bursts.

    Assumes `detect_card_testing` has already written any `tiny_swipes` from this batch into
    `tiny:{card_id}`. Handles out-of-order arrival in both directions via `cashout:{card_id}`.
    """
    if not tiny_swipes and not cashout_swipes:
        return []

    pipe = r.pipeline(transaction=False)
    for c in cashout_swipes:
        key = f"cashout:{c['card_id']}"
        pipe.zadd(key, {c["txn_id"]: c["ms"]})
        pipe.zremrangebyscore(key, "-inf", c["ms"] - HISTORY_MS)
        pipe.expire(key, KEY_TTL)
    for t in tiny_swipes:
        pipe.zrangebyscore(
            f"cashout:{t['card_id']}",
            t["ms"],
            t["ms"] + CASHOUT_WINDOW_MS,
            withscores=True,
        )
    late_cashouts = pipe.execute()[3 * len(cashout_swipes):]

    candidates = {}  # (card_id, txn_id) -> cashout_ms
    for c in cashout_swipes:
        candidates[(c["card_id"], c["txn_id"])] = c["ms"]
    for t, raw in zip(tiny_swipes, late_cashouts):
        for txn_id, score in raw:
            candidates[(t["card_id"], txn_id)] = int(score)

    if not candidates:
        return []

    cand_list = list(candidates.items())
    pipe = r.pipeline(transaction=False)
    for (card_id, _), cashout_ms in cand_list:
        pipe.zrangebyscore(
            f"tiny:{card_id}",
            cashout_ms - CASHOUT_WINDOW_MS - CARD_TESTING_WINDOW_MS,
            cashout_ms + CARD_TESTING_WINDOW_MS,
            withscores=True,
        )
    tiny_results = pipe.execute()

    suspects = []
    for ((card_id, txn_id), cashout_ms), raw in zip(cand_list, tiny_results):
        items = sorted((int(score), tid) for tid, score in raw)
        if find_burst(items) is not None:
            continue
        probes = [tid for ms, tid in items if cashout_ms - CASHOUT_WINDOW_MS <= ms <= cashout_ms]
        if CASHOUT_MIN_PROBES <= len(probes) <= CASHOUT_MAX_PROBES:
            suspects.append({
                "card_id": card_id,
                "txn_id": txn_id,
                "txn_ids": [txn_id],
                "ms": cashout_ms,
                "probes": len(probes),
            })
    return suspects
