"""Synthetic e-commerce event stream with PLANTED faults and a ground-truth manifest.

Everything here is simulated (labeled as such in the README). The point is that every fault is
known, so the pipeline's handling of each one can be scored exactly.

Faults planted:
  * at-least-once redelivery: a share of events is delivered twice (same event_id)
  * late / out-of-order arrival: a share of events arrives 7 to 72 hours after it happened
  * schema drift: from day 20, producers switch to schema v2 (price_cents -> amount_cents, + currency)
  * poison messages: unparseable payloads
  * invalid records: negative quantity or amount, missing customer_id, unknown event type
"""
import json
import os

import numpy as np

DAY = 86400
T0 = 1_788_220_800  # 2026-09-01 00:00:00 UTC
TYPES = ["page_view", "add_to_cart", "order_placed", "payment_captured", "order_refunded"]


def generate(out_dir, n_orders=60_000, n_customers=40_000, days=30, partitions=4, seed=42,
             dup_rate=0.03, late_rate=0.01, poison_rate=0.0005, invalid_rate=0.003):
    rng = np.random.default_rng(seed)
    os.makedirs(out_dir, exist_ok=True)
    events = []
    eid = 0

    def new_id():
        nonlocal eid
        eid += 1
        return f"e{eid:09d}"

    # browsing traffic + orders with follow-up payment/refund events
    for o in range(n_orders):
        cust = int(rng.integers(1, n_customers + 1))
        t = T0 + int(rng.integers(0, days * DAY))
        prod = int(rng.zipf(1.3)) % 2000 + 1
        price = int(rng.lognormal(7.6, 0.6))  # cents, median ~ $20
        qty = int(rng.integers(1, 4))
        for _ in range(int(rng.integers(3, 12))):
            events.append({"event_id": new_id(), "type": "page_view", "ts": t - int(rng.integers(60, 3600)),
                           "customer_id": cust, "product_id": prod})
        events.append({"event_id": new_id(), "type": "add_to_cart", "ts": t - int(rng.integers(10, 60)),
                       "customer_id": cust, "product_id": prod, "qty": qty})
        oid = f"o{o:07d}"
        events.append({"event_id": new_id(), "type": "order_placed", "ts": t, "customer_id": cust,
                       "order_id": oid, "product_id": prod, "qty": qty, "price_cents": price * qty})
        if rng.random() < 0.93:
            events.append({"event_id": new_id(), "type": "payment_captured", "ts": t + int(rng.integers(5, 600)),
                           "customer_id": cust, "order_id": oid, "price_cents": price * qty})
            if rng.random() < 0.05:
                events.append({"event_id": new_id(), "type": "order_refunded",
                               "ts": t + int(rng.integers(DAY, 5 * DAY)), "customer_id": cust,
                               "order_id": oid, "price_cents": price * qty})
    events = [e for e in events if T0 <= e["ts"] < T0 + days * DAY]
    events.sort(key=lambda e: e["ts"])

    truth = {"invalid": {}, "poison": [], "late": [], "duplicated": []}
    wire = []  # (arrival_ts, partition, message_str)
    for e in events:
        # schema drift: v2 from day 20 onward
        if e["ts"] >= T0 + 20 * DAY and "price_cents" in e:
            e["amount_cents"] = e.pop("price_cents")
            e["currency"] = "USD"
            e["schema_version"] = 2
        else:
            e["schema_version"] = 1
        r = rng.random()
        if r < invalid_rate:
            kind = rng.choice(["neg_qty", "neg_amount", "no_customer", "bad_type"])
            if kind == "neg_qty":
                e["qty"] = -int(rng.integers(1, 5))
            elif kind == "neg_amount":
                e["amount_cents" if e["schema_version"] == 2 else "price_cents"] = -int(rng.integers(100, 9999))
            elif kind == "no_customer":
                e["customer_id"] = None
            else:
                e["type"] = "pageview_v0"
            # a negative qty/amount only matters on events that carry that field
            truth["invalid"][e["event_id"]] = str(kind)
        arrival = e["ts"] + int(rng.integers(0, 120))
        if rng.random() < late_rate:
            arrival = e["ts"] + int(rng.integers(7 * 3600, 72 * 3600))
            truth["late"].append(e["event_id"])
        part = (e["customer_id"] or 0) % partitions
        msg = json.dumps(e, separators=(",", ":"))
        if rng.random() < poison_rate:
            msg = msg[: int(len(msg) * 0.6)]  # truncated payload
            truth["poison"].append(e["event_id"])
        wire.append((arrival, part, msg))
        if rng.random() < dup_rate:
            wire.append((arrival + int(rng.integers(1, 900)), part, msg))
            truth["duplicated"].append(e["event_id"])
    wire.sort(key=lambda w: w[0])
    files = [open(os.path.join(out_dir, f"partition-{p}.jsonl"), "w") for p in range(partitions)]
    for _, p, m in wire:
        files[p].write(m + "\n")
    for f in files:
        f.close()
    # the clean, deduplicated truth, used to score the pipeline end to end
    bad = set(truth["poison"]) | {k for k, v in truth["invalid"].items()}
    clean = [e for e in events if e["event_id"] not in bad]
    json.dump(clean, open(os.path.join(out_dir, "truth_clean_events.json"), "w"))
    truth["n_logical_events"] = len(events)
    truth["n_wire_messages"] = len(wire)
    json.dump(truth, open(os.path.join(out_dir, "truth_manifest.json"), "w"))
    return truth


if __name__ == "__main__":
    import sys
    t = generate(sys.argv[1] if len(sys.argv) > 1 else "log")
    print({k: (len(v) if isinstance(v, (list, dict)) else v) for k, v in t.items()})
