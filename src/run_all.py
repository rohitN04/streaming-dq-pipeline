"""Generate the stream, run the pipeline with injected crashes, replay it, score everything against truth,
and compare with a naive append-only stream job."""
import json
import os
import time

import duckdb
import pandas as pd

from generator import generate
from pipeline import GOLD_SQL, WATERMARK_DELAY, gold_checksum, run

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG = os.path.join(HERE, "results", "log")
RES = os.path.join(HERE, "results")


def truth_kpis(clean):
    df = pd.DataFrame(clean)
    df["amount"] = df["amount_cents"].fillna(df.get("price_cents"))
    df["day"] = pd.to_datetime(df["ts"], unit="s").dt.date
    o = df[df.type == "order_placed"]
    paid = set(df[df.type == "payment_captured"].order_id)
    ref = set(df[df.type == "order_refunded"].order_id)
    rows = []
    for d, g in o.groupby("day"):
        rows.append((d, len(g), int(g.amount.sum()), int(g.order_id.isin(paid).sum()), int(g.order_id.isin(ref).sum()),
                     int(df[df.day == d].customer_id.nunique())))
    return rows


def naive(log_dir, db):
    """What a quick stream job often does: append-only, no dedup, v1 parsing only, late events dropped."""
    if os.path.exists(db):
        os.remove(db)
    con = duckdb.connect(db)
    con.execute("SET TimeZone='UTC'")
    con.execute("""CREATE TABLE silver_events(event_id VARCHAR, type VARCHAR, ts BIGINT, customer_id BIGINT,
        product_id BIGINT, order_id VARCHAR, qty INTEGER, amount_cents BIGINT, currency VARCHAR,
        schema_version INTEGER, late BOOLEAN, ingested_batch INTEGER)""")
    con.execute("""CREATE TABLE gold_daily_kpis(day DATE, orders BIGINT, gmv_cents BIGINT, paid_orders BIGINT,
        refunded_orders BIGINT, active_customers BIGINT)""")
    parts = {}
    for f in sorted(os.listdir(log_dir)):
        if f.startswith("partition-"):
            parts[int(f.split("-")[1].split(".")[0])] = open(os.path.join(log_dir, f)).read().splitlines()
    rows, dropped_late = [], 0
    part_max = {p: 0 for p in parts}
    k, bs = 0, 5000
    stream = []
    while any(k * bs < len(v) for v in parts.values()):  # same round-robin reading as the real consumer
        for p, lines in parts.items():
            stream += [(p, m) for m in lines[k * bs:(k + 1) * bs]]
        k += 1
    for p, m in stream:
        try:
            e = json.loads(m)
        except json.JSONDecodeError:
            continue
        part_max[p] = max(part_max[p], e["ts"])
        if e["ts"] < min(part_max.values()) - WATERMARK_DELAY:  # same watermark, but late events are DROPPED
            dropped_late += 1
            continue
        rows.append((e.get("event_id"), e.get("type"), e["ts"], e.get("customer_id"), e.get("product_id"),
                     e.get("order_id"), e.get("qty"), e.get("price_cents"), None, 1, False, 0))
    ndf = pd.DataFrame(rows, columns=["event_id", "type", "ts", "customer_id", "product_id", "order_id", "qty",
                                      "amount_cents", "currency", "schema_version", "late", "ingested_batch"])
    con.register("ndf", ndf)
    con.execute("INSERT INTO silver_events SELECT * FROM ndf")
    con.execute(GOLD_SQL.format(where=""))
    return con, dropped_late


def main():
    os.makedirs(RES, exist_ok=True)
    t0 = time.time()
    truth = generate(LOG)
    gen_s = time.time() - t0
    clean = json.load(open(os.path.join(LOG, "truth_clean_events.json")))
    clean_ids = {e["event_id"] for e in clean}
    out = {"logical_events": truth["n_logical_events"], "wire_messages": truth["n_wire_messages"],
           "planted": {"duplicates": len(truth["duplicated"]), "late": len(truth["late"]),
                       "poison": len(truth["poison"]), "invalid": len(truth["invalid"])},
           "generate_seconds": round(gen_s, 1)}

    # Run A: incremental with 3 crashes injected between write and commit
    a = run(os.path.join(RES, "run_a.duckdb"), LOG, crash_at_batches=(7, 33, 61))
    con = a.con
    silver_ids = {r[0] for r in con.execute("SELECT event_id FROM silver_events").fetchall()}
    q_ids = {r[0] for r in con.execute("SELECT DISTINCT event_id FROM quarantine").fetchall()}
    planted_invalid = set(truth["invalid"]) - set(truth["poison"])
    late_flag = {r[0] for r in con.execute("SELECT event_id FROM silver_events WHERE late").fetchall()}
    planted_late = set(truth["late"]) & clean_ids
    sum_a, rows_a = gold_checksum(con)
    tk = truth_kpis(clean)
    out["run_a"] = {
        "seconds": round(a.stats["seconds"], 1),
        "messages_per_second": round(truth["n_wire_messages"] / a.stats["seconds"]),
        "crashes_injected": a.stats["crashes_injected"],
        "silver_rows": len(silver_ids),
        "missing_vs_truth": len(clean_ids - silver_ids),
        "extra_vs_truth": len(silver_ids - clean_ids),
        "duplicate_messages_dropped": truth["n_wire_messages"] - len(silver_ids)
            - con.execute("SELECT count(*) FROM quarantine").fetchone()[0]
            - con.execute("SELECT count(*) FROM dead_letter").fetchone()[0],
        "quarantined_unique": len(q_ids), "quarantine_recall": len(q_ids & planted_invalid) / len(planted_invalid),
        "quarantine_precision": len(q_ids & planted_invalid) / max(1, len(q_ids)),
        "quarantine_reasons": dict(con.execute("SELECT reason, count(DISTINCT event_id) FROM quarantine GROUP BY 1 ORDER BY 2 DESC").fetchall()),
        "dead_letter_messages": con.execute("SELECT count(*) FROM dead_letter").fetchone()[0],
        "late_flag_recall": len(late_flag & planted_late) / len(planted_late),
        "late_flag_precision": len(late_flag & planted_late) / max(1, len(late_flag)),
        "gold_refreshes": a.stats["gold_refreshes"],
        "day_partitions_recomputed": a.stats["day_partitions_recomputed"],
        "gold_days_matching_truth": sum(1 for r, t in zip(rows_a, tk) if tuple(r) == tuple(t)),
        "gold_days": len(tk),
        "gold_checksum": sum_a,
    }
    # Run B: full replay from offset 0, no crashes, bigger batches
    b = run(os.path.join(RES, "run_b.duckdb"), LOG, batch_size=20000)
    sum_b, _ = gold_checksum(b.con)
    out["replay_checksum_equal"] = sum_a == sum_b
    out["replay_seconds"] = round(b.stats["seconds"], 1)

    # Naive baseline
    ncon, dropped = naive(LOG, os.path.join(RES, "naive.duckdb"))
    nrows = ncon.execute("SELECT * FROM gold_daily_kpis ORDER BY day").fetchall()
    t_orders, t_gmv = sum(t[1] for t in tk), sum(t[2] for t in tk)
    n_orders, n_gmv = sum(r[1] for r in nrows), sum(r[2] for r in nrows)
    worst = max(abs(r[2] - t[2]) / t[2] for r, t in zip(nrows, tk))
    out["naive"] = {"late_events_dropped": dropped,
                    "orders_error_pct": round(100 * (n_orders - t_orders) / t_orders, 2),
                    "gmv_error_pct": round(100 * (n_gmv - t_gmv) / t_gmv, 2),
                    "worst_day_gmv_error_pct": round(100 * worst, 1),
                    "days_matching_truth": sum(1 for r, t in zip(nrows, tk) if tuple(r) == tuple(t))}
    out["truth_totals"] = {"orders": t_orders, "gmv_dollars": round(t_gmv / 100, 2)}
    json.dump(out, open(os.path.join(RES, "metrics.json"), "w"), indent=2, default=str)
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
