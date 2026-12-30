"""Exactly-once micro-batch consumer: partitioned log -> bronze/silver/gold in DuckDB.

Guarantees, and how they are enforced:
  * no loss / no double count across crashes: each batch's rows AND the partition offset are written in
    ONE DuckDB transaction; a crash before COMMIT rolls back both, and the consumer resumes from the
    last committed offset.
  * idempotent writes: silver has PRIMARY KEY(event_id); redelivered messages are dropped with
    INSERT OR IGNORE (plus in-batch dedup).
  * schema drift: v1 (price_cents) and v2 (amount_cents, currency) are normalized to one contract.
  * data quality: rule failures go to a quarantine table with a reason; unparseable messages go to a
    dead-letter table. Nothing is silently dropped.
  * late data: the watermark is min over partitions of (max event time seen in that partition) - 6h,
    the same rule Flink and Kafka Streams use. Events older than it are flagged late; the gold
    days they touch are marked dirty and recomputed, so aggregates converge to the batch truth.
"""
import hashlib
import json
import os
import time

import duckdb
import pandas as pd

VALID_TYPES = {"page_view", "add_to_cart", "order_placed", "payment_captured", "order_refunded"}
WATERMARK_DELAY = 6 * 3600

DDL = """
CREATE TABLE IF NOT EXISTS offsets(partition INTEGER PRIMARY KEY, next_offset BIGINT);
CREATE TABLE IF NOT EXISTS silver_events(event_id VARCHAR PRIMARY KEY, type VARCHAR, ts BIGINT,
  customer_id BIGINT, product_id BIGINT, order_id VARCHAR, qty INTEGER, amount_cents BIGINT,
  currency VARCHAR, schema_version INTEGER, late BOOLEAN, ingested_batch INTEGER);
CREATE TABLE IF NOT EXISTS quarantine(event_id VARCHAR, reason VARCHAR, raw VARCHAR, batch INTEGER);
CREATE TABLE IF NOT EXISTS dead_letter(partition INTEGER, offset_ BIGINT, raw VARCHAR, error VARCHAR);
CREATE TABLE IF NOT EXISTS dirty_days(day DATE PRIMARY KEY);
CREATE TABLE IF NOT EXISTS pipeline_state(k VARCHAR PRIMARY KEY, v BIGINT);
CREATE TABLE IF NOT EXISTS gold_daily_kpis(day DATE PRIMARY KEY, orders BIGINT, gmv_cents BIGINT,
  paid_orders BIGINT, refunded_orders BIGINT, active_customers BIGINT);
"""

COLS = ["event_id", "type", "ts", "customer_id", "product_id", "order_id", "qty", "amount_cents",
        "currency", "schema_version"]


class Crash(Exception):
    pass


def validate(e):
    if e.get("type") not in VALID_TYPES:
        return "unknown_type"
    if e.get("customer_id") is None:
        return "missing_customer_id"
    if e.get("qty") is not None and e["qty"] <= 0:
        return "non_positive_qty"
    amt = e.get("amount_cents", e.get("price_cents"))
    if amt is not None and amt < 0:
        return "negative_amount"
    if e["type"] in ("order_placed", "payment_captured", "order_refunded") and not e.get("order_id"):
        return "missing_order_id"
    return None


def normalize(e):
    """One contract for both producer schema versions."""
    out = {c: e.get(c) for c in COLS}
    if e.get("schema_version", 1) == 1:
        out["amount_cents"] = e.get("price_cents")
        out["currency"] = "USD" if e.get("price_cents") is not None else None
    return out


class Consumer:
    def __init__(self, db_path, log_dir, batch_size=5000, crash_at_batches=(), refresh_every=20):
        self.con = duckdb.connect(db_path)
        self.con.execute("SET TimeZone='UTC'")  # day boundaries in UTC, matching the producers
        self.con.execute(DDL)
        self.log_dir = log_dir
        self.parts = sorted(int(f.split("-")[1].split(".")[0]) for f in os.listdir(log_dir) if f.startswith("partition-"))
        for p in self.parts:
            self.con.execute("INSERT OR IGNORE INTO offsets VALUES (?, 0)", [p])
        self.con.execute("INSERT OR IGNORE INTO pipeline_state VALUES ('batch', 0)")
        for p in self.parts:
            self.con.execute("INSERT OR IGNORE INTO pipeline_state VALUES (?, 0)", [f"max_ts_p{p}"])
        self.batch_size = batch_size
        self.crash_at = set(crash_at_batches)
        self.lines = {p: open(os.path.join(log_dir, f"partition-{p}.jsonl")).read().splitlines() for p in self.parts}
        self.refresh_every = refresh_every
        self.stats = {"crashes_injected": 0, "gold_refreshes": 0, "day_partitions_recomputed": 0}

    def state(self, k):
        return self.con.execute("SELECT v FROM pipeline_state WHERE k=?", [k]).fetchone()[0]

    def run(self):
        while True:
            progressed = False
            for p in self.parts:
                off = self.con.execute("SELECT next_offset FROM offsets WHERE partition=?", [p]).fetchone()[0]
                chunk = self.lines[p][off: off + self.batch_size]
                if not chunk:
                    continue
                progressed = True
                try:
                    self.process(p, off, chunk)
                    if self.state("batch") % self.refresh_every == 0:
                        self.refresh_gold()
                except Crash:
                    self.stats["crashes_injected"] += 1  # transaction rolled back; retry from committed offset
        # a real deployment loops forever; this one stops when every partition is drained
            if not progressed:
                break
        self.refresh_gold()

    def process(self, p, off, chunk):
        batch_no = self.state("batch") + 1
        part_max = {q: self.state(f"max_ts_p{q}") for q in self.parts}
        max_ts = part_max[p]
        good, quarantine, dead = [], [], []
        for i, raw in enumerate(chunk):
            try:
                e = json.loads(raw)
            except json.JSONDecodeError as err:
                dead.append((p, off + i, raw, str(err)[:80]))
                continue
            reason = validate(e)
            if reason:
                quarantine.append((e.get("event_id"), reason, raw, batch_no))
                continue
            row = normalize(e)
            max_ts = max(max_ts, row["ts"])
            part_max[p] = max_ts
            row["late"] = row["ts"] < min(part_max.values()) - WATERMARK_DELAY
            row["ingested_batch"] = batch_no
            good.append(row)
        df = pd.DataFrame(good, columns=COLS + ["late", "ingested_batch"]).drop_duplicates("event_id")
        self.con.execute("BEGIN TRANSACTION")
        try:
            if len(df):
                self.con.register("batch_df", df)
                self.con.execute("INSERT OR IGNORE INTO silver_events SELECT * FROM batch_df")
                self.con.execute("""INSERT OR IGNORE INTO dirty_days
                    SELECT DISTINCT CAST(to_timestamp(ts) AS DATE) FROM batch_df""")
                # a payment or refund changes the KPIs of the day its ORDER was placed
                self.con.execute("""INSERT OR IGNORE INTO dirty_days
                    SELECT DISTINCT CAST(to_timestamp(s.ts) AS DATE) FROM batch_df b
                    JOIN silver_events s ON s.order_id = b.order_id AND s.type = 'order_placed'
                    WHERE b.type IN ('payment_captured', 'order_refunded')""")
                self.con.unregister("batch_df")
            if quarantine:
                self.con.executemany("INSERT INTO quarantine VALUES (?, ?, ?, ?)", quarantine)
            if dead:
                self.con.executemany("INSERT INTO dead_letter VALUES (?, ?, ?, ?)", dead)
            if batch_no in self.crash_at:
                self.crash_at.discard(batch_no)  # crash once, between the writes and the commit
                raise Crash()
            self.con.execute("UPDATE offsets SET next_offset=? WHERE partition=?", [off + len(chunk), p])
            self.con.execute("UPDATE pipeline_state SET v=? WHERE k=?", [max_ts, f"max_ts_p{p}"])
            self.con.execute("UPDATE pipeline_state SET v=? WHERE k='batch'", [batch_no])
            self.con.execute("COMMIT")
        except Exception:
            self.con.execute("ROLLBACK")
            raise

    def refresh_gold(self):
        """Recompute only the days touched since the last refresh (incremental, late-data aware)."""
        n_dirty = self.con.execute("SELECT count(*) FROM dirty_days").fetchone()[0]
        self.con.execute("BEGIN TRANSACTION")
        self.con.execute("DELETE FROM gold_daily_kpis WHERE day IN (SELECT day FROM dirty_days)")
        self.con.execute(GOLD_SQL.format(where="WHERE CAST(to_timestamp(ts) AS DATE) IN (SELECT day FROM dirty_days)"))
        self.con.execute("DELETE FROM dirty_days")
        self.con.execute("COMMIT")
        self.stats["gold_refreshes"] += 1
        self.stats["day_partitions_recomputed"] += n_dirty


GOLD_SQL = """
INSERT INTO gold_daily_kpis
WITH ev AS (SELECT *, CAST(to_timestamp(ts) AS DATE) AS day FROM silver_events {where}),
o AS (SELECT day, order_id, customer_id, amount_cents FROM ev WHERE type='order_placed'),
paid AS (SELECT DISTINCT order_id FROM silver_events WHERE type='payment_captured'),
ref AS (SELECT DISTINCT order_id FROM silver_events WHERE type='order_refunded')
SELECT d.day,
  (SELECT count(*) FROM o WHERE o.day=d.day),
  (SELECT coalesce(sum(amount_cents),0) FROM o WHERE o.day=d.day),
  (SELECT count(*) FROM o WHERE o.day=d.day AND order_id IN (SELECT order_id FROM paid)),
  (SELECT count(*) FROM o WHERE o.day=d.day AND order_id IN (SELECT order_id FROM ref)),
  (SELECT count(DISTINCT customer_id) FROM ev WHERE ev.day=d.day)
FROM (SELECT DISTINCT day FROM ev) d
"""


def gold_checksum(con):
    rows = con.execute("SELECT * FROM gold_daily_kpis ORDER BY day").fetchall()
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:16], rows


def run(db_path, log_dir, **kw):
    if os.path.exists(db_path):
        os.remove(db_path)
    t0 = time.time()
    c = Consumer(db_path, log_dir, **kw)
    c.run()
    c.stats["seconds"] = time.time() - t0
    return c
