import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from generator import generate  # noqa: E402
from pipeline import gold_checksum, normalize, run, validate  # noqa: E402


def _small(tmp_path):
    d = str(tmp_path / "log")
    t = generate(d, n_orders=1500, n_customers=900, days=5, dup_rate=0.05, late_rate=0.02,
                 poison_rate=0.002, invalid_rate=0.01, seed=3)
    clean = {e["event_id"] for e in json.load(open(os.path.join(d, "truth_clean_events.json")))}
    return d, t, clean


def test_exactly_once_despite_crashes(tmp_path):
    d, _, clean = _small(tmp_path)
    c = run(str(tmp_path / "a.duckdb"), d, batch_size=500, crash_at_batches=(2, 5, 9))
    ids = {r[0] for r in c.con.execute("SELECT event_id FROM silver_events").fetchall()}
    assert c.stats["crashes_injected"] == 3
    assert ids == clean  # nothing lost, nothing extra, no duplicates (PK)


def test_replay_is_deterministic(tmp_path):
    d, _, _ = _small(tmp_path)
    a = run(str(tmp_path / "a.duckdb"), d, batch_size=500, crash_at_batches=(3,))
    b = run(str(tmp_path / "b.duckdb"), d, batch_size=2000)
    assert gold_checksum(a.con)[0] == gold_checksum(b.con)[0]


def test_schema_versions_normalize_to_one_contract():
    v1 = normalize({"event_id": "1", "type": "order_placed", "ts": 1, "customer_id": 1, "order_id": "o",
                    "price_cents": 500, "schema_version": 1})
    v2 = normalize({"event_id": "1", "type": "order_placed", "ts": 1, "customer_id": 1, "order_id": "o",
                    "amount_cents": 500, "currency": "USD", "schema_version": 2})
    assert {k: v for k, v in v1.items() if k != "schema_version"} == {k: v for k, v in v2.items() if k != "schema_version"}


def test_validation_rules():
    base = {"event_id": "x", "type": "add_to_cart", "ts": 1, "customer_id": 5, "qty": 1}
    assert validate(base) is None
    assert validate(dict(base, qty=-1)) == "non_positive_qty"
    assert validate(dict(base, customer_id=None)) == "missing_customer_id"
    assert validate(dict(base, type="weird")) == "unknown_type"
