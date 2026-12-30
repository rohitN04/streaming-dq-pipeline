# streaming-dq-pipeline

**In plain English:** a streaming data pipeline that stays correct when the real world misbehaves. Messages get delivered twice, arrive days late, change schema mid-stream, or come in broken, and the consumer crashes mid-write. The daily business numbers still come out exactly right.

**Stack:** Python, DuckDB (SQL warehouse), pandas, pytest. Partitioned append-only log (Kafka-style offsets), micro-batch consumer, bronze/silver/gold layers.

> The event stream is **simulated**. Every fault is planted on purpose and recorded in a truth manifest, so each guarantee can be scored exactly instead of assumed.

## Results (`python src/run_all.py`, 2 CPU cores)

| What was checked | Result |
|---|---|
| Stream size | 597,943 logical events, 615,798 wire messages, 4 partitions, 30 days |
| Planted faults | 17,855 redeliveries, 5,877 late arrivals (7-72 h), 291 poison messages, 1,824 invalid records, schema v1 to v2 switch on day 20 |
| Crashes injected (after writes, before commit) | 3 |
| Silver rows vs truth | 595,828 rows: **0 missing, 0 extra** |
| Invalid records quarantined | 1,824 of 1,824 (precision 100%, recall 100%), each with a reason |
| Poison messages | 297 to the dead-letter table (291 planted, plus 6 redelivered copies) |
| Gold daily KPIs vs batch truth | **30 of 30 days match exactly** (orders, GMV, paid, refunded, active customers) |
| Full replay from offset 0 | Gold checksum identical to the crash-and-resume run |
| Throughput | 26,328 messages/s end to end, including validation, dedup and transactional commits |
| Incremental gold refresh | 7 refreshes recomputed 74 day-partitions instead of 210 for full rebuilds (65% less work) |

**The same stream through a naive append-only job** (no dedup, v1 parsing only, late events dropped):

| Naive job error vs truth | Value |
|---|---|
| Total GMV | **-32.1%** (every v2 amount lost after the schema change) |
| Worst day GMV | 100% wrong |
| Orders | +2.3% (redelivered duplicates counted twice) |
| Late events silently dropped | 5,247 |
| Days matching truth | 0 of 30 |

## How each guarantee is enforced
- **No loss, no double count:** each batch's rows and its partition offset commit in one DuckDB transaction. A crash rolls back both, and the consumer resumes from the last committed offset.
- **Idempotent writes:** `PRIMARY KEY(event_id)` plus `INSERT OR IGNORE`, and in-batch dedup.
- **Schema drift:** v1 `price_cents` and v2 `amount_cents` + `currency` normalize to one contract.
- **Data quality:** rule failures go to `quarantine` with a reason. Unparseable payloads go to `dead_letter`. Nothing is silently dropped.
- **Late data:** watermark = min over partitions of max event time - 6 h, the same rule Flink and Kafka Streams use. A payment or refund marks the day its order was placed as dirty, so only affected days are recomputed.

## Failure analysis (what it does not do yet)
- **Late flag caught 60% of late events, with 100% precision.** The flag is conservative: round-robin reading lets the slowest partition hold the watermark back. Correctness does not depend on the flag, because late events are always written and their days recomputed. A per-partition consumer with smaller batches would tighten it.
- **Single process:** this is a single-process consumer. Horizontal scale would come from one consumer per partition, which the offset table already supports.

## Reproduce
```
pip install -r requirements.txt
python src/run_all.py      # generate, run with 3 crashes, replay, score, naive baseline -> results/metrics.json
pytest -q                  # exactly-once under crashes, deterministic replay, schema contract, DQ rules
```
