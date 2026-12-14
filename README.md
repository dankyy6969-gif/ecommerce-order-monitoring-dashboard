# Real-Time E-Commerce Order Monitoring Dashboard

Kafka -> Spark Structured Streaming -> SQLite -> Flask -> live HTML dashboard.

```
producer.py --> Kafka topic "orders" --> spark_streaming.py --> metrics.db --> app.py --> static/index.html
 (simulator)      (JSON events)        (windows + watermark)   (sink)       (REST API)     (polls every 3 s)
```

## Prerequisites
Python 3.10/3.11, Java 8/11/17 (for Spark), Docker.

## Run (4 terminals, in this folder)
```bash
pip install -r requirements.txt

docker compose up -d                 # 1. Kafka on localhost:9092
python producer.py                   # 2. creates topic "orders" and streams fake orders
python spark_streaming.py            # 3. Spark job (prints aggregates to console)
python app.py                        # 4. dashboard at http://localhost:5000
```
The first Spark run downloads the Kafka connector (needs internet). Start the producer before Spark
so the topic exists.

## Design notes
| Requirement | Implementation |
|---|---|
| Event schema | `order_id, timestamp, category, amount, region` as JSON (`producer.py`, `ORDER_SCHEMA`) |
| Sliding windows | `window(event_time, "1 minute", "30 seconds")` grouped by `category`; `count` and `sum(amount)` |
| Watermark | `withWatermark("event_time", "2 minutes")`: events later than that are dropped and window state is cleaned up. The producer sends ~5% late events (up to 90 s) to exercise it |
| Dedup | `dropDuplicates(["order_id", "event_time"])`, bounded by the watermark |
| Output mode | `update`: only windows changed in a micro-batch are emitted; upserted into SQLite by `(window_start, category)` |
| Sinks | Console (`show()` in `foreachBatch`) and SQLite file `metrics.db` (WAL mode so Flask can read during writes) |
| Fault tolerance | Checkpointing (`CHECKPOINT_DIR`); the upsert is idempotent, so replayed batches after a restart are safe |
| Dashboard | Flask `/api/metrics`; page polls every 3 s: KPIs, per-category table, bar chart, revenue-per-window line |

## Configuration
All settings are in `config.py` (override Kafka address, DB path and checkpoint dir via env vars).

## Reset
Delete `metrics.db*` and the checkpoint folder (`/tmp/order-dashboard-checkpoint`).
