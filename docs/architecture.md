# System Architecture — Real-Time Customer Heartbeat Monitoring

## Data Flow

```
[data_generator.py]
  Pydantic HeartbeatRecord
  customer_id | timestamp | heart_rate
        │
        │  validated JSON string
        ▼
[producer.py]
  KafkaProducer
  - enable_idempotence=True
  - acks=all, retries=5
  - keyed by customer_id (consistent partitioning)
  - SIGINT/SIGTERM → producer.flush() + producer.close()
        │
        │  Kafka topic: heartbeat-events (3 partitions)
        ▼
[Kafka Broker]  ←──── [Zookeeper]
  Topic: heartbeat-events
  Partitions: 3
  Auto-create: enabled
        │
        │  poll (consumer_timeout_ms=1000)
        ▼
[consumer.py]
  KafkaConsumer
  - enable_auto_commit=False
  - Validates heart_rate → is_anomaly flag
  - Accumulates batch list
  - Flush when: len(batch) >= 500  OR  elapsed >= 5s
  - execute_values() → single bulk INSERT
  - connection.commit() → consumer.commit()  (order matters!)
  - SIGINT/SIGTERM → flush remaining batch → consumer.close()
        │
        │  COPY / bulk INSERT
        ▼
[PostgreSQL]
  Table: heartbeat_records
  ┌────────────┬─────────────┬─────────────┬───────────┬────────────┬─────────────┐
  │ id (SERIAL)│ customer_id │  timestamp  │heart_rate │ is_anomaly │ ingested_at │
  └────────────┴─────────────┴─────────────┴───────────┴────────────┴─────────────┘
  Indexes:
    - idx_heartbeat_timestamp  (timestamp DESC)
    - idx_heartbeat_customer   (customer_id)
    - idx_heartbeat_customer_timestamp (customer_id, timestamp DESC)
```

---

## Component Responsibilities

| Component | File | Responsibility |
|---|---|---|
| Config & Logging | `src/config.py` | Loads `.env`, exposes typed constants, configures `logging` to stdout |
| Data Generator | `src/data_generator.py` | Creates Pydantic-validated random heartbeat records |
| Kafka Producer | `src/producer.py` | Serialises records to JSON, sends to topic with idempotent delivery |
| Kafka Consumer | `src/consumer.py` | Polls topic, validates anomalies, batch-inserts to PostgreSQL |
| Database Schema | `sql/schema.sql` | Defines `heartbeat_records` table and three query-optimised indexes |
| Infrastructure | `docker-compose.yml` | Orchestrates Zookeeper, Kafka, PostgreSQL |
| Unit Tests | `tests/test_pipeline.py` | Tests generator, Pydantic validation, and anomaly detection |

---

## Reliability Properties

| Property | Mechanism |
|---|---|
| **No duplicate inserts (producer side)** | `enable_idempotence=True` + `acks=all` |
| **No data loss (consumer side)** | Manual offset commit only after `connection.commit()` |
| **High write throughput** | `execute_values` bulk INSERT — one round-trip per batch |
| **Crash recovery** | `auto_offset_reset=earliest` — consumer replays from last committed offset |
| **Clean shutdown** | `SIGTERM` handler flushes remaining batch and closes connections |
| **Schema safety** | Pydantic rejects malformed messages before they reach the network |

---

## Anomaly Detection Rules

| Condition | Flag |
|---|---|
| `heart_rate < 40` (bradycardia) | `is_anomaly = TRUE` |
| `heart_rate > 150` (tachycardia / exercise peak) | `is_anomaly = TRUE` |
| `40 ≤ heart_rate ≤ 150` | `is_anomaly = FALSE` |

---

## Useful Queries

```sql
-- Total records, average BPM, anomaly count
SELECT COUNT(*), ROUND(AVG(heart_rate)::numeric, 1), SUM(is_anomaly::int)
FROM heartbeat_records;

-- Last 10 records
SELECT * FROM heartbeat_records ORDER BY timestamp DESC LIMIT 10;

-- Anomalies per customer
SELECT customer_id, COUNT(*) AS anomalies
FROM heartbeat_records
WHERE is_anomaly = TRUE
GROUP BY customer_id
ORDER BY anomalies DESC;

-- Average BPM per customer in the last hour
SELECT customer_id, ROUND(AVG(heart_rate)::numeric, 1) AS avg_bpm
FROM heartbeat_records
WHERE timestamp >= NOW() - INTERVAL '1 hour'
GROUP BY customer_id;
```
