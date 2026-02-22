# System Architecture — Real-Time Customer Heartbeat Monitoring

## Data Flow

![Data Flow](architecture_img.png)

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

---

## End-to-End Walkthrough: A Single Heartbeat Event

To understand how the system works in practice, let's trace a single heartbeat event from generation to database storage.

### 1. Data Generation (`src/data_generator.py`)
At `14:30:05`, the python script `producer.py` invokes the `generate_record()` function. 
* A random customer ID is picked: `customer_042`.
* A random heart rate is generated: `165` (which is unusually high).
* The Pydantic model (`HeartbeatRecord`) validates these data types and serializes them into a JSON string: 
  `{"customer_id": "customer_042", "timestamp": "2026-02-22T14:30:05Z", "heart_rate": 165}`

### 2. Kafka Producer (`src/producer.py`)
The producer receives the JSON string and sends it to the `heartbeat-events` Kafka topic.
* **Partitioning:** Because we set the `key` to `customer_042`, Kafka hashes this string and assigns it to Partition `1`. 
* **Delivery:** The producer waits for the Kafka cluster to respond. Because `acks=all` is set, Kafka won't acknowledge the message until the primary broker and all replicas have safely stored it.

### 3. Kafka Broker (`docker-compose.yml`)
The Kafka Broker receives the message. 
* *(Note: Zookeeper is running in the background coordinating the cluster, but the broker handles the actual message routing without Zookeeper's direct involvement per-message).*
* The broker appends the message to the end of Partition `1` and increments the offset for that partition (e.g., offset `1004`).

### 4. Kafka Consumer (`src/consumer.py`)
The consumer is continuously running a loop, pinging the broker every 1 second via `consumer.poll(timeout_ms=1000)`.
* It receives the new message (offset `1004`).
* **Validation:** It reads `heart_rate = 165`. Because this is `> 150`, it triggers `is_anomaly(165)` which returns `TRUE`.
* **Accumulation:** Instead of writing to the database immediately, the consumer appends a tuple to its local Python `batch` list: `("customer_042", "2026-02-22T14:30:05Z", 165, True)`.
* **Condition Check:** The consumer checks if the `batch` length is ≥ 500, or if 5 seconds have elapsed. If neither is true, it goes back to waiting for more data (the **"batch not ready"** branch in an architecture sequence).

### 5. PostgreSQL Upsert (`sql/schema.sql`)
Let's assume 5 seconds have now elapsed since the last database write (the **"batch ready"** branch). 
* The consumer triggers `flush_batch()`.
* It takes all accumulated tuples and executes a single bulk SQL statement: `execute_values(cur, INSERT_SQL, batch)`.
* Because we added an `ON CONFLICT (customer_id, timestamp) DO NOTHING` constraint, if this exact `customer_042` event was somehow delivered twice by Kafka, PostgreSQL will safely ignore the duplicate row.
* **Commit Order:** The consumer runs `conn.commit()` to finalize the PostgreSQL transaction. *Only after this succeeds* does it run `consumer.commit()` to tell Kafka, "I have successfully processed up to offset `1004`, never send me these messages again."
