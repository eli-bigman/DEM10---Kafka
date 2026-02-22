# Real-Time Customer Heartbeat Monitoring System

A production-grade data pipeline that generates synthetic heartbeat data for
multiple customers, streams it through Apache Kafka, validates it, and stores
it in PostgreSQL — all orchestrated with Docker Compose.

---

## Architecture Overview

```
┌─────────────────────┐     JSON      ┌───────────────┐     poll      ┌─────────────────────┐
│  data_generator.py  │ ──────────►  │  producer.py  │ ──────────►  │    Kafka Broker     │
│  (Pydantic model)   │              │  (idempotent) │              │  topic: heartbeat-  │
└─────────────────────┘              └───────────────┘              │       events        │
                                                                     └────────┬────────────┘
                                                                              │ consume
                                                                     ┌────────▼────────────┐
                                                                     │    consumer.py      │
                                                                     │  batch insert +     │
                                                                     │  manual offset      │
                                                                     └────────┬────────────┘
                                                                              │ INSERT
                                                                     ┌────────▼────────────┐
                                                                     │     PostgreSQL      │
                                                                     │  heartbeat_records  │
                                                                     └─────────────────────┘
```

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Compose v2)
- Python 3.11+
- `pip`

---

## Quick Start

### 1. Clone / navigate to the project

```bash
cd "DEM10 - Kafka"
```

### 2. Configure environment

The `.env` file is pre-populated with sensible defaults for local development.
Edit it if you need different credentials or ports.

```bash
# .env defaults (already present)
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC=heartbeat-events
POSTGRES_DB=heartbeat_db
POSTGRES_USER=heartbeat_user
POSTGRES_PASSWORD=heartbeat_pass
BATCH_SIZE=500
BATCH_TIMEOUT_SECONDS=5
```

### 3. Start Kafka + PostgreSQL

```bash
docker-compose up -d
```

Wait ~15 seconds for all services to become healthy.

```bash
docker-compose ps   # all containers should show "Up"
```

### 4. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 5. Run the Consumer (Terminal 1)

```bash
cd src
python consumer.py
```

The consumer connects to Kafka and PostgreSQL, then waits for messages.

### 6. Run the Producer (Terminal 2)

```bash
cd src
python producer.py
```

The producer generates one heartbeat per 0.5 seconds and sends it to Kafka.

---

## Running Tests

Unit tests do **not** require Docker:

```bash
pip install pytest
pytest tests/test_pipeline.py -v
```

Expected output:

```
tests/test_pipeline.py::TestDataGenerator::test_record_has_required_fields PASSED
tests/test_pipeline.py::TestDataGenerator::test_field_types_are_correct PASSED
tests/test_pipeline.py::TestDataGenerator::test_heart_rate_within_valid_range PASSED
tests/test_pipeline.py::TestDataGenerator::test_customer_id_matches_pattern PASSED
tests/test_pipeline.py::TestDataGenerator::test_timestamp_is_timezone_aware PASSED
tests/test_pipeline.py::TestDataGenerator::test_serialises_to_valid_json PASSED
tests/test_pipeline.py::TestPydanticValidation::test_rejects_heart_rate_below_minimum PASSED
tests/test_pipeline.py::TestPydanticValidation::test_rejects_heart_rate_above_maximum PASSED
tests/test_pipeline.py::TestPydanticValidation::test_rejects_invalid_customer_id_pattern PASSED
tests/test_pipeline.py::TestPydanticValidation::test_accepts_valid_record PASSED
tests/test_pipeline.py::TestAnomalyDetection::test_low_heart_rate_is_anomaly PASSED
tests/test_pipeline.py::TestAnomalyDetection::test_high_heart_rate_is_anomaly PASSED
tests/test_pipeline.py::TestAnomalyDetection::test_normal_heart_rate_is_not_anomaly PASSED
tests/test_pipeline.py::TestAnomalyDetection::test_boundary_values PASSED
14 passed in X.XXs
```

---

## Verify Data in PostgreSQL

```bash
docker exec -it kafka_postgres psql -U heartbeat_user -d heartbeat_db -c \
  "SELECT COUNT(*), ROUND(AVG(heart_rate)::numeric,1) AS avg_bpm, \
   SUM(is_anomaly::int) AS anomalies FROM heartbeat_records;"
```

---

## Stopping the Pipeline

Press **Ctrl+C** in each terminal window. Both scripts handle `SIGINT` and
`SIGTERM` gracefully (flushing in-flight messages / remaining batches before exit).

```bash
docker-compose down          # stop containers
docker-compose down -v       # stop containers AND remove data volume
```

---

## Project Structure

```
DEM10 - Kafka/
├── docker-compose.yml          # Zookeeper + Kafka + PostgreSQL
├── .env                        # Environment config
├── requirements.txt            # Python dependencies
├── README.md                   # This file
├── implementation_plan.md      # Design decisions & plan
├── sql/
│   └── schema.sql              # DB table + indexes (auto-loaded by Docker)
├── src/
│   ├── config.py               # Shared config & logging setup
│   ├── data_generator.py       # Pydantic model + synthetic data
│   ├── producer.py             # Idempotent Kafka producer
│   └── consumer.py             # Batch consumer + DB writer
├── tests/
│   └── test_pipeline.py        # Unit tests (no Docker needed)
└── docs/
    └── architecture.md         # Detailed component descriptions
```

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| `enable_idempotence=True` on producer | Prevents duplicate records when the broker retries after a timeout |
| `enable_auto_commit=False` on consumer | Kafka offset only committed after DB flush — no data loss on crashes |
| `execute_values` batch insert | Orders of magnitude faster than row-by-row `INSERT` |
| Pydantic `HeartbeatRecord` | Catches bad data at generation time, before it enters the pipeline |
| `logging` to `stdout` | Essential for Docker — all logs captured by `docker logs` |
| `SIGINT`/`SIGTERM` handlers | Clean shutdown without rebalancing delays or data loss |
