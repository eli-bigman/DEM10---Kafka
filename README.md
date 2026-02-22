# Real-Time Customer Heartbeat Monitoring System

A production-grade data pipeline that generates synthetic heartbeat data for multiple customers, streams it through Apache Kafka, validates it, and stores it in PostgreSQL with exactly-once processing (Upsert deduplication). 

The entire architecture is orchestrated with Docker Compose, and includes a live Grafana dashboard for real-time monitoring.

---

## Architecture Overview

![Data Flow](docs/architecture_img.png)

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Compose v2)
- Git
- GNU Make (`make`)
  - **Mac/Linux**: Installed by default or via `build-essential`.
  - **Windows**: Install via Winget (`winget install GnuWin32.Make`) or Chocolatey (`choco install make`).

---

## Quick Start (Running the Project)

The entire project (Infrastructure, Data Generator, Consumer, and Grafana) is fully dockerized. You can spin up the full pipeline with a few simple commands.

### 1. Clone the project

```bash
git clone <repository_url>
cd "DEM10 - Kafka"
```

### 2. Configure environment variables

We use environment variables to configure ports, credentials, and batch settings. 

Copy the provided `.env.example` file to create your own local `.env` file:

```bash
cp .env.example .env
```
*(The defaults in `.env.example` will work perfectly for local development out of the box).*

### 3. Spin up the pipeline

This project includes a `Makefile` to automate all operations. To boot up all services (Kafka, PostgreSQL, Python Apps, and Grafana), simply run:

```bash
make start
```

Wait ~15-30 seconds for all containers to start up and for the Kafka broker to finish leader election.

You can verify that all 6 containers are running safely:
```bash
docker-compose ps
```

### 4. View the Real-Time Dashboard

The pipeline is now generating, streaming, and ingesting heartbeat data into PostgreSQL.

1. Open your browser and go to: **[http://localhost:3000](http://localhost:3000)**
2. **Log in** to Grafana:
   - **Username:** `admin`
   - **Password:** `admin`
3. A pre-configured PostgreSQL data source is already established. You can navigate to **Dashboards** to view the live synthetic heartbeat data flowing in real time!

---

## Useful Commands

You can run `make help` at any time to see a list of all available shortcuts.

### Check the live logs
To see the Python consumer processing batches and catching anomalies in real-time:
```bash
make logs
```

### Run Unit Tests
```bash
make test
```

### Query the Database Manually
You can interact with the PostgreSQL database directly to verify data ingestion:
```bash
docker-compose exec postgres psql -U heartbeat_user -d heartbeat_db -c \
  "SELECT COUNT(*), ROUND(AVG(heart_rate)::numeric,1) AS avg_bpm, \
   SUM(is_anomaly::int) AS anomalies FROM heartbeat_records;"
```

### Stopping and Cleaning the Pipeline
To gracefully shut down all services (the python scripts will flush remaining messages before exiting):
```bash
make stop
```
To completely wipe the database and start fresh next time:
```bash
make clean
```

---

## Project Structure

```text
DEM10 - Kafka/
├── docker-compose.yml          # Orchestrates Zookeeper, Kafka, Postgres, Grafana, Python Apps
├── .env.example                # Example environment configuration
├── README.md                   # This file
├── sql/
│   └── schema.sql              # DB table + indexes (auto-loaded by Postgres on first boot)
├── src/
│   ├── config.py               # Shared config & logging setup
│   ├── data_generator.py       # Pydantic model + synthetic data logic
│   ├── producer.py             # Kafka producer script
│   └── consumer.py             # Batch consumer + anomaly detection + DB writer
├── grafana/
│   └── provisioning/           # Grafana automated datasource & dashboard setup
├── tests/
│   └── test_pipeline.py        # Unit tests
└── docs/
    └── architecture.md         # Detailed sequence walkthroughs
```

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| **Pydantic Validation** | Catches bad data types at generation time, before it ever enters the network. |
| **Batch Inserts (`execute_values`)** | Orders of magnitude faster than row-by-row `INSERT` for high-throughput streaming. |
| **Manual Offset Commits** | The Kafka consumer only commits its offset *after* the PostgreSQL transaction finishes successfully. Guarantees zero data loss even if the container crashes mid-batch. |
| **PostgreSQL Upsert Deduplication** | Employs `ON CONFLICT (customer_id, timestamp) DO NOTHING` to safely drop any duplicated messages delivered by Kafka retries, guaranteeing exactly-once processing. |
| **Graceful Shutdowns** | Scripts catch `SIGINT`/`SIGTERM` to flush remaining in-flight messages and batches before the containers exit cleanly. |
