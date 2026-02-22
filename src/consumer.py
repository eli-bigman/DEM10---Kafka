"""
consumer.py — Kafka consumer with batch inserts and manual offset management.

Features
--------
- Reads from `heartbeat-events` topic
- Validates heart_rate and flags anomalies
- Accumulates messages into a batch; flushes to PostgreSQL when:
    • batch size reaches BATCH_SIZE, OR
    • BATCH_TIMEOUT_SECONDS have elapsed since last flush
- Uses psycopg2.extras.execute_values for a single bulk INSERT per flush
- Commits Kafka offset ONLY after a successful DB transaction (at-least-once delivery)
- Graceful shutdown on SIGINT / SIGTERM
"""

import json
import logging
import signal
import time
from typing import Any

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer
from kafka.errors import KafkaError

import config

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------
INSERT_SQL = """
    INSERT INTO heartbeat_records
        (customer_id, timestamp, heart_rate, is_anomaly)
    VALUES %s
    ON CONFLICT (customer_id, timestamp) DO NOTHING
"""

# ---------------------------------------------------------------------------
# Anomaly thresholds
# ---------------------------------------------------------------------------
ANOMALY_LOW = 40
ANOMALY_HIGH = 150


# ---------------------------------------------------------------------------
# Anomaly detection
# ---------------------------------------------------------------------------
def is_anomaly(heart_rate: int) -> bool:
    return heart_rate < ANOMALY_LOW or heart_rate > ANOMALY_HIGH


# ---------------------------------------------------------------------------
# Shutdown flag
# ---------------------------------------------------------------------------
_running = True


def _shutdown_handler(signum, frame):
    global _running
    logger.info("Received signal %s — initiating graceful shutdown...", signum)
    _running = False


signal.signal(signal.SIGINT, _shutdown_handler)
signal.signal(signal.SIGTERM, _shutdown_handler)


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def build_db_connection() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=config.POSTGRES_HOST,
        port=config.POSTGRES_PORT,
        dbname=config.POSTGRES_DB,
        user=config.POSTGRES_USER,
        password=config.POSTGRES_PASSWORD,
    )


# ---------------------------------------------------------------------------
# Batch flush
# ---------------------------------------------------------------------------
def flush_batch(
    batch: list[tuple[Any, ...]],
    conn: psycopg2.extensions.connection,
    consumer: KafkaConsumer,
) -> None:
    """
    Flush `batch` to PostgreSQL in a single transaction, then commit the
    Kafka offset. Raises on DB error (caller will handle).
    """
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, INSERT_SQL, batch)
    conn.commit()
    consumer.commit()  # offset committed AFTER successful DB write
    logger.info("Flushed %d records to PostgreSQL and committed offset.", len(batch))


# ---------------------------------------------------------------------------
# Main consumer loop
# ---------------------------------------------------------------------------
def main() -> None:
    logger.info(
        "Starting consumer → broker=%s topic=%s group=%s",
        config.KAFKA_BOOTSTRAP_SERVERS,
        config.KAFKA_TOPIC,
        config.KAFKA_GROUP_ID,
    )

    consumer = KafkaConsumer(
        config.KAFKA_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,       # manual commit after DB flush
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1000,      # unblock poll loop every 1 s for timeout check
    )

    # Retry DB connection up to 10 times 
    conn = None
    for attempt in range(1, 11):
        try:
            conn = build_db_connection()
            logger.info("Connected to PostgreSQL.")
            break
        except psycopg2.OperationalError as exc:
            logger.warning("DB connection attempt %d/10 failed: %s", attempt, exc)
            time.sleep(3)

    if conn is None:
        logger.critical("Could not connect to PostgreSQL after 10 attempts. Exiting.")
        return

    batch: list[tuple[Any, ...]] = []
    last_flush_time = time.monotonic()
    total_inserted = 0

    try:
        while _running:
            # Poll for messages with a timeout
            msg_pack = consumer.poll(timeout_ms=1000)

            if msg_pack:
                for tp, messages in msg_pack.items():
                    for message in messages:
                        if not _running:
                            break

                        data = message.value
                        hr = data.get("heart_rate", 0)
                        anomaly = is_anomaly(hr)

                        if anomaly:
                            logger.warning(
                                "Anomaly detected — customer=%s heart_rate=%d",
                                data.get("customer_id"),
                                hr,
                            )

                        batch.append((
                            data["customer_id"],
                            data["timestamp"],
                            hr,
                            anomaly,
                        ))

                        # Flush when batch is full
                        if len(batch) >= config.BATCH_SIZE:
                            flush_batch(batch, conn, consumer)
                            total_inserted += len(batch)
                            batch.clear()
                            last_flush_time = time.monotonic()

            # Flush when timeout has elapsed (even if batch is not full)
            elapsed = time.monotonic() - last_flush_time
            if batch and elapsed >= config.BATCH_TIMEOUT_SECONDS:
                logger.info(
                    "Timeout flush triggered (%.1fs elapsed, %d records).",
                    elapsed,
                    len(batch),
                )
                flush_batch(batch, conn, consumer)
                total_inserted += len(batch)
                batch.clear()
                last_flush_time = time.monotonic()

    except KafkaError as exc:
        logger.critical("Unrecoverable Kafka error: %s", exc, exc_info=True)

    finally:
        # Flush any remaining records before exit
        if batch:
            logger.info("Flushing remaining %d records before shutdown...", len(batch))
            try:
                flush_batch(batch, conn, consumer)
                total_inserted += len(batch)
            except Exception as exc:
                logger.error("Final flush failed: %s", exc, exc_info=True)

        consumer.close()
        if conn and not conn.closed:
            conn.close()
        logger.info(
            "Consumer shut down cleanly. Total records inserted: %d", total_inserted
        )


if __name__ == "__main__":
    main()
