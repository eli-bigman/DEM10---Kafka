"""
producer.py — Idempotent Kafka producer for heartbeat data.

Features
--------
- Pydantic-validated data from data_generator
- Idempotent delivery (enable_idempotence=True, acks=all)
- Graceful shutdown on SIGINT / SIGTERM
- Structured logging to stdout
"""

import logging
import signal
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError

import config
from data_generator import generate_record

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Shutdown flag
# ---------------------------------------------------------------------------
running = True


def _shutdown_handler(signum, frame):
    global running
    logger.info("Received signal %s — initiating graceful shutdown...", signum)
    running = False


signal.signal(signal.SIGINT, _shutdown_handler)
signal.signal(signal.SIGTERM, _shutdown_handler)


# ---------------------------------------------------------------------------
# Delivery callbacks
# ---------------------------------------------------------------------------
def _on_send_success(record_metadata) -> None:
    logger.info(
        "Delivered → topic=%s partition=%d offset=%d",
        record_metadata.topic,
        record_metadata.partition,
        record_metadata.offset,
    )


def _on_send_error(exc: Exception) -> None:
    logger.error("Delivery failed: %s", exc, exc_info=True)


# ---------------------------------------------------------------------------
# Producer factory
# ---------------------------------------------------------------------------
def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        # --- Idempotence & reliability ---
        enable_idempotence=True,   # exactly-once delivery per session
        acks="all",                # wait for all in-sync replicas
        retries=5,
        max_in_flight_requests_per_connection=5,  # max allowed with idempotence
        # --- Serialisation ---
        value_serializer=lambda v: v.encode("utf-8"),
    )


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def main() -> None:
    logger.info(
        "Starting producer → broker=%s topic=%s",
        config.KAFKA_BOOTSTRAP_SERVERS,
        config.KAFKA_TOPIC,
    )

    producer = build_producer()
    messages_sent = 0

    try:
        while running:
            record = generate_record()
            payload = record.model_dump_json()

            producer.send(
                config.KAFKA_TOPIC,
                value=payload,
                key=record.customer_id.encode("utf-8"),  # partition by customer
            ).add_callback(_on_send_success).add_errback(_on_send_error)

            messages_sent += 1
            time.sleep(config.PRODUCER_SLEEP_INTERVAL)

    except KafkaError as exc:
        logger.critical("Unrecoverable Kafka error: %s", exc, exc_info=True)
    finally:
        logger.info(
            "Flushing %d in-flight messages before exit...", messages_sent
        )
        producer.flush()
        producer.close()
        logger.info("Producer shut down cleanly. Total sent: %d", messages_sent)


if __name__ == "__main__":
    main()
