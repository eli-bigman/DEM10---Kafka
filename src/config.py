"""
config.py — Central configuration and logging setup.

Loads all settings from the .env file and exposes them as typed constants.
Also configures the root logging module for docker-compatible stdout output.
"""

import logging
import os
import sys

from dotenv import load_dotenv

# Load .env file (works both locally and in Docker via env_file:)
load_dotenv()

# ---------------------------------------------------------------------------
# Logging — StreamHandler to stdout so `docker logs` captures everything
# ---------------------------------------------------------------------------
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)

# ---------------------------------------------------------------------------
# Kafka settings
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC: str = os.getenv("KAFKA_TOPIC", "heartbeat-events")
KAFKA_GROUP_ID: str = os.getenv("KAFKA_GROUP_ID", "heartbeat-consumers")

# ---------------------------------------------------------------------------
# PostgreSQL settings
# ---------------------------------------------------------------------------
POSTGRES_HOST: str = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT: int = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB: str = os.getenv("POSTGRES_DB", "heartbeat_db")
POSTGRES_USER: str = os.getenv("POSTGRES_USER", "heartbeat_user")
POSTGRES_PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "heartbeat_pass")

# ---------------------------------------------------------------------------
# Consumer batch settings
# ---------------------------------------------------------------------------
BATCH_SIZE: int = int(os.getenv("BATCH_SIZE", "500"))
BATCH_TIMEOUT_SECONDS: float = float(os.getenv("BATCH_TIMEOUT_SECONDS", "5"))

# ---------------------------------------------------------------------------
# Generator settings
# ---------------------------------------------------------------------------
NUM_CUSTOMERS: int = 10          # customer_001 … customer_010
PRODUCER_SLEEP_INTERVAL: float = 0.5  # seconds between messages
