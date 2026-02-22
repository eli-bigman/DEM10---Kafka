"""
data_generator.py — Synthetic heartbeat data generator.

Uses a Pydantic model to strictly validate generated records before
they are serialised and sent to Kafka.
"""

import logging
import random
from datetime import datetime, timezone

from pydantic import BaseModel, Field, field_validator

import config  # initialises logging on import

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Customers pool
# ---------------------------------------------------------------------------
CUSTOMER_IDS: list[str] = [
    f"customer_{i:03d}" for i in range(1, config.NUM_CUSTOMERS + 1)
]

# ---------------------------------------------------------------------------
# Heart-rate weight distribution (realistic resting/active range)
# 60 % of readings in normal range (60-100), rest spread across 40-180
# ---------------------------------------------------------------------------
_NORMAL_WEIGHT = 0.60
_LOW_WEIGHT = 0.05      # < 60 (bradycardia-like)
_HIGH_WEIGHT = 0.35     # > 100 (exercise / anomaly)


# ---------------------------------------------------------------------------
# Pydantic schema
# ---------------------------------------------------------------------------
class HeartbeatRecord(BaseModel):
    """Strict schema for a single heartbeat reading."""

    customer_id: str = Field(..., pattern=r"^customer_\d{3}$")
    timestamp: datetime
    heart_rate: int = Field(..., ge=40, le=180)

    @field_validator("timestamp")
    @classmethod
    def must_be_utc(cls, v: datetime) -> datetime:
        """Ensure timestamp is timezone-aware (UTC)."""
        if v.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")
        return v


# ---------------------------------------------------------------------------
# Generator
# ---------------------------------------------------------------------------
def _random_heart_rate() -> int:
    """Return a weighted-random heart rate in [40, 180]."""
    bucket = random.random()
    if bucket < _LOW_WEIGHT:
        return random.randint(40, 59)
    elif bucket < _LOW_WEIGHT + _NORMAL_WEIGHT:
        return random.randint(60, 100)
    else:
        return random.randint(101, 180)


def generate_record() -> HeartbeatRecord:
    """
    Generate and return one validated HeartbeatRecord.

    Raises:
        pydantic.ValidationError: if generated values fail schema constraints
                                   (should never happen with this generator).
    """
    record = HeartbeatRecord(
        customer_id=random.choice(CUSTOMER_IDS),
        timestamp=datetime.now(tz=timezone.utc),
        heart_rate=_random_heart_rate(),
    )
    logger.debug("Generated record: %s", record.model_dump_json())
    return record


# ---------------------------------------------------------------------------
# Standalone test
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    logger.info("Generating 5 sample heartbeat records...")
    for _ in range(5):
        rec = generate_record()
        print(rec.model_dump_json(indent=2))
