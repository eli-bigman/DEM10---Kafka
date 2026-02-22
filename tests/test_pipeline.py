"""
test_pipeline.py — Unit tests for the heartbeat monitoring pipeline.

These tests run WITHOUT requiring Kafka or PostgreSQL (no Docker needed).
"""

import sys
import os

# Allow importing src modules without installing the package
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

import config  # sets up logging
from data_generator import HeartbeatRecord, generate_record
from consumer import is_anomaly


# ---------------------------------------------------------------------------
# Data Generator Tests
# ---------------------------------------------------------------------------

class TestDataGenerator:
    def test_record_has_required_fields(self):
        """Generated record must contain customer_id, timestamp, heart_rate."""
        record = generate_record()
        assert hasattr(record, "customer_id")
        assert hasattr(record, "timestamp")
        assert hasattr(record, "heart_rate")

    def test_field_types_are_correct(self):
        """Fields must have the correct Python types."""
        record = generate_record()
        assert isinstance(record.customer_id, str)
        assert isinstance(record.timestamp, datetime)
        assert isinstance(record.heart_rate, int)

    def test_heart_rate_within_valid_range(self):
        """Heart rate must always be between 40 and 180 bpm."""
        for _ in range(200):   # run many times to cover random distribution
            record = generate_record()
            assert 40 <= record.heart_rate <= 180, (
                f"heart_rate={record.heart_rate} out of [40, 180]"
            )

    def test_customer_id_matches_pattern(self):
        """customer_id must match pattern customer_NNN."""
        record = generate_record()
        import re
        assert re.match(r"^customer_\d{3}$", record.customer_id)

    def test_timestamp_is_timezone_aware(self):
        """Timestamp must be UTC-aware."""
        record = generate_record()
        assert record.timestamp.tzinfo is not None

    def test_serialises_to_valid_json(self):
        """model_dump_json() must produce valid JSON with all expected keys."""
        import json
        record = generate_record()
        payload = json.loads(record.model_dump_json())
        assert "customer_id" in payload
        assert "timestamp" in payload
        assert "heart_rate" in payload


# ---------------------------------------------------------------------------
# Pydantic Validation Tests
# ---------------------------------------------------------------------------

class TestPydanticValidation:
    def test_rejects_heart_rate_below_minimum(self):
        """Pydantic must raise ValidationError for heart_rate < 40."""
        with pytest.raises(ValidationError):
            HeartbeatRecord(
                customer_id="customer_001",
                timestamp=datetime.now(tz=timezone.utc),
                heart_rate=10,  # invalid: below 40
            )

    def test_rejects_heart_rate_above_maximum(self):
        """Pydantic must raise ValidationError for heart_rate > 180."""
        with pytest.raises(ValidationError):
            HeartbeatRecord(
                customer_id="customer_001",
                timestamp=datetime.now(tz=timezone.utc),
                heart_rate=250,  # invalid: above 180
            )

    def test_rejects_invalid_customer_id_pattern(self):
        """Pydantic must raise ValidationError for invalid customer_id format."""
        with pytest.raises(ValidationError):
            HeartbeatRecord(
                customer_id="cust-99",  # invalid: doesn't match pattern
                timestamp=datetime.now(tz=timezone.utc),
                heart_rate=72,
            )

    def test_accepts_valid_record(self):
        """A valid record should not raise."""
        record = HeartbeatRecord(
            customer_id="customer_007",
            timestamp=datetime.now(tz=timezone.utc),
            heart_rate=75,
        )
        assert record.heart_rate == 75


# ---------------------------------------------------------------------------
# Anomaly Detection Tests
# ---------------------------------------------------------------------------

class TestAnomalyDetection:
    def test_low_heart_rate_is_anomaly(self):
        """Heart rate below 40 should be flagged as anomaly."""
        assert is_anomaly(30) is True

    def test_high_heart_rate_is_anomaly(self):
        """Heart rate above 150 should be flagged as anomaly."""
        assert is_anomaly(160) is True

    def test_normal_heart_rate_is_not_anomaly(self):
        """Heart rate in normal range should not be flagged."""
        for hr in [60, 75, 90, 100, 120]:
            assert is_anomaly(hr) is False, f"heart_rate={hr} incorrectly flagged"

    def test_boundary_values(self):
        """Test exact boundary values."""
        assert is_anomaly(40) is False   # minimum valid
        assert is_anomaly(150) is False  # maximum normal
        assert is_anomaly(39) is True    # just below threshold
        assert is_anomaly(151) is True   # just above threshold
