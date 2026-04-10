from __future__ import annotations

import json
import sys
import os
import logging
from unittest.mock import MagicMock, patch, call

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# ---------------------------------------------------------------------------
# Stub out confluent_kafka before producer.kafka_producer is imported so that
# tests run without a real Kafka installation.
# ---------------------------------------------------------------------------
_mock_producer_class = MagicMock()
_mock_kafka_exception = type("KafkaException", (Exception,), {})

mock_confluent_kafka = MagicMock()
mock_confluent_kafka.Producer = _mock_producer_class
mock_confluent_kafka.KafkaException = _mock_kafka_exception

sys.modules.setdefault("confluent_kafka", mock_confluent_kafka)

# Now it is safe to import the module under test.
from producer.kafka_producer import RetailKafkaProducer  # noqa: E402
from producer.models import OrderEvent, PaymentEvent, ShipmentEvent, ReturnEvent  # noqa: E402


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_producer(extra_config=None):
    """Return a RetailKafkaProducer whose underlying confluent Producer is a fresh Mock."""
    mock_inner = MagicMock()
    with patch("producer.kafka_producer.Producer", return_value=mock_inner):
        rp = RetailKafkaProducer(
            bootstrap_servers="localhost:9092",
            topic_prefix="retail",
            extra_config=extra_config,
        )
    # Expose inner mock for assertion convenience
    rp._producer = mock_inner
    return rp, mock_inner


# ---------------------------------------------------------------------------
# Topic routing tests
# ---------------------------------------------------------------------------

class TestTopicRouting:
    def test_topic_routing_order(self):
        rp, inner = _make_producer()
        event = OrderEvent.create_random()
        rp.produce_event(event)
        topic_used = inner.produce.call_args.kwargs["topic"]
        assert topic_used == "retail.orders"

    def test_topic_routing_payment(self):
        rp, inner = _make_producer()
        event = PaymentEvent.create_random()
        rp.produce_event(event)
        topic_used = inner.produce.call_args.kwargs["topic"]
        assert topic_used == "retail.payments"

    def test_topic_routing_shipment(self):
        rp, inner = _make_producer()
        event = ShipmentEvent.create_random()
        rp.produce_event(event)
        topic_used = inner.produce.call_args.kwargs["topic"]
        assert topic_used == "retail.shipments"

    def test_topic_routing_return(self):
        rp, inner = _make_producer()
        event = ReturnEvent.create_random()
        rp.produce_event(event)
        topic_used = inner.produce.call_args.kwargs["topic"]
        assert topic_used == "retail.returns"

    def test_unknown_event_type_raises(self):
        rp, _ = _make_producer()
        event = OrderEvent.create_random()
        # Force an invalid event_type bypassing Pydantic validation
        object.__setattr__(event, "event_type", "invalid")
        with pytest.raises(ValueError, match="Unknown event_type"):
            rp.produce_event(event)


# ---------------------------------------------------------------------------
# Key encoding test
# ---------------------------------------------------------------------------

class TestEventKey:
    def test_event_id_used_as_key(self):
        rp, inner = _make_producer()
        event = OrderEvent.create_random()
        rp.produce_event(event)
        key_passed = inner.produce.call_args.kwargs["key"]
        assert key_passed == event.event_id.encode("utf-8")


# ---------------------------------------------------------------------------
# Delivery callback tests
# ---------------------------------------------------------------------------

class TestDeliveryCallback:
    def test_delivery_callback_logs_error(self, caplog):
        rp, _ = _make_producer()
        mock_err = MagicMock()
        mock_msg = MagicMock()
        mock_msg.topic.return_value = "retail.orders"
        mock_msg.partition.return_value = 0

        with caplog.at_level(logging.ERROR, logger="producer.kafka_producer"):
            rp._delivery_callback(err=mock_err, msg=mock_msg)

        assert any("Delivery failed" in r.message for r in caplog.records)

    def test_delivery_callback_logs_debug_on_success(self, caplog):
        rp, _ = _make_producer()
        mock_msg = MagicMock()
        mock_msg.topic.return_value = "retail.orders"
        mock_msg.partition.return_value = 0
        mock_msg.offset.return_value = 42
        mock_msg.key.return_value = b"some-uuid"

        with caplog.at_level(logging.DEBUG, logger="producer.kafka_producer"):
            rp._delivery_callback(err=None, msg=mock_msg)

        assert any(r.levelno == logging.DEBUG for r in caplog.records)


# ---------------------------------------------------------------------------
# Flush delegation test
# ---------------------------------------------------------------------------

class TestFlush:
    def test_flush_called_on_exit(self):
        rp, inner = _make_producer()
        inner.flush.return_value = 0
        result = rp.flush(timeout=5.0)
        inner.flush.assert_called_once_with(timeout=5.0)
        assert result == 0


# ---------------------------------------------------------------------------
# Extra config merging test
# ---------------------------------------------------------------------------

class TestExtraConfig:
    def test_extra_config_merged(self):
        captured_config = {}

        def fake_producer_init(config):
            captured_config.update(config)
            return MagicMock()

        with patch("producer.kafka_producer.Producer", side_effect=fake_producer_init):
            RetailKafkaProducer(
                bootstrap_servers="localhost:9092",
                topic_prefix="retail",
                extra_config={"compression.type": "gzip"},
            )

        assert captured_config.get("compression.type") == "gzip"
        # Base keys must still be present
        assert captured_config.get("bootstrap.servers") == "localhost:9092"
        assert captured_config.get("acks") == "all"
