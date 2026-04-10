from __future__ import annotations

import json
import logging
from typing import Optional

from confluent_kafka import Producer, KafkaException

from producer.models import BaseEvent

logger = logging.getLogger(__name__)


class RetailKafkaProducer:
    """Confluent Kafka producer for retail events."""

    TOPIC_MAP = {
        "order": "orders",
        "payment": "payments",
        "shipment": "shipments",
        "return": "returns",
    }

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic_prefix: str = "retail",
        extra_config: Optional[dict] = None,
    ) -> None:
        self.topic_prefix = topic_prefix
        self._delivery_errors: int = 0
        config: dict = {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "retries": 3,
            "retry.backoff.ms": 500,
            "compression.type": "lz4",
            "linger.ms": 10,
            "batch.size": 16384,
        }
        if extra_config:
            config.update(extra_config)
        self._producer = Producer(config)

    def _get_topic(self, event_type: str) -> str:
        suffix = self.TOPIC_MAP.get(event_type)
        if suffix is None:
            raise ValueError(f"Unknown event_type: {event_type!r}")
        return f"{self.topic_prefix}.{suffix}"

    @property
    def delivery_errors(self) -> int:
        return self._delivery_errors

    def _delivery_callback(self, err, msg) -> None:
        if err:
            self._delivery_errors += 1
            logger.error(
                "Delivery failed for topic=%s partition=%s: %s",
                msg.topic(),
                msg.partition(),
                err,
            )
        else:
            logger.debug(
                "Delivered event_id=%s to %s [%d] @ offset %d",
                msg.key().decode("utf-8") if msg.key() else "?",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def produce_event(self, event: BaseEvent) -> None:
        topic = self._get_topic(event.event_type)
        payload = event.model_dump_json().encode("utf-8")
        key = event.event_id.encode("utf-8")
        try:
            self._producer.produce(
                topic=topic,
                key=key,
                value=payload,
                callback=self._delivery_callback,
            )
            self._producer.poll(0)
        except KafkaException as exc:
            logger.error("Failed to produce event %s: %s", event.event_id, exc)
            raise

    def flush(self, timeout: float = 30.0) -> int:
        """Flush pending messages. Returns number of messages still in queue."""
        return self._producer.flush(timeout=timeout)
