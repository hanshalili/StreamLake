"""Sends the events of a made-up shop to Kafka, each one at the moment it happens."""

import argparse
import heapq
import itertools
import logging
import os
import random
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

from confluent_kafka import KafkaError, Message, Producer

from streamlake.events import Event, message, order_story

log = logging.getLogger("shop")


def happenings(orders_per_second: float, rng: random.Random) -> Iterator[Event]:
    """Every event of the shop as it happens, without end."""
    upcoming: list[tuple[str, int, Event]] = []
    numbers = itertools.count()
    next_order = datetime.now(UTC)
    while True:
        now = datetime.now(UTC)
        while next_order <= now:
            for event in order_story(next_order, rng):
                heapq.heappush(upcoming, (event["event_time"], next(numbers), event))
            next_order += timedelta(seconds=rng.expovariate(orders_per_second))
        while upcoming and datetime.fromisoformat(upcoming[0][0]) <= now:
            yield heapq.heappop(upcoming)[2]
        time.sleep(0.05)


def report_failure(error: KafkaError | None, sent: Message) -> None:
    if error:
        log.error("A message was not delivered: %s", error)


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m streamlake.shop", description=__doc__)
    parser.add_argument("--orders-per-second", type=float, default=5)
    arguments = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    # With idempotence on, Kafka drops the second copy of a message that had to be sent again.
    kafka = os.environ.get("KAFKA", "localhost:9092")
    producer = Producer({"bootstrap.servers": kafka, "enable.idempotence": True})
    rng = random.Random()
    try:
        for count, event in enumerate(happenings(arguments.orders_per_second, rng), start=1):
            # Events of one order share a key, so Kafka keeps them in order.
            producer.produce(
                "events", message(event, rng), key=event["order_id"], on_delivery=report_failure
            )
            producer.poll(0)
            if count % 1000 == 0:
                log.info("%d events sent", count)
    finally:
        producer.flush(30)


if __name__ == "__main__":
    main()
