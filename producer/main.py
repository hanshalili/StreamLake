from __future__ import annotations

import logging
import sys
import time
from typing import Optional

import click

from producer.config import settings
from producer.generator import RetailEventGenerator
from producer.kafka_producer import RetailKafkaProducer


def setup_logging(level: str) -> None:
    logging.basicConfig(
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
        level=getattr(logging, level.upper(), logging.INFO),
    )


@click.command()
@click.option(
    "--rate",
    default=settings.events_per_second,
    show_default=True,
    type=int,
    help="Events per second to produce.",
)
@click.option(
    "--duration",
    default=0,
    show_default=True,
    type=int,
    help="How many seconds to run (0 = infinite).",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Print events to stdout without sending to Kafka.",
)
def main(rate: int, duration: int, dry_run: bool) -> None:
    """Stream Lake retail event producer."""
    setup_logging(settings.log_level)
    logger = logging.getLogger("producer")

    generator = RetailEventGenerator()
    producer: Optional[RetailKafkaProducer] = None

    if not dry_run:
        producer = RetailKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic_prefix=settings.kafka_topic_prefix,
        )

    interval = 1.0 / rate if rate > 0 else 0.0
    start_time = time.monotonic()
    events_produced = 0
    errors = 0

    logger.info(
        "Starting producer: rate=%d/s, duration=%s, dry_run=%s",
        rate,
        f"{duration}s" if duration > 0 else "infinite",
        dry_run,
    )

    try:
        while True:
            elapsed = time.monotonic() - start_time
            if duration > 0 and elapsed >= duration:
                break

            loop_start = time.monotonic()
            event = generator.generate_event()

            if dry_run:
                click.echo(event.model_dump_json())
                events_produced += 1
            else:
                try:
                    producer.produce_event(event)  # type: ignore[union-attr]
                    events_produced += 1
                except Exception as exc:
                    errors += 1
                    logger.error("Error producing event: %s", exc)

            if rate > 0 and events_produced > 0 and events_produced % (rate * 10) == 0:
                elapsed_now = time.monotonic() - start_time
                throughput = events_produced / elapsed_now if elapsed_now > 0 else 0
                logger.info(
                    "Progress: produced=%d errors=%d throughput=%.1f/s",
                    events_produced,
                    errors,
                    throughput,
                )

            loop_elapsed = time.monotonic() - loop_start
            sleep_time = interval - loop_elapsed
            if sleep_time > 0:
                time.sleep(sleep_time)

    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
    finally:
        if producer is not None:
            remaining = producer.flush()
            if remaining > 0:
                logger.warning("%d messages not delivered.", remaining)

        total_time = time.monotonic() - start_time
        logger.info(
            "Producer stopped: produced=%d errors=%d duration=%.1fs",
            events_produced,
            errors,
            total_time,
        )


if __name__ == "__main__":
    main()
