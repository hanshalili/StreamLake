"""Makes up what happens in a shop: an order, its payment, its shipment and sometimes a return."""

import json
import random
import uuid
from datetime import datetime, timedelta

TYPICAL_PRICES = {"Books": 18, "Beauty": 25, "Clothing": 45, "Home": 70, "Electronics": 320}
REGIONS = ["Americas", "Asia Pacific", "Europe", "Middle East and Africa"]
PAYMENT_METHODS = ["bank transfer", "card", "paypal"]
CARRIERS = ["DHL", "FedEx", "UPS"]
RETURN_REASONS = ["changed my mind", "damaged", "wrong item"]

Event = dict[str, str | int | float]


def order_story(start: datetime, rng: random.Random) -> list[Event]:
    """One order and everything that follows from it, earliest first."""
    order_id = _new_id(rng)
    category, typical_price = rng.choice(list(TYPICAL_PRICES.items()))
    quantity = rng.choices([1, 2, 3, 4], weights=[60, 25, 10, 5])[0]
    unit_price = round(typical_price * rng.uniform(0.5, 1.8), 2)
    amount = round(quantity * unit_price, 2)

    def event(event_type: str, seconds_later: float, **details: str | int | float) -> Event:
        moment = start + timedelta(seconds=seconds_later)
        return {
            "event_id": _new_id(rng),
            "event_type": event_type,
            "event_time": moment.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "order_id": order_id,
            **details,
        }

    order = event(
        "order",
        0,
        region=rng.choice(REGIONS),
        category=category,
        quantity=quantity,
        unit_price=unit_price,
    )
    paid = rng.random() > 0.05
    payment = event(
        "payment",
        rng.uniform(1, 8),
        method=rng.choice(PAYMENT_METHODS),
        amount=amount,
        status="completed" if paid else "failed",
    )
    if not paid:
        return [order, payment]

    story = [order, payment, event("shipment", rng.uniform(10, 30), carrier=rng.choice(CARRIERS))]
    if rng.random() < 0.08:
        reason = rng.choice(RETURN_REASONS)
        story.append(event("return", rng.uniform(40, 90), amount=amount, reason=reason))
    return story


def message(event: Event, rng: random.Random) -> str:
    """The event as it is sent. One in a hundred is broken, because real ones sometimes are."""
    text = json.dumps(event)
    if rng.random() >= 0.01:
        return text
    without_time = {name: value for name, value in event.items() if name != "event_time"}
    return rng.choice([text[: len(text) // 2], json.dumps(without_time)])


def _new_id(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))
