from __future__ import annotations

import random
from typing import List

from producer.models import (
    BaseEvent,
    OrderEvent,
    PaymentEvent,
    ReturnEvent,
    ShipmentEvent,
)


class RetailEventGenerator:
    """Generates synthetic retail events with configurable type weights."""

    def __init__(
        self,
        event_type_weights: dict[str, float] | None = None,
    ) -> None:
        if event_type_weights is None:
            self.event_type_weights = {
                "order": 0.40,
                "payment": 0.35,
                "shipment": 0.15,
                "return": 0.10,
            }
        else:
            self.event_type_weights = event_type_weights

        total = sum(self.event_type_weights.values())
        if abs(total - 1.0) > 1e-6:
            raise ValueError(
                f"event_type_weights must sum to 1.0, got {total}"
            )

        self._types = list(self.event_type_weights.keys())
        self._weights = [self.event_type_weights[t] for t in self._types]

    def _pick_type(self) -> str:
        return random.choices(self._types, weights=self._weights, k=1)[0]

    def generate_order(self) -> OrderEvent:
        return OrderEvent.create_random()

    def generate_payment(self) -> PaymentEvent:
        return PaymentEvent.create_random()

    def generate_shipment(self) -> ShipmentEvent:
        return ShipmentEvent.create_random()

    def generate_return(self) -> ReturnEvent:
        return ReturnEvent.create_random()

    def generate_event(self) -> BaseEvent:
        event_type = self._pick_type()
        if event_type == "order":
            return self.generate_order()
        elif event_type == "payment":
            return self.generate_payment()
        elif event_type == "shipment":
            return self.generate_shipment()
        else:
            return self.generate_return()

    def generate_batch(self, n: int) -> List[BaseEvent]:
        if n <= 0:
            raise ValueError("n must be a positive integer")
        return [self.generate_event() for _ in range(n)]
