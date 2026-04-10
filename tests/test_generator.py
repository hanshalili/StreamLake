from __future__ import annotations

import sys
import os
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from producer.generator import RetailEventGenerator
from producer.models import OrderEvent, PaymentEvent, ShipmentEvent, ReturnEvent


class TestRetailEventGenerator:
    def test_generate_order_returns_order_event(self):
        gen = RetailEventGenerator()
        assert isinstance(gen.generate_order(), OrderEvent)

    def test_generate_payment_returns_payment_event(self):
        gen = RetailEventGenerator()
        assert isinstance(gen.generate_payment(), PaymentEvent)

    def test_generate_shipment_returns_shipment_event(self):
        gen = RetailEventGenerator()
        assert isinstance(gen.generate_shipment(), ShipmentEvent)

    def test_generate_return_returns_return_event(self):
        gen = RetailEventGenerator()
        assert isinstance(gen.generate_return(), ReturnEvent)

    def test_generate_event_returns_valid_type(self):
        gen = RetailEventGenerator()
        for _ in range(50):
            event = gen.generate_event()
            assert event.event_type in ["order", "payment", "shipment", "return"]

    def test_generate_batch_correct_size(self):
        gen = RetailEventGenerator()
        assert len(gen.generate_batch(1)) == 1
        assert len(gen.generate_batch(50)) == 50
        assert len(gen.generate_batch(500)) == 500

    def test_generate_batch_zero_raises(self):
        gen = RetailEventGenerator()
        with pytest.raises(ValueError):
            gen.generate_batch(0)

    def test_generate_batch_negative_raises(self):
        gen = RetailEventGenerator()
        with pytest.raises(ValueError):
            gen.generate_batch(-1)

    def test_all_event_types_present_in_large_batch(self):
        gen = RetailEventGenerator()
        batch = gen.generate_batch(1000)
        types = {e.event_type for e in batch}
        assert types == {"order", "payment", "shipment", "return"}

    def test_default_weights_roughly_correct(self):
        gen = RetailEventGenerator()
        batch = gen.generate_batch(2000)
        types = [e.event_type for e in batch]
        order_pct = types.count("order") / len(types)
        payment_pct = types.count("payment") / len(types)
        # Allow ±12% tolerance
        assert 0.28 <= order_pct <= 0.52, f"order pct={order_pct:.2f}"
        assert 0.23 <= payment_pct <= 0.47, f"payment pct={payment_pct:.2f}"

    def test_custom_weights_all_orders(self):
        gen = RetailEventGenerator(
            event_type_weights={"order": 1.0, "payment": 0.0, "shipment": 0.0, "return": 0.0}
        )
        batch = gen.generate_batch(100)
        assert all(e.event_type == "order" for e in batch)

    def test_invalid_weights_not_summing_to_one(self):
        with pytest.raises(ValueError, match="sum to 1.0"):
            RetailEventGenerator(
                event_type_weights={"order": 0.5, "payment": 0.5, "shipment": 0.5, "return": 0.5}
            )

    def test_batch_events_have_unique_ids(self):
        gen = RetailEventGenerator()
        batch = gen.generate_batch(200)
        ids = [e.event_id for e in batch]
        assert len(set(ids)) == 200
