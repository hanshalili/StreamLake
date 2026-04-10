from __future__ import annotations

import sys
import os
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from producer.models import OrderEvent, PaymentEvent, ShipmentEvent, ReturnEvent, BaseEvent


@pytest.fixture
def sample_order() -> OrderEvent:
    return OrderEvent(
        category="Electronics",
        quantity=2,
        unit_price=299.99,
        payment_status="completed",
        shipment_status="shipped",
        region="US-East",
        discount_percent=10.0,
        coupon_code="COUP-TEST01",
    )


@pytest.fixture
def sample_payment() -> PaymentEvent:
    return PaymentEvent(
        category="Clothing",
        quantity=1,
        unit_price=49.99,
        payment_status="completed",
        shipment_status="delivered",
        region="EU-West",
        payment_method="credit_card",
        currency="EUR",
    )


@pytest.fixture
def sample_shipment() -> ShipmentEvent:
    return ShipmentEvent(
        category="Books",
        quantity=3,
        unit_price=14.99,
        payment_status="completed",
        shipment_status="shipped",
        region="US-West",
        carrier="FedEx",
        estimated_delivery_date="2025-12-31",
    )


@pytest.fixture
def sample_return() -> ReturnEvent:
    return ReturnEvent(
        category="Home",
        quantity=1,
        unit_price=89.99,
        payment_status="refunded",
        shipment_status="returned",
        region="APAC",
        return_reason="defective",
        refund_amount=89.99,
    )


@pytest.fixture
def all_sample_events(
    sample_order, sample_payment, sample_shipment, sample_return
) -> list[BaseEvent]:
    return [sample_order, sample_payment, sample_shipment, sample_return]
