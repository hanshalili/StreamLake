from __future__ import annotations

import sys
import os
import pytest
from pydantic import ValidationError

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from producer.models import (
    OrderEvent,
    PaymentEvent,
    ShipmentEvent,
    ReturnEvent,
    CATEGORIES,
    REGIONS,
    PAYMENT_STATUSES,
    SHIPMENT_STATUSES,
)


class TestOrderEvent:
    def test_valid_order_creation(self, sample_order):
        assert sample_order.event_type == "order"
        assert sample_order.category == "Electronics"
        assert sample_order.quantity == 2
        assert sample_order.unit_price == 299.99
        assert sample_order.discount_percent == 10.0

    def test_order_has_uuid_event_id(self, sample_order):
        assert sample_order.event_id is not None
        assert len(sample_order.event_id) == 36

    def test_order_has_event_time(self, sample_order):
        assert sample_order.event_time is not None
        assert "T" in sample_order.event_time

    def test_order_invalid_category(self):
        with pytest.raises(ValidationError) as exc_info:
            OrderEvent(
                category="InvalidCategory",
                quantity=1,
                unit_price=10.0,
                payment_status="completed",
                shipment_status="shipped",
                region="US-East",
                discount_percent=0.0,
            )
        assert "category" in str(exc_info.value)

    def test_order_quantity_zero_invalid(self):
        with pytest.raises(ValidationError):
            OrderEvent(
                category="Electronics",
                quantity=0,
                unit_price=10.0,
                payment_status="completed",
                shipment_status="shipped",
                region="US-East",
                discount_percent=0.0,
            )

    def test_order_quantity_above_max_invalid(self):
        with pytest.raises(ValidationError):
            OrderEvent(
                category="Electronics",
                quantity=11,
                unit_price=10.0,
                payment_status="completed",
                shipment_status="shipped",
                region="US-East",
                discount_percent=0.0,
            )

    def test_order_invalid_region(self):
        with pytest.raises(ValidationError):
            OrderEvent(
                category="Electronics",
                quantity=1,
                unit_price=10.0,
                payment_status="completed",
                shipment_status="shipped",
                region="Mars",
                discount_percent=0.0,
            )

    def test_order_invalid_payment_status(self):
        with pytest.raises(ValidationError):
            OrderEvent(
                category="Electronics",
                quantity=1,
                unit_price=10.0,
                payment_status="bounced",
                shipment_status="shipped",
                region="US-East",
                discount_percent=0.0,
            )

    def test_order_discount_above_30_invalid(self):
        with pytest.raises(ValidationError):
            OrderEvent(
                category="Electronics",
                quantity=1,
                unit_price=10.0,
                payment_status="completed",
                shipment_status="shipped",
                region="US-East",
                discount_percent=50.0,
            )

    def test_order_coupon_optional(self, sample_order):
        assert sample_order.coupon_code == "COUP-TEST01"
        no_coupon = OrderEvent(
            category="Electronics",
            quantity=1,
            unit_price=10.0,
            payment_status="completed",
            shipment_status="shipped",
            region="US-East",
            discount_percent=0.0,
        )
        assert no_coupon.coupon_code is None

    def test_order_price_rounded_to_2_decimals(self):
        order = OrderEvent(
            category="Electronics",
            quantity=1,
            unit_price=10.123456,
            payment_status="completed",
            shipment_status="shipped",
            region="US-East",
            discount_percent=0.0,
        )
        assert order.unit_price == 10.12

    def test_order_create_random_valid(self):
        for _ in range(20):
            event = OrderEvent.create_random()
            assert event.event_type == "order"
            assert event.category in CATEGORIES
            assert event.region in REGIONS
            assert 1 <= event.quantity <= 10
            assert event.unit_price > 0
            assert 0.0 <= event.discount_percent <= 30.0


class TestPaymentEvent:
    def test_valid_payment_creation(self, sample_payment):
        assert sample_payment.event_type == "payment"
        assert sample_payment.payment_method == "credit_card"
        assert sample_payment.currency == "EUR"

    def test_payment_invalid_method(self):
        with pytest.raises(ValidationError):
            PaymentEvent(
                category="Clothing",
                quantity=1,
                unit_price=50.0,
                payment_status="completed",
                shipment_status="delivered",
                region="EU-West",
                payment_method="bitcoin",
                currency="USD",
            )

    def test_payment_invalid_currency(self):
        with pytest.raises(ValidationError):
            PaymentEvent(
                category="Clothing",
                quantity=1,
                unit_price=50.0,
                payment_status="completed",
                shipment_status="delivered",
                region="EU-West",
                payment_method="credit_card",
                currency="AUD",
            )

    def test_payment_create_random_valid(self):
        for _ in range(20):
            event = PaymentEvent.create_random()
            assert event.event_type == "payment"
            assert event.payment_method in ["credit_card", "debit_card", "paypal", "crypto", "bank_transfer"]
            assert event.currency in ["USD", "EUR", "GBP", "JPY"]


class TestShipmentEvent:
    def test_valid_shipment_creation(self, sample_shipment):
        assert sample_shipment.event_type == "shipment"
        assert sample_shipment.carrier == "FedEx"
        assert sample_shipment.estimated_delivery_date == "2025-12-31"

    def test_shipment_invalid_carrier(self):
        with pytest.raises(ValidationError):
            ShipmentEvent(
                category="Books",
                quantity=1,
                unit_price=15.0,
                payment_status="completed",
                shipment_status="shipped",
                region="US-West",
                carrier="Amazon Logistics",
                estimated_delivery_date="2025-12-31",
            )

    def test_shipment_create_random_valid(self):
        for _ in range(20):
            event = ShipmentEvent.create_random()
            assert event.event_type == "shipment"
            assert event.carrier in ["FedEx", "UPS", "DHL", "USPS"]
            assert event.estimated_delivery_date is not None


class TestReturnEvent:
    def test_valid_return_creation(self, sample_return):
        assert sample_return.event_type == "return"
        assert sample_return.return_reason == "defective"
        assert sample_return.refund_amount == 89.99

    def test_return_invalid_reason(self):
        with pytest.raises(ValidationError):
            ReturnEvent(
                category="Home",
                quantity=1,
                unit_price=90.0,
                payment_status="refunded",
                shipment_status="returned",
                region="APAC",
                return_reason="i_dont_want_it",
                refund_amount=90.0,
            )

    def test_return_negative_refund_invalid(self):
        with pytest.raises(ValidationError):
            ReturnEvent(
                category="Home",
                quantity=1,
                unit_price=90.0,
                payment_status="refunded",
                shipment_status="returned",
                region="APAC",
                return_reason="defective",
                refund_amount=-10.0,
            )

    def test_return_create_random_valid(self):
        for _ in range(20):
            event = ReturnEvent.create_random()
            assert event.event_type == "return"
            assert event.return_reason in ["defective", "wrong_item", "changed_mind", "damaged", "other"]
            assert event.refund_amount >= 0.0
