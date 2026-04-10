from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta
from typing import Optional

from faker import Faker
from pydantic import BaseModel, Field, field_validator

fake = Faker()

CATEGORIES = ["Electronics", "Clothing", "Books", "Home", "Sports", "Beauty"]
REGIONS = ["US-East", "US-West", "EU-West", "EU-Central", "APAC", "LATAM"]
PAYMENT_STATUSES = ["pending", "completed", "failed", "refunded"]
SHIPMENT_STATUSES = ["pending", "processing", "shipped", "delivered", "returned"]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "crypto", "bank_transfer"]
CURRENCIES = ["USD", "EUR", "GBP", "JPY"]
CARRIERS = ["FedEx", "UPS", "DHL", "USPS"]
RETURN_REASONS = ["defective", "wrong_item", "changed_mind", "damaged", "other"]


class BaseEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str
    event_time: str = Field(
        default_factory=lambda: datetime.utcnow().isoformat() + "Z"
    )
    order_id: str = Field(default_factory=lambda: f"ORD-{uuid.uuid4().hex[:8].upper()}")
    customer_id: str = Field(
        default_factory=lambda: f"CUST-{uuid.uuid4().hex[:8].upper()}"
    )
    product_id: str = Field(
        default_factory=lambda: f"PROD-{uuid.uuid4().hex[:8].upper()}"
    )
    category: str
    quantity: int = Field(ge=1, le=10)
    unit_price: float = Field(gt=0)
    payment_status: str
    shipment_status: str
    region: str

    @field_validator("category")
    @classmethod
    def validate_category(cls, v: str) -> str:
        if v not in CATEGORIES:
            raise ValueError(f"category must be one of {CATEGORIES}")
        return v

    @field_validator("region")
    @classmethod
    def validate_region(cls, v: str) -> str:
        if v not in REGIONS:
            raise ValueError(f"region must be one of {REGIONS}")
        return v

    @field_validator("payment_status")
    @classmethod
    def validate_payment_status(cls, v: str) -> str:
        if v not in PAYMENT_STATUSES:
            raise ValueError(f"payment_status must be one of {PAYMENT_STATUSES}")
        return v

    @field_validator("shipment_status")
    @classmethod
    def validate_shipment_status(cls, v: str) -> str:
        if v not in SHIPMENT_STATUSES:
            raise ValueError(f"shipment_status must be one of {SHIPMENT_STATUSES}")
        return v

    @field_validator("unit_price")
    @classmethod
    def round_price(cls, v: float) -> float:
        return round(v, 2)


class OrderEvent(BaseEvent):
    event_type: str = "order"
    discount_percent: float = Field(ge=0.0, le=30.0)
    coupon_code: Optional[str] = None

    @field_validator("discount_percent")
    @classmethod
    def round_discount(cls, v: float) -> float:
        return round(v, 2)

    @classmethod
    def create_random(cls) -> "OrderEvent":
        has_coupon = random.random() < 0.3
        return cls(
            category=random.choice(CATEGORIES),
            quantity=random.randint(1, 10),
            unit_price=round(random.uniform(5.0, 999.99), 2),
            payment_status=random.choice(PAYMENT_STATUSES),
            shipment_status=random.choice(SHIPMENT_STATUSES),
            region=random.choice(REGIONS),
            discount_percent=round(random.uniform(0.0, 30.0), 2),
            coupon_code=fake.bothify(text="COUP-????##") if has_coupon else None,
        )


class PaymentEvent(BaseEvent):
    event_type: str = "payment"
    payment_method: str
    currency: str

    @field_validator("payment_method")
    @classmethod
    def validate_payment_method(cls, v: str) -> str:
        if v not in PAYMENT_METHODS:
            raise ValueError(f"payment_method must be one of {PAYMENT_METHODS}")
        return v

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        if v not in CURRENCIES:
            raise ValueError(f"currency must be one of {CURRENCIES}")
        return v

    @classmethod
    def create_random(cls) -> "PaymentEvent":
        return cls(
            category=random.choice(CATEGORIES),
            quantity=random.randint(1, 10),
            unit_price=round(random.uniform(5.0, 999.99), 2),
            payment_status=random.choice(PAYMENT_STATUSES),
            shipment_status=random.choice(SHIPMENT_STATUSES),
            region=random.choice(REGIONS),
            payment_method=random.choice(PAYMENT_METHODS),
            currency=random.choice(CURRENCIES),
        )


class ShipmentEvent(BaseEvent):
    event_type: str = "shipment"
    carrier: str
    estimated_delivery_date: str

    @field_validator("carrier")
    @classmethod
    def validate_carrier(cls, v: str) -> str:
        if v not in CARRIERS:
            raise ValueError(f"carrier must be one of {CARRIERS}")
        return v

    @classmethod
    def create_random(cls) -> "ShipmentEvent":
        delivery_date = datetime.utcnow() + timedelta(days=random.randint(1, 14))
        return cls(
            category=random.choice(CATEGORIES),
            quantity=random.randint(1, 10),
            unit_price=round(random.uniform(5.0, 999.99), 2),
            payment_status=random.choice(PAYMENT_STATUSES),
            shipment_status=random.choice(SHIPMENT_STATUSES),
            region=random.choice(REGIONS),
            carrier=random.choice(CARRIERS),
            estimated_delivery_date=delivery_date.strftime("%Y-%m-%d"),
        )


class ReturnEvent(BaseEvent):
    event_type: str = "return"
    return_reason: str
    refund_amount: float = Field(ge=0.0)

    @field_validator("return_reason")
    @classmethod
    def validate_return_reason(cls, v: str) -> str:
        if v not in RETURN_REASONS:
            raise ValueError(f"return_reason must be one of {RETURN_REASONS}")
        return v

    @field_validator("refund_amount")
    @classmethod
    def round_refund(cls, v: float) -> float:
        return round(v, 2)

    @classmethod
    def create_random(cls) -> "ReturnEvent":
        quantity = random.randint(1, 10)
        unit_price = round(random.uniform(5.0, 999.99), 2)
        refund = round(quantity * unit_price * random.uniform(0.5, 1.0), 2)
        return cls(
            category=random.choice(CATEGORIES),
            quantity=quantity,
            unit_price=unit_price,
            payment_status=random.choice(PAYMENT_STATUSES),
            shipment_status=random.choice(SHIPMENT_STATUSES),
            region=random.choice(REGIONS),
            return_reason=random.choice(RETURN_REASONS),
            refund_amount=refund,
        )
