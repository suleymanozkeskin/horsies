"""Python typed domain models for the shared realistic benchmark corpus."""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Literal


class Region(enum.StrEnum):
    EU_CENTRAL = 'EU_CENTRAL'
    US_EAST = 'US_EAST'
    AP_NORTHEAST = 'AP_NORTHEAST'


class OrderStatus(enum.StrEnum):
    PENDING = 'PENDING'
    CONFIRMED = 'CONFIRMED'
    SHIPPED = 'SHIPPED'
    DELIVERED = 'DELIVERED'
    CANCELLED = 'CANCELLED'


class Priority(enum.IntEnum):
    LOW = 1
    MEDIUM = 2
    HIGH = 3


class CustomerTier(enum.StrEnum):
    STANDARD = 'STANDARD'
    PLUS = 'PLUS'
    ENTERPRISE = 'ENTERPRISE'


@dataclass(frozen=True, slots=True)
class Address:
    line1: str
    line2: str | None
    city: str
    postal_code: str
    country: str


@dataclass(frozen=True, slots=True)
class Customer:
    customer_id: int
    email: str
    display_name: str
    tier: CustomerTier
    billing_address: Address
    shipping_address: Address | None
    tags: list[str]


@dataclass(frozen=True, slots=True)
class ProductVariant:
    color: str
    size: str | None
    weight_grams: int
    attributes: dict[str, str]


@dataclass(frozen=True, slots=True)
class Product:
    product_id: str
    title: str
    variant: ProductVariant


@dataclass(frozen=True, slots=True)
class TaxLine:
    jurisdiction: str
    rate: Decimal
    amount: Decimal
    inclusive: bool


@dataclass(frozen=True, slots=True)
class LineItem:
    sku: str
    quantity: int
    unit_price: Decimal
    discount_rate: float
    product: Product
    tax_lines: list[TaxLine]


@dataclass(frozen=True, slots=True)
class CardPayment:
    kind: Literal['card']
    brand: str
    last4: str
    auth_code: str


@dataclass(frozen=True, slots=True)
class BankTransferPayment:
    kind: Literal['bank_transfer']
    iban_suffix: str
    reference: str
    settled: bool


@dataclass(frozen=True, slots=True)
class WalletPayment:
    kind: Literal['wallet']
    provider: str
    account_hint: str


type Payment = CardPayment | BankTransferPayment | WalletPayment


@dataclass(frozen=True, slots=True)
class Order:
    order_id: int
    external_ref: uuid.UUID
    status: OrderStatus
    priority: Priority
    created_at: datetime
    updated_at: datetime | None
    delivery_date: date | None
    sla_window: timedelta
    customer: Customer
    line_items: list[LineItem]
    payment: Payment
    attachment: bytes | None
    metadata: dict[str, str]
    notes: str | None


@dataclass(frozen=True, slots=True)
class OrderBatch:
    batch_id: uuid.UUID
    generated_at: datetime
    region: Region
    orders: list[Order]


@dataclass(frozen=True, slots=True)
class Section:
    id: uuid.UUID
    heading: str
    body: str
    updated_at: datetime | None
    labels: list[str]
    meta: dict[str, str]
    children: list[Section]


@dataclass(frozen=True, slots=True)
class Document:
    doc_id: uuid.UUID
    title: str
    created_at: datetime
    root: Section


@dataclass(frozen=True, slots=True)
class OrderPlacedEvent:
    kind: Literal['order_placed']
    event_id: uuid.UUID
    at: datetime
    order_id: int
    total: Decimal
    currency: str


@dataclass(frozen=True, slots=True)
class PaymentSettledEvent:
    kind: Literal['payment_settled']
    event_id: uuid.UUID
    at: datetime
    payment_ref: str
    amount: Decimal
    fee: Decimal
    provider: str


@dataclass(frozen=True, slots=True)
class ShipmentUpdatedEvent:
    kind: Literal['shipment_updated']
    event_id: uuid.UUID
    at: datetime
    tracking: str
    carrier: str
    city: str
    delivered: bool


@dataclass(frozen=True, slots=True)
class RefundIssuedEvent:
    kind: Literal['refund_issued']
    event_id: uuid.UUID
    at: datetime
    order_id: int
    refund_amount: Decimal
    reason: str
    metadata: dict[str, str]


type DomainEvent = OrderPlacedEvent | PaymentSettledEvent | ShipmentUpdatedEvent | RefundIssuedEvent


@dataclass(frozen=True, slots=True)
class EventBatch:
    batch_seq: int
    events: list[DomainEvent]


@dataclass(frozen=True, slots=True)
class FlatRecord:
    id: int
    name: str
    score: float
    active: bool
