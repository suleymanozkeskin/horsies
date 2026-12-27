"""Plain domain records for durable_order. No Perennial name."""

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class OrderInput:
    order_id: str
    sku: str
    quantity: int
    shipping_address: str
    amount_cents: int


@dataclass(frozen=True)
class ReserveStockInput:
    order_id: str
    sku: str
    quantity: int


@dataclass(frozen=True)
class StockReservation:
    reservation_id: str


@dataclass(frozen=True)
class ReleaseStockInput:
    reservation_id: str
    reason: str


@dataclass(frozen=True)
class PaymentAck:
    order_id: str
    recorded_at: datetime


@dataclass(frozen=True)
class ShipOrderInput:
    order_id: str
    reservation_id: str
    shipping_address: str


@dataclass(frozen=True)
class ShipmentRecord:
    order_id: str
    tracking_number: str


@dataclass(frozen=True)
class RefundPaymentInput:
    payment_id: str
    amount_cents: int
    reason: str


@dataclass(frozen=True)
class RefundRecord:
    refund_id: str
