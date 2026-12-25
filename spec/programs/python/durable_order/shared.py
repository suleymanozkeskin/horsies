"""Shared horsies declarations for durable_order: queues, signal and declared errors."""

from dataclasses import dataclass

import horsies
from horsies import Queue, Signal

from .domain import PaymentAck

ORDERS = Queue("orders", priority=1)
WORKFLOWS = Queue("order_workflows", priority=2)


@horsies.signal("payment_confirmed", buffer_limit=10, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class PaymentConfirmed(Signal[PaymentAck]):
    payment_id: str


# Errors that tasks declare.


class OutOfStock(horsies.Error, code="OUT_OF_STOCK"):
    sku: str
    available: int


class CarrierRejected(horsies.Error, code="CARRIER_REJECTED"):
    reason: str


# Errors that the order declares. Each one says what happened to the order, not to a step.


class OrderOutOfStock(horsies.Error, code="ORDER_OUT_OF_STOCK"):
    sku: str
    available: int


class PaymentExpired(horsies.Error, code="PAYMENT_EXPIRED"):
    order_id: str


class ShippingFailed(horsies.Error, code="SHIPPING_FAILED"):
    reason: str


# No step-unavailable error. A step that ends with a system failure, a cancel or a deadline is returned
# as its `NotCompleted`, so the run ends as failed with that step as the cause.
type OrderError = OrderOutOfStock | PaymentExpired | ShippingFailed
