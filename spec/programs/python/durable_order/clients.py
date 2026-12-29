"""Outside inventory, shipping and payment clients for durable_order. Declared, not implemented. No Perennial name."""

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class ReserveStockOutcome:
    reservation_id: str
    out_of_stock: bool
    available: int


@dataclass(frozen=True)
class ShipOrderOutcome:
    tracking_number: str
    rejected: bool
    reason: str


class InventoryClient(Protocol):
    async def reserve(
        self,
        *,
        order_id: str,
        sku: str,
        quantity: int,
        idempotency_key: str,
    ) -> ReserveStockOutcome: ...

    async def release(
        self,
        *,
        reservation_id: str,
        reason: str,
        idempotency_key: str,
    ) -> None: ...


class ShippingClient(Protocol):
    async def create_shipment(
        self,
        *,
        order_id: str,
        reservation_id: str,
        address: str,
        idempotency_key: str,
    ) -> ShipOrderOutcome: ...


class PaymentClient(Protocol):
    async def refund(
        self,
        *,
        payment_id: str,
        amount_cents: int,
        reason: str,
        idempotency_key: str,
    ) -> str: ...


inventory_client: InventoryClient
shipping_client: ShippingClient
payment_client: PaymentClient
