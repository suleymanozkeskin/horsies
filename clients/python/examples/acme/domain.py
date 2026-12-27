# clients/python/examples/acme/domain.py
"""Acme Clothing's domain vocabulary: declared errors, entities, and payloads.

Entities mirror rows in the `acme_*` tables. Payload models are what tasks
return inside `Ok(...)`. A later graph node reads them as the outcome of the
node before it.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Literal

from pydantic import BaseModel

from perennial import Error

# --- Declared errors ----------------------------------------------------
# One class for each failure that a caller, a retry policy or a workflow node
# branches on. The `code` is stored with the run: do not rename it.


class CardDeclined(Error, code='CARD_DECLINED'):
    """The issuer declined the card. A second attempt declines again."""

    order_id: str
    amount_cents: int
    attempt: int


class PspUnavailable(Error, code='PSP_UNAVAILABLE'):
    """The payment provider did not answer. A retry can succeed."""

    order_id: str
    attempt: int


class PaymentAlreadyCaptured(Error, code='PAYMENT_ALREADY_CAPTURED'):
    """The order has a capture under another authorization."""

    order_id: str


class InsufficientStock(Error, code='INSUFFICIENT_STOCK'):
    """The stock row has fewer units than the order line needs."""

    order_id: str
    sku: str
    requested: int
    available: int


class UnknownSku(Error, code='UNKNOWN_SKU'):
    """The catalog has no such SKU."""

    sku: str


class OrderClosed(Error, code='ORDER_CLOSED'):
    """The order failed or passed the reservation step before this line."""

    order_id: str


class OrderNotFound(Error, code='ORDER_NOT_FOUND'):
    """The store has no order (with lines or with a capture) under this id."""

    order_id: str


class ShipmentNotFound(Error, code='SHIPMENT_NOT_FOUND'):
    """The order has no shipment row."""

    order_id: str


class ReturnNotFound(Error, code='RETURN_NOT_FOUND'):
    """The store has no return under this id."""

    return_id: str


class DamagedItem(Error, code='DAMAGED_ITEM'):
    """The inspection found damage. A person decides what happens to the item."""

    return_id: str
    sku: str
    quantity: int


class ReturnKeptOpen(Error, code='RETURN_KEPT_OPEN'):
    """A person decided to keep the return of a damaged item open."""

    return_id: str


class ReturnDecisionExpired(Error, code='RETURN_DECISION_EXPIRED'):
    """No person decided about the damaged item in time. The return stays open."""

    return_id: str


class RefundRefused(Error, code='REFUND_REFUSED'):
    """A person refused the refund. No money moved."""

    order_id: str


class RefundDecisionExpired(Error, code='REFUND_DECISION_EXPIRED'):
    """No person decided about the refund in time. No money moved."""

    order_id: str


class CourierUnavailable(Error, code='COURIER_UNAVAILABLE'):
    """The courier refused the booking. A retry can succeed."""

    order_id: str
    courier: str
    attempt: int


class SupplierTimeout(Error, code='SUPPLIER_TIMEOUT'):
    """The supplier feed did not answer in its pull window."""

    supplier: str


class QuorumNotMet(Error, code='QUORUM_NOT_MET'):
    """Too few supplier feeds completed."""

    missing: list[str]


class CdnRejected(Error, code='CDN_REJECTED'):
    """The CDN refused the price bundle."""

    campaign_id: str


class OriginRejected(Error, code='ORIGIN_REJECTED'):
    """The origin refused the price bundle."""

    campaign_id: str


class SearchIndexStale(Error, code='SEARCH_INDEX_STALE'):
    """The search index did not finish its rebuild."""

    campaign_id: str


class DataCorruption(Error, code='DATA_CORRUPTION'):
    """A stored order line has a size code that no size has."""

    order_id: str
    size_code: str


class LoyaltyEngineBug(Error, code='LOYALTY_ENGINE_BUG'):
    """The tier table of the loyalty engine has a row that is not a tier."""

    customer_id: str
    tier: str


class StoreUnavailable(Error, code='STORE_UNAVAILABLE'):
    """A database operation of the Acme tables failed."""

    operation: str
    detail: str


class DependencyNotCompleted(Error, code='DEPENDENCY_NOT_COMPLETED'):
    """The node that this node reads ended with no value."""

    node: str


# --- Error unions -------------------------------------------------------
# Plain assignments: a task return type and a `NodeOutcome` field read them.

ReserveError = OrderClosed | UnknownSku | InsufficientStock | StoreUnavailable
AuthorizeError = CardDeclined | PspUnavailable | OrderNotFound | StoreUnavailable
CaptureError = (
    AuthorizeError | PaymentAlreadyCaptured | DependencyNotCompleted
)
BookingError = CourierUnavailable | ShipmentNotFound | StoreUnavailable
LabelError = BookingError | DependencyNotCompleted
InspectionError = DamagedItem | ReturnNotFound | StoreUnavailable
SupplierError = SupplierTimeout | StoreUnavailable
ReturnsReviewError = (
    ReturnKeptOpen | ReturnDecisionExpired | ReturnNotFound | StoreUnavailable
)
FraudReviewError = (
    RefundRefused | RefundDecisionExpired | OrderNotFound | StoreUnavailable
)

# --- Value sets ---------------------------------------------------------


class SettleAction(Enum):
    """What to do with a returned item."""

    RESTOCK = 'restock'
    WRITE_OFF = 'write_off'


OrderStatus = Literal[
    'placed',
    'validated',
    'reserved',
    'authorized',
    'packed',
    'shipped',
    'captured',
    'failed',
]

PaymentKind = Literal['authorization', 'capture', 'refund']

ReturnStatus = Literal['received', 'inspected', 'restocked', 'written_off']

ItemCondition = Literal['resellable', 'damaged']


# --- Entities -----------------------------------------------------------


class Product(BaseModel):
    """A catalog item."""

    sku: str
    name: str
    category: str
    price_cents: int


class StockLevel(BaseModel):
    """On-hand and reserved units for one SKU."""

    sku: str
    on_hand: int
    reserved: int

    @property
    def available(self) -> int:
        return self.on_hand - self.reserved


class CatalogEntry(BaseModel):
    """A product joined to its stock level: what the order builder shops from."""

    product: Product
    stock: StockLevel


class OrderLine(BaseModel):
    """One line of an order. `size_code` drives the promotions size table."""

    line_no: int
    sku: str
    size_code: str
    quantity: int
    unit_price_cents: int

    @property
    def line_total_cents(self) -> int:
        return self.quantity * self.unit_price_cents


class Order(BaseModel):
    """A placed order with its lines. Written before fulfillment starts."""

    order_id: str
    customer_id: str
    status: OrderStatus
    total_cents: int
    lines: list[OrderLine]
    created_at: datetime


class PaymentIntent(BaseModel):
    """One row of the payment ledger: an authorization, capture, or refund."""

    payment_id: str
    order_id: str
    kind: PaymentKind
    amount_cents: int
    psp_reference: str
    created_at: datetime


class Shipment(BaseModel):
    """The shipment the child workflow books, labels, and seeds tracking for."""

    shipment_id: str
    order_id: str
    courier: str
    express: bool
    attempts: int
    booking_reference: str | None
    label_url: str | None
    tracking_code: str | None


# --- Task payloads ------------------------------------------------------


class OrderValidation(BaseModel):
    """What `validate_order` confirmed against the stored order."""

    order_id: str
    line_count: int
    total_cents: int


class StockReservation(BaseModel):
    """One reserved order line. `replayed` marks an idempotent re-run."""

    order_id: str
    sku: str
    quantity: int
    available_after: int
    replayed: bool


class StockRelease(BaseModel):
    """Units handed back to available stock."""

    sku: str
    quantity: int
    available_after: int


class StocktakeSummary(BaseModel):
    """What the nightly stocktake changed."""

    skus_topped_up: int
    reservations_cleared: int
    target_units: int


class WarehouseAllocation(BaseModel):
    """Which warehouse will pick the order."""

    order_id: str
    warehouse_code: str
    distance_km: int


class PaymentAuthorization(BaseModel):
    """A hold on the customer's card. Consumed by `capture_payment`."""

    order_id: str
    authorization_id: str
    amount_cents: int
    psp_reference: str
    attempt: int
    replayed: bool


class PaymentCapture(BaseModel):
    """Settled funds: the output of the order graph."""

    order_id: str
    capture_id: str
    authorization_id: str
    amount_cents: int
    replayed: bool


class PaymentRefund(BaseModel):
    """Money returned for an accepted return."""

    order_id: str
    refund_id: str
    amount_cents: int


class PickPack(BaseModel):
    """Warehouse work, with the workflow run and step that made the task run."""

    order_id: str
    station: str
    units_picked: int
    workflow_id: str | None
    task_index: int | None


class Invoice(BaseModel):
    """A rendered invoice."""

    order_id: str
    invoice_number: str
    total_cents: int
    render_ms: int


class CourierBooking(BaseModel):
    """A carrier slot. `attempt` shows how many tries the flake cost."""

    order_id: str
    courier: str
    express: bool
    booking_reference: str
    attempt: int
    replayed: bool


class ShippingLabel(BaseModel):
    """A printed label."""

    order_id: str
    label_url: str
    label_format: str


class TrackingSeed(BaseModel):
    """The tracking code handed to the customer: the output of the child graph."""

    order_id: str
    courier: str
    tracking_code: str
    tracking_url: str


class EmailReceipt(BaseModel):
    """A sent email. `template` distinguishes the confirmation from the apology."""

    order_id: str
    template: str
    recipient: str


class PromotionOutcome(BaseModel):
    """Discounts applied to an order."""

    order_id: str
    discount_cents: int
    applied_codes: list[str]


class LoyaltyPoints(BaseModel):
    """Points earned by a customer for one order."""

    customer_id: str
    order_id: str
    points: int
    tier: str


class SupplierFeed(BaseModel):
    """One supplier feed pull."""

    supplier: str
    sku_count: int
    changed_count: int


class StockUpdate(BaseModel):
    """Result of applying a feed's stock deltas."""

    supplier: str
    applied: int
    skipped: int


class ReturnCase(BaseModel):
    """A customer return working its way through inspection."""

    return_id: str
    order_id: str
    sku: str
    quantity: int
    status: ReturnStatus
    condition: ItemCondition | None
    created_at: datetime


class ReturnReceipt(BaseModel):
    """A return booked into the returns desk."""

    return_id: str
    order_id: str
    sku: str
    quantity: int


class Inspection(BaseModel):
    """What the inspector found. A damaged item is an error instead."""

    return_id: str
    sku: str
    condition: ItemCondition
    notes: str


class RestockDecision(BaseModel):
    """Where the returned item went."""

    return_id: str
    sku: str
    quantity: int
    outcome: Literal['restocked', 'written_off']
    available_after: int | None


class RestockPlan(BaseModel):
    """What the stock update did with the supplier feeds that completed."""

    suppliers_reporting: list[str]
    suppliers_missing: list[str]
    skus_adjusted: int
    units_added: int


class SalesRollup(BaseModel):
    """Daily sales aggregate."""

    orders_counted: int
    gross_cents: int
    captured_cents: int


class AbandonedCartSweep(BaseModel):
    """Orders that never reached a capture."""

    swept: int
    oldest_order_id: str | None


class RegionalRollup(BaseModel):
    """Sales aggregate for one region."""

    region: str
    orders_counted: int
    gross_cents: int


class RetentionAudit(BaseModel):
    """What a retention policy would prune. Reports only, never deletes."""

    older_than_days: int
    orders_examined: int
    rows_prunable: int


class CatalogChunk(BaseModel):
    """One chunk of a long catalog import."""

    chunk_index: int
    rows: int
    checksum: str


class PricePush(BaseModel):
    """A price published to one edge."""

    sku: str
    price_cents: int
    target: str


class CacheWarm(BaseModel):
    """A warmed cache edge."""

    target: str
    keys_warmed: int


class SearchPrewarm(BaseModel):
    """A prewarmed search index."""

    documents: int
    index_name: str


class PriceUpdate(BaseModel):
    """A flash-sale price change."""

    sku: str
    was_cents: int
    now_cents: int


class ReconciliationReport(BaseModel):
    """Authorizations checked against captures."""

    authorizations: int
    captures: int
    unmatched: int


class ExportManifest(BaseModel):
    """A data export. The chaos scenario kills this one mid-flight."""

    export_id: str
    rows: int


class ShippingNotice(BaseModel):
    """An SMS telling the customer their order shipped."""

    order_id: str
    recipient: str
    tracking_code: str


class MarketingBlast(BaseModel):
    """One segment of a marketing send."""

    segment: str
    recipients: int
