"""Perennial declarations and the plain records of acme-billing. Pure values; no app."""

from dataclasses import dataclass
from enum import Enum

import perennial
from perennial import PublishedValue, Queue, RunLimit, Signal, WhenFull
from perennial.sets import NodeOutcome

# Queues (priority 1 is the highest). A definition that names no queue uses the default queue.
PAYMENTS = Queue("payments", priority=1)
WORKFLOWS = Queue("workflows", priority=2)
NOTIFICATIONS = Queue("notifications", priority=3)


class InvoiceStage(Enum):
    """Where an invoice is, for dashboards."""

    AWAITING_FINANCE_APPROVAL = "AWAITING_FINANCE_APPROVAL"
    DENIED = "DENIED"
    CANCELLED = "CANCELLED"
    APPROVAL_EXPIRED = "APPROVAL_EXPIRED"
    CHARGE_NOTICE_SENT = "CHARGE_NOTICE_SENT"
    CHARGING = "CHARGING"
    DECLINED = "DECLINED"
    PAYMENT_UNAVAILABLE = "PAYMENT_UNAVAILABLE"
    PAID = "PAID"
    REFUNDED = "REFUNDED"
    REFUND_REJECTED = "REFUND_REJECTED"


@dataclass(frozen=True)
class ApprovalAck:
    accepted: bool
    recorded_by: str


@dataclass(frozen=True)
class InvoiceInput:
    invoice_id: str
    tenant_id: str
    customer_id: str
    customer_email: str
    amount_cents: int


@dataclass(frozen=True)
class InvoiceReceipt:
    invoice_id: str
    charge_id: str


@dataclass(frozen=True)
class InvoiceEmailInput:
    invoice_id: str
    to_email: str
    subject: str
    body: str


@dataclass(frozen=True)
class ChargeInput:
    invoice_id: str
    customer_id: str
    amount_cents: int


@dataclass(frozen=True)
class ChargeReceipt:
    charge_id: str
    amount_cents: int


@dataclass(frozen=True)
class PaymentPosting:
    tenant_id: str
    invoice_id: str
    charge_id: str
    amount_cents: int


@dataclass(frozen=True)
class LedgerEntry:
    entry_id: str


@dataclass(frozen=True)
class RefundInput:
    charge_id: str
    reason: str


@dataclass(frozen=True)
class RefundReceipt:
    refund_id: str


@dataclass(frozen=True)
class DunningSweepInput:
    lookback_hours: int


@dataclass(frozen=True)
class DunningSummary:
    reminders_sent: int
    reminders_not_confirmed: int  # refused, or the reply was lost; the next sweep tries again


@dataclass(frozen=True)
class ReconcileInput:
    tenant_id: str
    account_ids: tuple[str, ...]


@dataclass(frozen=True)
class LedgerRowInput:
    tenant_id: str
    account_id: str


@dataclass(frozen=True)
class LedgerRowResult:
    account_id: str
    discrepancy_cents: int


@dataclass(frozen=True)
class ReconcileSummary:
    tenant_id: str
    checked: int
    failed: int
    total_discrepancy_cents: int


# At most one open reconciliation per tenant. A second start is refused while one is open.
PER_TENANT_RECONCILE = RunLimit("per_tenant_reconcile", initial_max_open=1, when_full=WhenFull.REFUSE)


# Published values (read with `app.published`).
CHARGE_PROGRESS = PublishedValue("charge_progress_pct", int)
INVOICE_STAGE = PublishedValue("invoice_stage", InvoiceStage)


@perennial.signal("finance_approval", buffer_limit=10, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class FinanceApproval(Signal[ApprovalAck]):
    approved: bool
    reviewer: str
    note: str


# Declared errors: a code and its data are one fact. A subclass of perennial.Error is a frozen dataclass.
# `perennial check` refuses a code that is the name of a built-in code.


class CardDeclined(perennial.Error, code="CARD_DECLINED"):
    decline_code: str


class GatewayTimeout(perennial.Error, code="GATEWAY_TIMEOUT"):
    provider: str


type ChargeError = CardDeclined | GatewayTimeout


class RefundRejected(perennial.Error, code="REFUND_REJECTED"):
    reason: str


class LedgerRejected(perennial.Error, code="LEDGER_REJECTED"):
    reason: str


class LedgerApiUnavailable(perennial.Error, code="LEDGER_API_UNAVAILABLE"):
    account_id: str


# The errors of an invoice run. Each one says what happened to the invoice, not to a step.


class ApprovalDenied(perennial.Error, code="APPROVAL_DENIED"):
    by: str


class ApprovalExpired(perennial.Error, code="APPROVAL_EXPIRED"):
    pass


class PaymentDeclined(perennial.Error, code="PAYMENT_DECLINED"):
    decline_code: str


class PaymentUnavailable(perennial.Error, code="PAYMENT_UNAVAILABLE"):
    provider: str


class PaymentReversed(perennial.Error, code="PAYMENT_REVERSED"):
    """The ledger refused the payment, and the charge went back to the customer."""

    reason: str


class ReversalRejected(perennial.Error, code="REVERSAL_REJECTED"):
    """The ledger refused the payment, and the payment provider refused the refund. A person must act."""

    charge_id: str
    reason: str


type InvoiceError = (
    ApprovalDenied | ApprovalExpired | PaymentDeclined | PaymentUnavailable | PaymentReversed | ReversalRejected
)


@dataclass(frozen=True)
class FinalizeReconcileInput:
    tenant_id: str
    outcomes: tuple[NodeOutcome[LedgerRowResult, LedgerApiUnavailable], ...]
