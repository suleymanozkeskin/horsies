"""Outside services of acme-billing. Declared, not built here. No Perennial name."""

from dataclasses import dataclass
from enum import Enum
from typing import Protocol


@dataclass(frozen=True)
class StripeChargeOutcome:
    id: str
    declined: bool
    decline_code: str
    timed_out: bool


@dataclass(frozen=True)
class StripeRefundOutcome:
    id: str
    rejected: bool
    reason: str


@dataclass(frozen=True)
class OverdueInvoice:
    id: str
    customer_email: str
    amount_cents: int


@dataclass(frozen=True)
class LedgerPostOutcome:
    entry_id: str
    rejected: bool
    reason: str


@dataclass(frozen=True)
class LedgerCompareOutcome:
    diff_cents: int
    api_down: bool


class InvoiceEnd(Enum):
    """How an invoice run ended, as the metrics system records it."""

    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    DEADLINE_PASSED = "DEADLINE_PASSED"


class StripeClient(Protocol):
    async def charge(self, *, customer_id: str, amount_cents: int, idempotency_key: str) -> StripeChargeOutcome: ...
    async def refund(self, *, charge_id: str, reason: str, idempotency_key: str) -> StripeRefundOutcome: ...
    async def list_overdue(self, *, lookback_hours: int) -> list[OverdueInvoice]: ...


class MailerClient(Protocol):
    async def send(self, *, to: str, subject: str, body: str) -> None: ...


class MetricsClient(Protocol):
    async def record_invoice_end(self, *, invoice_id: str, tenant_id: str, end: InvoiceEnd) -> None: ...


class LedgerClient(Protocol):
    async def post_payment(
        self,
        *,
        tenant_id: str,
        invoice_id: str,
        charge_id: str,
        amount_cents: int,
        idempotency_key: str,
    ) -> LedgerPostOutcome: ...

    async def compare_account(self, tenant_id: str, account_id: str) -> LedgerCompareOutcome: ...

    async def save_summary(
        self,
        *,
        tenant_id: str,
        checked: int,
        failed: int,
        total_discrepancy_cents: int,
        fencing_token: int,
    ) -> None:
        """Saves the summary only when `fencing_token` is above the token stored for the tenant (the store compares
        tokens: `WHERE last_fencing_token < $token`), so an older attempt never overwrites a newer summary."""
        ...


stripe_client: StripeClient
mailer: MailerClient
metrics: MetricsClient
ledger_client: LedgerClient
