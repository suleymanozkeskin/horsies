"""In-memory fake outside clients and safe import harness for the six frozen v10 programs.

The frozen programs under `api/v10/programs/` declare outside service clients as typed
module attributes without runtime implementations (`mailer: MailerClient`, etc.) and read
`os.environ["DATABASE_URL"]` at `app.py` import time. This helper attaches deterministic
in-memory fakes before importing each program's tasks/workflows/app without modifying any
file under `api/v10/`.
"""

from __future__ import annotations

import importlib
import os
import pathlib
import sys
from dataclasses import dataclass
from enum import Enum
from typing import Protocol

class ReportFormatValue(Protocol):
    """A report format of a frozen program: an enum member that has a text `value`."""

    @property
    def value(self) -> str: ...


V10_PROGRAMS_PY = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v10/programs/python'
)
V10_ACME_SRC = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v10/programs/python/acme_billing/src'
)
V10_ACME_TESTS = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v10/programs/python/acme_billing/tests'
)


def ensure_v10_program_paths(*, database_url: str | None = None) -> None:
    """Add frozen v10 program source trees to `sys.path`, disable bytecode writes, and seed `DATABASE_URL`."""
    sys.dont_write_bytecode = True
    for p in (V10_PROGRAMS_PY, V10_ACME_SRC, V10_ACME_TESTS):
        s = str(p)
        if s not in sys.path:
            sys.path.insert(0, s)
    if database_url is not None:
        os.environ['DATABASE_URL'] = database_url
    elif 'DATABASE_URL' not in os.environ:
        os.environ['DATABASE_URL'] = 'postgresql://postgres@127.0.0.1:55433/postgres'


class FakeQuickStartMailer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, str]] = []

    async def send(self, *, to: str, subject: str, body: str) -> str:
        self.sent.append((to, subject, body))
        return f'msg-{len(self.sent)}-{to}'


class FakeReportStore:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str]] = []

    async def build_report(
        self,
        *,
        report_id: str,
        report_format: ReportFormatValue,
        idempotency_key: str,
    ) -> object:
        # SAFETY: the frozen program package is on sys.path only after ensure_v10_program_paths ran; it has no stubs, and the fake client is called only by that program.
        from keyed_send.clients import ReportBuildOutcome  # type: ignore[import-not-found]

        self.calls.append((report_id, str(report_format), idempotency_key))
        return ReportBuildOutcome(
            download_url=f'https://reports.example.test/{report_id}.{report_format.value}',
            source_unavailable=False,
            source_code='',
        )


class FakeInventoryClient:
    def __init__(self) -> None:
        self.reserved: list[tuple[str, str, int, str]] = []
        self.released: list[tuple[str, str, str]] = []

    async def reserve(
        self,
        *,
        order_id: str,
        sku: str,
        quantity: int,
        idempotency_key: str,
    ) -> object:
        # SAFETY: the frozen program package is on sys.path only after ensure_v10_program_paths ran; it has no stubs, and the fake client is called only by that program.
        from durable_order.clients import ReserveStockOutcome  # type: ignore[import-not-found]

        self.reserved.append((order_id, sku, quantity, idempotency_key))
        return ReserveStockOutcome(
            reservation_id=f'res-{order_id}',
            out_of_stock=False,
            available=quantity + 10,
        )

    async def release(
        self,
        *,
        reservation_id: str,
        reason: str,
        idempotency_key: str,
    ) -> None:
        self.released.append((reservation_id, reason, idempotency_key))


class FakeShippingClient:
    def __init__(self) -> None:
        self.shipments: list[tuple[str, str, str, str]] = []

    async def create_shipment(
        self,
        *,
        order_id: str,
        reservation_id: str,
        address: str,
        idempotency_key: str,
    ) -> object:
        # SAFETY: the frozen program package is on sys.path only after ensure_v10_program_paths ran; it has no stubs, and the fake client is called only by that program.
        from durable_order.clients import ShipOrderOutcome  # type: ignore[import-not-found]

        self.shipments.append((order_id, reservation_id, address, idempotency_key))
        return ShipOrderOutcome(
            tracking_number=f'TRK-{order_id}',
            rejected=False,
            reason='',
        )


class FakePaymentClient:
    def __init__(self) -> None:
        self.refunds: list[tuple[str, int, str, str]] = []

    async def refund(
        self,
        *,
        payment_id: str,
        amount_cents: int,
        reason: str,
        idempotency_key: str,
    ) -> str:
        self.refunds.append((payment_id, amount_cents, reason, idempotency_key))
        return f'ref-{payment_id}'


class FakeFileProcessor:
    def __init__(self, *, corrupt_names: frozenset[str] = frozenset()) -> None:
        self.corrupt_names = corrupt_names
        self.seen: list[str] = []

    async def process(self, *, file_name: str) -> object:
        # SAFETY: the frozen program package is on sys.path only after ensure_v10_program_paths ran; it has no stubs, and the fake client is called only by that program.
        from graph_fanout.clients import FileCheckOutcome  # type: ignore[import-not-found]

        self.seen.append(file_name)
        if file_name in self.corrupt_names or 'corrupt' in file_name:
            return FileCheckOutcome(byte_count=0, corrupt=True, reason='checksum mismatch')
        return FileCheckOutcome(byte_count=100 + len(file_name), corrupt=False, reason='')


class FakeStripeClient:
    def __init__(self) -> None:
        self.charges: list[tuple[str, int, str]] = []
        self.refunds: list[tuple[str, str, str]] = []

    async def charge(self, *, customer_id: str, amount_cents: int, idempotency_key: str) -> object:
        # SAFETY: the frozen program package is on sys.path only after ensure_v10_program_paths ran; it has no stubs, and the fake client is called only by that program.
        from billing.clients import StripeChargeOutcome  # type: ignore[import-not-found]

        self.charges.append((customer_id, amount_cents, idempotency_key))
        return StripeChargeOutcome(
            id=f'ch_{len(self.charges)}_{customer_id}',
            declined=False,
            decline_code='',
            timed_out=False,
        )

    async def refund(self, *, charge_id: str, reason: str, idempotency_key: str) -> object:
        # SAFETY: the frozen program package is on sys.path only after ensure_v10_program_paths ran; it has no stubs, and the fake client is called only by that program.
        from billing.clients import StripeRefundOutcome  # type: ignore[import-not-found]

        self.refunds.append((charge_id, reason, idempotency_key))
        return StripeRefundOutcome(id=f're_{charge_id}', rejected=False, reason='')

    async def list_overdue(self, *, lookback_hours: int) -> list[object]:
        _ = lookback_hours
        return []


class FakeBillingMailer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, str]] = []

    async def send(self, *, to: str, subject: str, body: str) -> None:
        self.sent.append((to, subject, body))


class FakeBillingMetrics:
    def __init__(self) -> None:
        self.recorded: list[tuple[str, str, Enum]] = []

    async def record_invoice_end(self, *, invoice_id: str, tenant_id: str, end: Enum) -> None:
        self.recorded.append((invoice_id, tenant_id, end))


class FakeLedgerClient:
    def __init__(self) -> None:
        self.summaries: list[tuple[str, int, int, int, int]] = []

    async def compare_account(self, tenant_id: str, account_id: str) -> object:
        # SAFETY: the frozen program package is on sys.path only after ensure_v10_program_paths ran; it has no stubs, and the fake client is called only by that program.
        from billing.clients import LedgerCompareOutcome  # type: ignore[import-not-found]

        _ = (tenant_id, account_id)
        if 'down' in account_id:
            return LedgerCompareOutcome(diff_cents=0, api_down=True)
        return LedgerCompareOutcome(diff_cents=25, api_down=False)

    async def save_summary(
        self,
        *,
        tenant_id: str,
        checked: int,
        failed: int,
        total_discrepancy_cents: int,
        fencing_token: int,
    ) -> None:
        self.summaries.append((tenant_id, checked, failed, total_discrepancy_cents, fencing_token))


@dataclass(frozen=True)
class InstalledFakeClients:
    """The client object that each frozen program module holds after the install (a fake or a client set earlier)."""

    quick_start_mailer: object
    keyed_send_report_store: object
    durable_order_inventory: object
    durable_order_shipping: object
    durable_order_payment: object
    graph_fanout_file_processor: object
    billing_stripe: object
    billing_mailer: object
    billing_metrics: object
    billing_ledger: object


def install_all_fake_clients(*, database_url: str | None = None) -> InstalledFakeClients:
    """Attach fake outside clients to every frozen v10 program `clients` module before task imports."""
    ensure_v10_program_paths(database_url=database_url)

    qs_clients = importlib.import_module('quick_start.clients')
    if not hasattr(qs_clients, 'mailer'):
        qs_clients.mailer = FakeQuickStartMailer()

    ks_clients = importlib.import_module('keyed_send.clients')
    if not hasattr(ks_clients, 'report_store'):
        ks_clients.report_store = FakeReportStore()

    do_clients = importlib.import_module('durable_order.clients')
    if not hasattr(do_clients, 'inventory_client'):
        do_clients.inventory_client = FakeInventoryClient()
    if not hasattr(do_clients, 'shipping_client'):
        do_clients.shipping_client = FakeShippingClient()
    if not hasattr(do_clients, 'payment_client'):
        do_clients.payment_client = FakePaymentClient()

    gf_clients = importlib.import_module('graph_fanout.clients')
    if not hasattr(gf_clients, 'file_processor'):
        gf_clients.file_processor = FakeFileProcessor()

    ab_clients = importlib.import_module('billing.clients')
    if not hasattr(ab_clients, 'stripe_client'):
        ab_clients.stripe_client = FakeStripeClient()
    if not hasattr(ab_clients, 'mailer'):
        ab_clients.mailer = FakeBillingMailer()
    if not hasattr(ab_clients, 'metrics'):
        ab_clients.metrics = FakeBillingMetrics()
    if not hasattr(ab_clients, 'ledger_client'):
        ab_clients.ledger_client = FakeLedgerClient()

    return InstalledFakeClients(
        quick_start_mailer=qs_clients.mailer,
        keyed_send_report_store=ks_clients.report_store,
        durable_order_inventory=do_clients.inventory_client,
        durable_order_shipping=do_clients.shipping_client,
        durable_order_payment=do_clients.payment_client,
        graph_fanout_file_processor=gf_clients.file_processor,
        billing_stripe=ab_clients.stripe_client,
        billing_mailer=ab_clients.mailer,
        billing_metrics=ab_clients.metrics,
        billing_ledger=ab_clients.ledger_client,
    )
