"""The registry, the worker, and the two app builders: a sender-only app for the HTTP server, and a worker app."""

from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Definitions,
    Err,
    InvalidConfig,
    Ok,
    Retention,
    ScheduleSet,
    Scheduler,
    SharedAsyncProcesses,
    Worker,
    WorkflowPolicy,
)

from billing.schedules import DAILY_RECONCILE, HOURLY_DUNNING_SWEEP
from billing.tasks.payments import (
    charge_card,
    emit_invoice_metrics,
    post_payment,
    refund_charge,
    send_invoice_email,
    sweep_overdue_invoices,
)
from billing.tasks.reconcile import finalize_reconciliation, verify_ledger_row
from billing.workflows.invoice_lifecycle import invoice_lifecycle
from billing.workflows.nightly_reconcile import nightly_reconcile

# One pure registry for `perennial check`, the HTTP app, the worker app and the test runtime. The queues, the run
# limit, the signal and the published values come from the definitions.
DEFINITIONS = Definitions(
    tasks=(
        charge_card,
        refund_charge,
        post_payment,
        send_invoice_email,
        sweep_overdue_invoices,
        emit_invoice_metrics,
        verify_ledger_row,
        finalize_reconciliation,
    ),
    workflows=(invoice_lifecycle, nightly_reconcile),
    # The schedules have a name of their own, so another service on this database keeps its schedules.
    schedules=ScheduleSet("billing", (DAILY_RECONCILE, HOURLY_DUNNING_SWEEP)),
    # The retention default of the app lives with the definitions, so `perennial check` prints it.
    default_retention=Retention.days(14),
)

# Every definition is SHARED and has an `async def` body, so one group of shared async processes serves them all.
WORKER = Worker(
    "billing-default",
    shared_async=SharedAsyncProcesses(
        count=2,
        seats_per_process=32,
        max_drain_time=timedelta(seconds=30),
    ),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
    shutdown_wait_limit=timedelta(seconds=45),
)

# A call of the HTTP app repeats a lost write and retries a passing fault for at most this long, always with the
# same run id. After that: NotSent if no try can have written, MaybeSent if one may have. The default is 5 seconds.
HTTP_CALL_BOUND = timedelta(seconds=3)


def create_api_app(database_url: str) -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The sender-only app of the HTTP server (no worker, no scheduler)."""
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=database_url),
        give_up_after=HTTP_CALL_BOUND,
    )


def create_worker_app(database_url: str) -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The worker app of the background process. Its scheduler fires the schedules of the definitions."""
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=database_url),
        worker=WORKER,
        scheduler=Scheduler(),
    )
