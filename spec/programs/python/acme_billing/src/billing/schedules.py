"""Code schedules (registered with the definitions) and a data schedule made at run time."""

from datetime import timedelta
from zoneinfo import ZoneInfo

from perennial import AsyncPerennial, Schedule, SchedulePattern
from perennial.sets import ScheduleCreateOutcome

from billing.shared import DunningSweepInput, ReconcileInput
from billing.tasks.payments import sweep_overdue_invoices
from billing.workflows.nightly_reconcile import nightly_reconcile

UTC = ZoneInfo("UTC")

DAILY_RECONCILE = Schedule(
    "daily_reconcile_platform",
    nightly_reconcile,
    ReconcileInput(tenant_id="platform", account_ids=("acct-us", "acct-eu", "acct-apac")),
    pattern=SchedulePattern.daily(hour=2, minute=0),
    timezone=UTC,
    catch_up=1,
)

HOURLY_DUNNING_SWEEP = Schedule(
    "hourly_dunning_sweep",
    sweep_overdue_invoices,
    DunningSweepInput(lookback_hours=24),
    pattern=SchedulePattern.interval(timedelta(hours=1)),
    timezone=UTC,
    catch_up=2,
)


async def enable_tenant_reconcile(
    app: AsyncPerennial, tenant_id: str, account_ids: tuple[str, ...]
) -> ScheduleCreateOutcome:
    """Creates the nightly reconciliation schedule of one tenant (owned by data). The caller matches the outcome."""
    # The name acts as the key of the call: the same create again gives ScheduleAlreadyCreated, and a name with another
    # definition gives ScheduleNameTaken.
    return await app.schedules.create(
        f"tenant_{tenant_id}_reconcile",
        nightly_reconcile,
        ReconcileInput(tenant_id=tenant_id, account_ids=account_ids),
        pattern=SchedulePattern.daily(hour=3, minute=30),
        timezone=UTC,
        catch_up=1,
        reason=f"enabled nightly reconciliation for tenant {tenant_id}",
    )
