# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-02: tenant onboarding three levels deep.

Durable `onboard_tenant` validates the tenant (an inline step), creates the tenant row (a database step: the row is
written in the step transaction), runs the child graph `provision`, publishes the phase `provisioned`, sleeps 2 s and
notifies the owner. Graph `provision` allocates a DNS name (task `dns`) and runs one child durable function
`configure_service` for each service (node `svc_<name>`, started after `dns`), then runs the smoke test over the
service nodes. `configure_service` starts the steps `create_schema` and `seed_data` (both at the gate `svc`, retried on
the process-loss codes), waits for both, and runs the child graph `migrate` (`migrate_up`, then `verify`).

`program(mode)` builds the definitions on one seat mode (a `def` durable body on a thread seat); `app_<mode>` is the
worker app (locator `tests.e2e.scenarios.programs.onboarding:app_<mode>`). Each step names its task at its own call
site: a version registers its step definitions by a scan of the body.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Protocol, cast

import perennial

import perennial.sets
from tests.e2e.scenarios.helpers_e import (
    GATED_TIMEOUT,
    database_step_worker,
    effect_core,
    sync_task,
)
from tests.e2e.scenarios.programs.common import LOSS_CODES, RETRY_DELAY, Mode, worker_app

SERVICE_GATE: Final = 'svc'
"""The gate that the bodies of create_schema and seed_data wait at."""
MIGRATE_GATE: Final = 'migrate'
"""The gate that the bodies of migrate_up and verify wait at."""
NOTIFY_SLEEP: Final = timedelta(seconds=2)
"""The sleep of the root between the provision and the notification."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
INLINE_TIMEOUT: Final = timedelta(seconds=30)
"""The timeout of an inline step: below the 60 s wake-up time limit (a configuration rule), far above its work."""
DB_STEP_TIMEOUT: Final = timedelta(seconds=45)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 4
TENANT_ROWS_SCHEMA: Final = 'CREATE TABLE IF NOT EXISTS e2e_tenant_rows (tenant text PRIMARY KEY)'
INSERT_TENANT_ROW: Final = 'INSERT INTO e2e_tenant_rows (tenant) VALUES ($1)'
PHASE_PROVISIONED: Final = 'provisioned'


@dataclass(frozen=True)
class Tenant:
    tenant_id: str
    services: tuple[str, ...]


@dataclass(frozen=True)
class Onboarded:
    tenant_id: str
    services: tuple[str, ...]


@dataclass(frozen=True)
class TenantRef:
    tenant_id: str


@dataclass(frozen=True)
class Validated:
    tenant_id: str


@dataclass(frozen=True)
class RowCreated:
    tenant_id: str


@dataclass(frozen=True)
class Notified:
    tenant_id: str


@dataclass(frozen=True)
class DnsRecord:
    tenant_id: str
    host: str


@dataclass(frozen=True)
class ProvisionIn:
    tenant_id: str
    services: tuple[str, ...]


@dataclass(frozen=True)
class ServiceIn:
    tenant_id: str
    name: str
    dns: DnsRecord


@dataclass(frozen=True)
class ServiceStep:
    """The input of create_schema and seed_data: the service and the host that its DNS record gave."""

    tenant_id: str
    name: str
    host: str


@dataclass(frozen=True)
class StepDone:
    tenant_id: str
    name: str


@dataclass(frozen=True)
class ServiceReady:
    tenant_id: str
    name: str
    host: str


@dataclass(frozen=True)
class MigrateIn:
    tenant_id: str
    name: str


@dataclass(frozen=True)
class MigrateDone:
    tenant_id: str
    name: str


@dataclass(frozen=True)
class Migrated:
    tenant_id: str
    name: str


@dataclass(frozen=True)
class SmokeIn:
    tenant_id: str
    ready: tuple[ServiceReady, ...]


@dataclass(frozen=True)
class Smoked:
    tenant_id: str
    services: tuple[str, ...]


PHASE: Final = perennial.PublishedValue('cmp02_phase', str)


def host_of(tenant_id: str) -> str:
    return f'{tenant_id}.tenants.example'


class _OfService(Protocol):
    """An input or a result of a step of one service of one tenant."""

    @property
    def tenant_id(self) -> str: ...

    @property
    def name(self) -> str: ...


def service_key(value: _OfService) -> str:
    """The business key of a step of one service of one tenant."""
    return f'{value.tenant_id}:{value.name}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    onboard_tenant: perennial.DurableFunction[Tenant, Onboarded, Any]
    provision: perennial.Graph[ProvisionIn, Smoked]
    configure_service: perennial.DurableFunction[ServiceIn, ServiceReady, Any]
    migrate: perennial.Graph[MigrateIn, Migrated]
    validate_tenant: Any
    allocate_dns: Any
    create_schema: Any
    seed_data: Any
    migrate_up: Any
    verify: Any
    smoke_test: Any
    notify_owner: Any


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    loss_retry = perennial.Retry.fixed(max_attempts=3, delay=RETRY_DELAY, on=LOSS_CODES)

    validate_tenant = sync_task(
        'cmp02_validate_tenant', mode,
        effect_core('validate', lambda v: v.tenant_id, lambda v: Validated(tenant_id=v.tenant_id)),
        input_type=TenantRef, ok_type=Validated, timeout=INLINE_TIMEOUT, shared=True,
    )
    allocate_dns = sync_task(
        'cmp02_allocate_dns', mode,
        effect_core('dns', lambda v: v.tenant_id, lambda v: DnsRecord(tenant_id=v.tenant_id, host=host_of(v.tenant_id))),
        input_type=TenantRef, ok_type=DnsRecord,
    )
    create_schema = sync_task(
        'cmp02_create_schema', mode,
        effect_core('schema', service_key, lambda v: StepDone(tenant_id=v.tenant_id, name=v.name), gate=SERVICE_GATE),
        input_type=ServiceStep, ok_type=StepDone, retry=loss_retry, timeout=GATED_TIMEOUT,
    )
    seed_data = sync_task(
        'cmp02_seed_data', mode,
        effect_core('seed', service_key, lambda v: StepDone(tenant_id=v.tenant_id, name=v.name), gate=SERVICE_GATE),
        input_type=ServiceStep, ok_type=StepDone, retry=loss_retry, timeout=GATED_TIMEOUT,
    )
    migrate_up = sync_task(
        'cmp02_migrate_up', mode,
        effect_core('migrate_up', service_key, lambda v: MigrateDone(tenant_id=v.tenant_id, name=v.name), gate=MIGRATE_GATE),
        input_type=MigrateIn, ok_type=MigrateDone,
    )
    verify = sync_task(
        'cmp02_verify', mode,
        effect_core('verify', service_key, lambda v: Migrated(tenant_id=v.tenant_id, name=v.name), gate=MIGRATE_GATE),
        input_type=MigrateIn, ok_type=Migrated,
    )
    smoke_test = sync_task(
        'cmp02_smoke_test', mode,
        effect_core(
            'smoke', lambda v: v.tenant_id,
            lambda v: Smoked(tenant_id=v.tenant_id, services=tuple(r.name for r in v.ready)),
        ),
        input_type=SmokeIn, ok_type=Smoked,
    )
    notify_owner = sync_task(
        'cmp02_notify_owner', mode,
        effect_core('notify', lambda v: v.tenant_id, lambda v: Notified(tenant_id=v.tenant_id)),
        input_type=TenantRef, ok_type=Notified,
    )

    if mode.blocking:

        @perennial.database_step_task('cmp02_create_tenant_row', timeout=DB_STEP_TIMEOUT)
        def create_tenant_row(tx: perennial.CallerTransaction, value: TenantRef) -> perennial.DatabaseStepResult[RowCreated]:
            tx.connection.execute(INSERT_TENANT_ROW, (value.tenant_id,))
            return perennial.Ok(RowCreated(tenant_id=value.tenant_id))

    else:

        @perennial.database_step_task('cmp02_create_tenant_row', timeout=DB_STEP_TIMEOUT)
        async def create_tenant_row(tx: perennial.AsyncCallerTransaction, value: TenantRef) -> perennial.DatabaseStepResult[RowCreated]:
            await tx.connection.execute(INSERT_TENANT_ROW, (value.tenant_id,))
            return perennial.Ok(RowCreated(tenant_id=value.tenant_id))

    @perennial.graph(
        'cmp02_migrate', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(MigrateIn(tenant_id='check', name='db'),),
    )
    def migrate(g: perennial.GraphBuilder, value: MigrateIn) -> perennial.GraphEnd[Migrated]:
        up = g.task('migrate_up', migrate_up, value)
        check = g.task('verify', verify, value, waits_for=perennial.AllOf(up))
        return g.end(output=check, completes_when=perennial.AllOf(check))

    if mode.blocking:

        @perennial.durable_function('cmp02_configure_service', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def configure_service(ctx: perennial.WorkflowContext, value: ServiceIn) -> perennial.WorkflowResult[ServiceReady]:
            step = ServiceStep(tenant_id=value.tenant_id, name=value.name, host=value.dns.host)
            schema = ctx.start_step(create_schema, step)
            seed = ctx.start_step(seed_data, step)
            # SAFETY: `wait_all` on pending steps returns the tuple of their outcomes
            outcomes = cast('tuple[perennial.sets.StepOutcome[object, object], ...]', ctx.wait_all(schema, seed))
            for outcome in outcomes:
                if isinstance(outcome, perennial.NotCompleted):
                    return outcome
            match ctx.run_child(migrate, MigrateIn(tenant_id=value.tenant_id, name=value.name)):
                case perennial.Completed():
                    return perennial.Ok(ServiceReady(tenant_id=value.tenant_id, name=value.name, host=value.dns.host))
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.durable_function('cmp02_configure_service', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def configure_service(
            ctx: perennial.AsyncWorkflowContext, value: ServiceIn
        ) -> perennial.WorkflowResult[ServiceReady]:
            step = ServiceStep(tenant_id=value.tenant_id, name=value.name, host=value.dns.host)
            schema = await ctx.start_step(create_schema, step)
            seed = await ctx.start_step(seed_data, step)
            for outcome in await ctx.wait_all(schema, seed):
                if isinstance(outcome, perennial.NotCompleted):
                    return outcome
            match await ctx.run_child(migrate, MigrateIn(tenant_id=value.tenant_id, name=value.name)):
                case perennial.Completed():
                    return perennial.Ok(ServiceReady(tenant_id=value.tenant_id, name=value.name, host=value.dns.host))
                case perennial.NotCompleted() as failure:
                    return failure

    @perennial.graph(
        'cmp02_provision', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(ProvisionIn(tenant_id='check', services=('db', 'cache')),),
    )
    def provision(g: perennial.GraphBuilder, value: ProvisionIn) -> perennial.GraphEnd[Smoked]:
        dns = g.task('dns', allocate_dns, TenantRef(tenant_id=value.tenant_id))
        services = [
            g.child(
                f'svc_{name}', configure_service,
                ServiceIn(tenant_id=value.tenant_id, name=name, dns=dns.value()),
                waits_for=perennial.AllOf(dns),
            )
            for name in value.services
        ]
        smoke = g.task(
            'smoke', smoke_test,
            SmokeIn(tenant_id=value.tenant_id, ready=perennial.values_of(services)),  # pyright: ignore[reportArgumentType]  # SAFETY: the placeholder of `values_of`, `outcomes_of` or `outcome()` stands for the values that the core binds before the task runs; the input record declares the type of those values, which the checker cannot relate to the placeholder
            waits_for=perennial.AllOf(*services),
        )
        return g.end(output=smoke, completes_when=perennial.AllOf(smoke))

    if mode.blocking:

        @perennial.durable_function(
            'cmp02_onboard_tenant', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), published=(PHASE,)
        )
        def onboard_tenant(ctx: perennial.WorkflowContext, value: Tenant) -> perennial.WorkflowResult[Onboarded]:
            tenant = TenantRef(tenant_id=value.tenant_id)
            match ctx.run_inline_step(validate_tenant, tenant):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match ctx.run_database_step(create_tenant_row, tenant):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match ctx.run_child(provision, ProvisionIn(tenant_id=value.tenant_id, services=value.services)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            ctx.publish(PHASE, PHASE_PROVISIONED)
            ctx.sleep(NOTIFY_SLEEP)
            match ctx.run_step(notify_owner, tenant):
                case perennial.Completed():
                    return perennial.Ok(Onboarded(tenant_id=value.tenant_id, services=value.services))
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.durable_function(
            'cmp02_onboard_tenant', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), published=(PHASE,)
        )
        async def onboard_tenant(ctx: perennial.AsyncWorkflowContext, value: Tenant) -> perennial.WorkflowResult[Onboarded]:
            tenant = TenantRef(tenant_id=value.tenant_id)
            match await ctx.run_inline_step(validate_tenant, tenant):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match await ctx.run_database_step(create_tenant_row, tenant):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match await ctx.run_child(provision, ProvisionIn(tenant_id=value.tenant_id, services=value.services)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            await ctx.publish(PHASE, PHASE_PROVISIONED)
            await ctx.sleep(NOTIFY_SLEEP)
            match await ctx.run_step(notify_owner, tenant):
                case perennial.Completed():
                    return perennial.Ok(Onboarded(tenant_id=value.tenant_id, services=value.services))
                case perennial.NotCompleted() as failure:
                    return failure

    definitions = perennial.Definitions(
        tasks=(
            validate_tenant, create_tenant_row, allocate_dns, create_schema, seed_data, migrate_up, verify, smoke_test,
            notify_owner,
        ),
        workflows=(onboard_tenant, provision, configure_service, migrate),
    )
    return Program(
        mode=mode, definitions=definitions, onboard_tenant=onboard_tenant, provision=provision,
        configure_service=configure_service, migrate=migrate, validate_tenant=validate_tenant,
        allocate_dns=allocate_dns, create_schema=create_schema, seed_data=seed_data, migrate_up=migrate_up,
        verify=verify, smoke_test=smoke_test, notify_owner=notify_owner,
    )


def install_tenant_rows(url: str) -> None:
    """Create the table of the tenant rows in the scenario database (harness side)."""
    import psycopg

    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(TENANT_ROWS_SCHEMA)


def tenant_rows(url: str) -> list[str]:
    """The tenants whose row the database step committed."""
    import psycopg

    with psycopg.connect(url, autocommit=True) as connection:
        return sorted(r[0] for r in connection.execute('SELECT tenant FROM e2e_tenant_rows').fetchall())


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = database_step_worker(f'cmp02-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
