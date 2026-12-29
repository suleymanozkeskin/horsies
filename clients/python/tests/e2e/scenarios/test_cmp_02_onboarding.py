# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-02 (composition): tenant onboarding three levels deep, through a worker kill."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    last_wake_up_suspended,
    live_worker_id,
    suspended_in_step_of_kind,
)
from tests.e2e.scenarios.helpers_e import STEP_BOUND, child_run, wait_body_keys
from tests.e2e.scenarios.helpers_f import wait_effects, wait_state
from tests.e2e.scenarios.programs import nested_waits
from tests.e2e.scenarios.programs import survey as survey_program
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.onboarding import (
    MIGRATE_GATE,
    PHASE,
    PHASE_PROVISIONED,
    SERVICE_GATE,
    DnsRecord,
    MigrateDone,
    MigrateIn,
    Migrated,
    Notified,
    Onboarded,
    Program,
    ServiceReady,
    Smoked,
    StepDone,
    Tenant,
    Validated,
    host_of,
    install_tenant_rows,
    program,
    tenant_rows,
)

MODES: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
TENANT: Final = Tenant(tenant_id='t1', services=('db', 'cache'))
END_BOUND: Final = RECOVERY_BOUND + timedelta(seconds=30)
"""From the opening of the gate to the end of the root: the retries of four steps, two child graphs, the 2 s sleep."""

# The specification of CMP-02, written out from the scenario (never read from the program).
EXPECTED_ROOT: Final = perennial.Completed(Onboarded(tenant_id='t1', services=('db', 'cache')))
EXPECTED_PROVISION: Final = perennial.Completed(Smoked(tenant_id='t1', services=('db', 'cache')))


def expected_service(name: str) -> object:
    return perennial.Completed(ServiceReady(tenant_id='t1', name=name, host=host_of('t1')))


def expected_migrate(name: str) -> object:
    return perennial.Completed(Migrated(tenant_id='t1', name=name))


def expected_effects() -> dict[str, set[str]]:
    keys = {'t1:db', 't1:cache'}
    return {
        'validate': {'t1'}, 'dns': {'t1'}, 'schema': keys, 'seed': keys, 'migrate_up': keys, 'verify': keys,
        'smoke': {'t1'}, 'notify': {'t1'},
    }


def expected_body_starts() -> dict[tuple[str, str], int]:
    starts: dict[tuple[str, str], int] = {('validate', 't1'): 1, ('dns', 't1'): 1, ('smoke', 't1'): 1, ('notify', 't1'): 1}
    for key in ('t1:db', 't1:cache'):
        starts[('schema', key)] = 2  # the attempt that the kill ended, and its retry
        starts[('seed', key)] = 2
        starts[('migrate_up', key)] = 1
        starts[('verify', key)] = 1
    return starts


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_02_onboarding_three_levels_deep_survives_a_worker_kill(scenario: Scenario, mode: Mode) -> None:
    prog: Program = program(mode)
    install_tenant_rows(scenario.url)
    locator = f'tests.e2e.scenarios.programs.onboarding:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.onboard_tenant, TENANT))
        # guarantee: W1
        assert isinstance(started, perennial.Started), started
        root = started.run

        # The tree: the root, the graph, one durable function per service, one child graph per service.
        provision = await child_run(app, root, 3, prog.provision, what='the run of the child graph provision')
        services = {
            name: await child_run(app, provision, f'svc_{name}', prog.configure_service, what=f'the run of svc_{name}')
            for name in TENANT.services
        }

        # Deterministic kill place: four step bodies stand at the gate; both durable functions wait for them; the graph
        # and the root are suspended.
        await wait_body_keys(scenario.url, 'schema', {'t1:db', 't1:cache'})
        await wait_body_keys(scenario.url, 'seed', {'t1:db', 't1:cache'})

        async def tree_suspended() -> bool | None:
            for run in services.values():
                if not await suspended_in_step_of_kind(app, run, perennial.StepKind.WAIT_FOR_ALL):
                    return None
            if not await last_wake_up_suspended(app, provision):
                return None
            return True if await suspended_in_step_of_kind(app, root, perennial.StepKind.CHILD) else None

        await wait_until(tree_suspended, bound=STEP_BOUND, what='the root, the graph and both services suspended')
        killed_pids = {p.pid for p in first.descendants()} | {first.pid}
        first.kill_tree()
        at_kill = {(s.body, s.key) for s in ledger.body_starts(scenario.url) if s.pid in killed_pids}
        # guarantee: W11
        assert {('schema', 't1:db'), ('schema', 't1:cache'), ('seed', 't1:db'), ('seed', 't1:cache')} <= at_kill

        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        ledger.open_gate(scenario.url, SERVICE_GATE)
        ledger.open_gate(scenario.url, MIGRATE_GATE)
        end = await app.wait(root, max_wait=END_BOUND)
        # guarantee: D02p
        assert end == EXPECTED_ROOT, end

        # outcome_everywhere: every run of the tree reads its end through its own wait and state, and the parent's step.
        migrates: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for name, run in services.items():
            migrates[name] = await child_run(app, run, 4, prog.migrate, what=f'the run of the migrate graph of {name}')
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, EXPECTED_ROOT)
        await inv.check_workflow_end(app, provision, perennial.RunEndKind.COMPLETED, EXPECTED_PROVISION)
        root_node = await app.step(root, 3, prog.provision)
        # guarantee: D57p
        assert isinstance(root_node, perennial.Found) and root_node.value.outcome == EXPECTED_PROVISION, root_node
        for name in TENANT.services:
            await inv.check_workflow_end(app, services[name], perennial.RunEndKind.COMPLETED, expected_service(name))
            await inv.check_workflow_end(app, migrates[name], perennial.RunEndKind.COMPLETED, expected_migrate(name))
            node = await app.step(provision, f'svc_{name}', prog.configure_service)
            # guarantee: T08p
            assert isinstance(node, perennial.Found) and node.value.outcome == expected_service(name), node
            step = await app.step(services[name], 4, prog.migrate)
            # guarantee: W8
            assert isinstance(step, perennial.Found) and step.value.outcome == expected_migrate(name), step
        await check_fresh_app_reads(
            prog.definitions, scenario.url,
            [(root, EXPECTED_ROOT), (provision, EXPECTED_PROVISION)]
            + [(services[n], expected_service(n)) for n in TENANT.services]
            + [(migrates[n], expected_migrate(n)) for n in TENANT.services],
        )

        # The published phase and the tenant row (the database step wrote it in its step transaction, once).
        phase = await app.published(root, PHASE)
        # guarantee: D15p
        assert phase == perennial.Published(PHASE_PROVISIONED), phase
        # guarantee: D21p
        assert tenant_rows(scenario.url) == ['t1']

        # effects_once, bodies_bounded, no_overlap.
        inv.check_effects_once(scenario.url, expected_effects())
        inv.check_body_starts(scenario.url, expected_body_starts())

        # history_matches_effects: every task run of the tree has as many attempts as its body starts, and each
        # completed attempt is its applied effect. The four steps that stood at the gate lost one attempt on the
        # killed worker and completed on the retry; no other attempt is a loss.
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_outcomes: dict[tuple[str, str], object] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_origin: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for step in await inv.steps(app, root):
            if isinstance(step, perennial.StepEnded) and step.kind in (perennial.StepKind.INLINE_TASK, perennial.StepKind.TASK):
                found = await app.step(root, step.number, prog.validate_tenant if step.kind is perennial.StepKind.INLINE_TASK else prog.notify_owner)
                # guarantee: D28p
                assert isinstance(found, perennial.Found), found
                made = await inv.step_run_id(app, root, step.number, prog.validate_tenant if step.kind is perennial.StepKind.INLINE_TASK else prog.notify_owner)
                assert made is not None, step
                if step.kind is perennial.StepKind.INLINE_TASK:
                    task_runs[('validate', 't1')] = prog.validate_tenant.ref(made)
                    task_outcomes[('validate', 't1')] = perennial.Completed(Validated(tenant_id='t1'))
                    task_origin[('validate', 't1')] = perennial.SentByRun(run_id=root.id, step=step.number)
                else:
                    task_runs[('notify', 't1')] = prog.notify_owner.ref(made)
                    task_outcomes[('notify', 't1')] = perennial.Completed(Notified(tenant_id='t1'))
                    task_origin[('notify', 't1')] = perennial.SentByRun(run_id=root.id, step=step.number)
        dns_step = await app.step(provision, 'dns', prog.allocate_dns)
        assert isinstance(dns_step, perennial.Found), dns_step
        dns_id = await inv.step_run_id(app, provision, 'dns', prog.allocate_dns)
        assert dns_id is not None
        task_runs[('dns', 't1')] = prog.allocate_dns.ref(dns_id)
        task_outcomes[('dns', 't1')] = perennial.Completed(DnsRecord(tenant_id='t1', host=host_of('t1')))
        task_origin[('dns', 't1')] = perennial.SentByRun(run_id=provision.id, step=dns_step.value.facts.number)
        smoke_step = await app.step(provision, 'smoke', prog.smoke_test)
        assert isinstance(smoke_step, perennial.Found), smoke_step
        smoke_id = await inv.step_run_id(app, provision, 'smoke', prog.smoke_test)
        assert smoke_id is not None
        task_runs[('smoke', 't1')] = prog.smoke_test.ref(smoke_id)
        task_outcomes[('smoke', 't1')] = EXPECTED_PROVISION
        task_origin[('smoke', 't1')] = perennial.SentByRun(run_id=provision.id, step=smoke_step.value.facts.number)
        for name, run in services.items():
            for number, body, task, outcome in (
                (1, 'schema', prog.create_schema, perennial.Completed(StepDone(tenant_id='t1', name=name))),
                (2, 'seed', prog.seed_data, perennial.Completed(StepDone(tenant_id='t1', name=name))),
            ):
                task_run = await child_run(app, run, number, task, what=f'the run of step {number} of {name}')
                task_runs[(body, f't1:{name}')] = task_run
                task_outcomes[(body, f't1:{name}')] = outcome
                task_origin[(body, f't1:{name}')] = perennial.SentByRun(run_id=run.id, step=number)
                facts = await inv.attempts(app, task_run)
                lost = inv.check_lost_then_retried(facts, worker=killed_worker, subject=f'{name} step {number}')
                assert lost == 1, f'{name} step {number}: {lost} lost attempts'
                assert len(facts) == 2
            for node_id, task, outcome in (
                ('migrate_up', prog.migrate_up, perennial.Completed(MigrateDone(tenant_id='t1', name=name))),
                ('verify', prog.verify, perennial.Completed(Migrated(tenant_id='t1', name=name))),
            ):
                node = await app.step(migrates[name], node_id, task)
                assert isinstance(node, perennial.Found), node
                made = await inv.step_run_id(app, migrates[name], node_id, task)
                assert made is not None, node
                task_runs[(node_id, f't1:{name}')] = task.ref(made)
                task_outcomes[(node_id, f't1:{name}')] = outcome
                task_origin[(node_id, f't1:{name}')] = perennial.SentByRun(run_id=migrates[name].id, step=node.value.facts.number)
        await check_attempts_match_ledger(app, scenario.url, task_runs)
        inv.check_tokens_grow(
            scenario.url, 'schema',
            attempts_by_key={f't1:{name}': await inv.attempts(app, task_runs[('schema', f't1:{name}')]) for name in TENANT.services},
        )
        inv.check_tokens_grow(
            scenario.url, 'seed',
            attempts_by_key={f't1:{name}': await inv.attempts(app, task_runs[('seed', f't1:{name}')]) for name in TENANT.services},
        )
        task_reads: list[tuple[Any, object]] = []
        for (body, key), task_run in task_runs.items():
            expected = task_outcomes[(body, key)]
            waited = await app.wait(task_run, max_wait=timedelta(0))
            assert waited == expected, f'{body} {key}: task wait {waited}, expected {expected}'
            state = await app.state(task_run)
            assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(
                end=perennial.RunEndKind.COMPLETED
            ), (body, key, state)
            task_reads.append((task_run, expected))
        await check_fresh_app_reads(prog.definitions, scenario.url, task_reads)
        for run in (root, provision, *services.values(), *migrates.values()):
            await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)

        # lineage: each workflow, child and task run names the step or node that made it.
        await inv.check_origin(app, root, perennial.SentByCaller())
        await inv.check_origin(app, provision, perennial.SentByRun(run_id=root.id, step=3))
        for name, run in services.items():
            node = await app.step(provision, f'svc_{name}', prog.configure_service)
            # guarantee: W4
            assert isinstance(node, perennial.Found)
            await inv.check_origin(app, run, perennial.SentByRun(run_id=provision.id, step=node.value.facts.number))
            await inv.check_origin(app, migrates[name], perennial.SentByRun(run_id=run.id, step=4))
        for (body, key), task_run in task_runs.items():
            await inv.check_origin(app, task_run, task_origin[(body, key)])
        await inv.check_no_stuck_run(app)


async def wait_migrate_steps_ended(
    app: perennial.AsyncPerennial, migrates: Mapping[str, perennial.GraphRunRef[MigrateIn, Migrated]], prog: Program
) -> None:
    async def read() -> bool | None:
        for name, run in migrates.items():
            found = await app.step(run, 'migrate_up', prog.migrate_up)
            if not (isinstance(found, perennial.Found) and isinstance(found.value.facts, perennial.StepEnded)):
                return None
            _ = name
        return True

    await wait_until(read, bound=STEP_BOUND, what='the migrate_up steps ended while paused')


async def onboarding_children(
    app: perennial.AsyncPerennial, prog: Program, root: perennial.AnyWorkflowRunRef, tenant: Tenant
) -> tuple[
    perennial.AnyWorkflowRunRef,
    Mapping[str, perennial.AnyWorkflowRunRef],
    Mapping[str, perennial.AnyWorkflowRunRef],
]:
    provision = await child_run(app, root, 3, prog.provision, what='the run of the child graph provision')
    services = {
        name: await child_run(app, provision, f'svc_{name}', prog.configure_service, what=f'the run of svc_{name}')
        for name in tenant.services
    }
    return provision, services, {}


async def migration_runs(
    app: perennial.AsyncPerennial, prog: Program, services: Mapping[str, perennial.AnyWorkflowRunRef]
) -> dict[str, perennial.GraphRunRef[MigrateIn, Migrated]]:
    return {
        name: await child_run(app, run, 4, prog.migrate, what=f'the run of the migrate graph of {name}')
        for name, run in services.items()
    }


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_02_a_pause_at_depth_three_parks_the_tree_and_its_running_steps_finish_while_paused(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    install_tenant_rows(scenario.url)
    locator = f'tests.e2e.scenarios.programs.onboarding:app_{mode.value}'
    worker = scenario.workers.start(locator, name='w1')
    tenant = Tenant(tenant_id='t2', services=('db', 'cache'))
    keys = {f'{tenant.tenant_id}:{name}' for name in tenant.services}
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.onboard_tenant, tenant))
        assert isinstance(started, perennial.Started), started
        root = started.run
        await wait_body_keys(scenario.url, 'schema', keys)
        await wait_body_keys(scenario.url, 'seed', keys)
        provision, services, _ = await onboarding_children(app, prog, root, tenant)
        ledger.open_gate(scenario.url, SERVICE_GATE)
        await wait_body_keys(scenario.url, 'migrate_up', keys)
        migrates = await migration_runs(app, prog, services)

        paused = await app.pause(root, reason='pause at depth 3')
        assert isinstance(paused, perennial.Applied), paused
        await wait_state(app, root, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR), 'root paused')
        for name, run in (
            ('provision', provision),
            *((f'service {name}', run) for name, run in services.items()),
            *((f'migrate {name}', run) for name, run in migrates.items()),
        ):
            await wait_state(
                app, run, perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.PARENT),
                f'{name} paused by its parent',
            )
        ledger.open_gate(scenario.url, MIGRATE_GATE)
        await wait_effects(scenario.url, 'migrate_up', keys, what='migrate_up effects applied while paused')
        await wait_migrate_steps_ended(app, migrates, prog)

        # guarantee: G20
        assert not any(s.body == 'verify' for s in ledger.body_starts(scenario.url)), (
            'verify started while the tree was paused'
        )
        state = await app.state(root)
        assert isinstance(state, perennial.Found) and state.value.state == perennial.WorkflowRunPaused(
            pause_reason=perennial.PauseReason.OPERATOR
        ), state
        resumed = await app.resume(root, reason='resume at depth 3')
        assert isinstance(resumed, perennial.Applied), resumed
        root_end = await app.wait(root, max_wait=END_BOUND)
        assert root_end == perennial.Completed(Onboarded(tenant_id='t2', services=('db', 'cache'))), root_end
        provision_end = await app.wait(provision, max_wait=END_BOUND)
        assert provision_end == perennial.Completed(Smoked(tenant_id='t2', services=('db', 'cache'))), provision_end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, root_end)
        await inv.check_workflow_end(app, provision, perennial.RunEndKind.COMPLETED, provision_end)
        for name in tenant.services:
            service_end = await app.wait(services[name], max_wait=END_BOUND)
            assert service_end == perennial.Completed(ServiceReady(tenant_id='t2', name=name, host=host_of('t2'))), service_end
            migrate_end = await app.wait(migrates[name], max_wait=END_BOUND)
            assert migrate_end == perennial.Completed(Migrated(tenant_id='t2', name=name)), migrate_end
        inv.check_effects_once(
            scenario.url,
            {'validate': {'t2'}, 'dns': {'t2'}, 'schema': keys, 'seed': keys, 'migrate_up': keys, 'verify': keys,
             'smoke': {'t2'}, 'notify': {'t2'}},
        )
        inv.check_body_starts(
            scenario.url,
            {('validate', 't2'): 1, ('dns', 't2'): 1, ('smoke', 't2'): 1, ('notify', 't2'): 1,
             **{('schema', key): 1 for key in keys}, **{('seed', key): 1 for key in keys},
             **{('migrate_up', key): 1 for key in keys}, **{('verify', key): 1 for key in keys}},
        )
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, root_end)])
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_02_root_cancel_at_depth_three_during_the_drain_survives_a_kill_during_unwind(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    install_tenant_rows(scenario.url)
    locator = f'tests.e2e.scenarios.programs.onboarding:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    tenant = Tenant(tenant_id='t3', services=('db', 'cache'))
    keys = {f'{tenant.tenant_id}:{name}' for name in tenant.services}
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(lambda: app.start(prog.onboard_tenant, tenant))
        assert isinstance(started, perennial.Started), started
        root = started.run
        await wait_body_keys(scenario.url, 'schema', keys)
        await wait_body_keys(scenario.url, 'seed', keys)
        provision, services, _ = await onboarding_children(app, prog, root, tenant)
        ledger.open_gate(scenario.url, SERVICE_GATE)
        await wait_body_keys(scenario.url, 'migrate_up', keys)
        migrates = await migration_runs(app, prog, services)

        cancelled = await app.cancel(
            root, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='cancel at depth 3'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        ending = perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ENDING)
        await wait_state(app, root, ending, 'root ENDING while the depth-3 work runs')
        for name, run in (
            ('provision', provision),
            *((f'service {name}', run) for name, run in services.items()),
            *((f'migrate {name}', run) for name, run in migrates.items()),
        ):
            await wait_state(app, run, ending, f'{name} ENDING by parent cancel before the kill')
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        ledger.open_gate(scenario.url, MIGRATE_GATE)

        root_end = await app.wait(root, max_wait=END_BOUND)
        assert isinstance(root_end, perennial.NotCompleted) and isinstance(root_end.reason, perennial.Cancelled), root_end
        await inv.check_workflow_not_completed(
            app, root, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
        )
        for name, run in (
            ('provision', provision),
            *((f'service {name}', run) for name, run in services.items()),
            *((f'migrate {name}', run) for name, run in migrates.items()),
        ):
            child_end = await app.wait(run, max_wait=END_BOUND)
            # guarantee: W3
            assert isinstance(child_end, perennial.NotCompleted) and isinstance(child_end.reason, perennial.Cancelled), (
                name, child_end,
            )
            await inv.check_workflow_not_completed(
                app, run, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_PARENT
            )

        # guarantee: G9
        assert not any(s.body == 'verify' for s in ledger.body_starts(scenario.url)), (
            'verify started after the root cancel'
        )
        inv.check_effects_once(
            scenario.url,
            {'validate': {'t3'}, 'dns': {'t3'}, 'schema': keys, 'seed': keys},
        )
        inv.check_body_starts(
            scenario.url,
            {('validate', 't3'): 1, ('dns', 't3'): 1,
             **{('schema', key): 1 for key in keys}, **{('seed', key): 1 for key in keys},
             **{('migrate_up', key): 1 for key in keys}},
        )
        for run in (root, provision, *services.values(), *migrates.values()):
            await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)
        lost_steps = 0
        for name, run in migrates.items():
            made = await inv.step_run_id(app, run, 'migrate_up', prog.migrate_up)
            assert made is not None, f'the migrate_up node of {name} made no run'
            facts = await inv.attempts(app, prog.migrate_up.ref(made))
            assert len(facts) == 1 and isinstance(facts[0], perennial.AttemptEnded), (name, facts)
            end = facts[0].end
            if (
                isinstance(end, perennial.AttemptEndedByEngine)
                and end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
            ):
                assert facts[0].worker == killed_worker and end.ended_by is perennial.EndedBy.RECOVERY, (name, facts[0])
                lost_steps += 1
        # guarantee: RR4
        assert lost_steps == len(migrates), f'the killed migrate_up attempts read {lost_steps} losses, expected {len(migrates)}'
        for run in (root, provision, *services.values(), *migrates.values()):
            events = await inv.history(app, run)
            assert not any(isinstance(event, perennial.WorkflowRunQuarantinedEvent) for _, event in events), (
                f'{run.id}: a run of the cancelled tree was quarantined'
            )
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_cmp_02_a_child_graph_has_the_nodes_that_its_parents_values_name_and_every_level_reads_the_root(
    scenario: Scenario,
) -> None:
    """The values that shape the child graph are written after the parent graph was built and while its nodes run: the
    child graph has one node for each site of the north, and its report the sites of the south. The survey was started by
    a task run: the child graph, its durable child and the step of that child all read that start as their root."""
    prog = survey_program.program()
    survey_program.install_sites(scenario.url)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.survey:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        opener = await when_range_open(lambda: app.send(prog.open_survey, survey_program.SurveyIn(survey_id='s1')))
        assert isinstance(opener, perennial.Sent), opener
        opened = await app.wait(opener.run, max_wait=STEP_BOUND)
        assert isinstance(opened, perennial.Completed), opened
        survey_id = perennial.WorkflowRunId.parse(opened.value.survey_run)
        assert isinstance(survey_id, perennial.Ok), survey_id
        root = prog.survey.ref(survey_id.value)

        # The parent graph is built and its two tasks run; nobody has written a site, and the child graph has no run.
        await wait_body_keys(scenario.url, 'list_sites', {'s1:north', 's1:south'})
        assert [step.node for step in await inv.steps(app, root)] == ['north', 'south', 'visits']
        assert await inv.step_run_id(app, root, 'visits', prog.visit_sites) is None
        survey_program.write_sites(scenario.url, 'north', ('quay', 'mill', 'weir'))
        survey_program.write_sites(scenario.url, 'south', ('ford', 'lock'))
        ledger.open_gate(scenario.url, survey_program.SITES_GATE)

        end = await app.wait(root, max_wait=END_BOUND)
        visits = await child_run(app, root, 'visits', prog.visit_sites, what='the run of the child graph visits')
        # guarantee: W1
        assert [step.node for step in await inv.steps(app, visits)] == ['visit_quay', 'visit_mill', 'visit_weir', 'report'], (
            f'the nodes of the child graph: {await inv.steps(app, visits)}'
        )
        assert isinstance(end, perennial.Completed), end
        # guarantee: W1
        assert end.value.sites == ('ford', 'lock'), end.value
        sites = {'s1:quay', 's1:mill', 's1:weir'}
        inv.check_effects_once(scenario.url, {'visit_site': sites, 'file_report': {'s1'}})
        inv.check_body_starts(
            scenario.url,
            {('list_sites', 's1:north'): 1, ('list_sites', 's1:south'): 1, ('file_report', 's1'): 1,
             **{('visit_site', site): 1 for site in sites}},
        )

        # The lineage that the child function and its step read: the parent is the level above, the root the start of the survey.
        report = await child_run(app, visits, 'report', prog.report_sites, what='the run of the child function report')
        position = {step.node: step.number for step in (*await inv.steps(app, root), *await inv.steps(app, visits))}
        parents = [
            perennial.SentByRun(run_id=root.id, step=position['visits']),
            perennial.SentByRun(run_id=visits.id, step=position['report']),
            perennial.SentByRun(run_id=report.id, step=1),
        ]
        started_by = perennial.SentByRun(run_id=opener.run.id, step=None)
        await inv.check_origin(app, root, started_by)
        read_by = end.value.read_by[1:]
        assert [read.origin for read in read_by] == [repr(parent) for parent in parents[1:]], end.value.read_by
        # guarantee: W11
        assert [read.root_origin for read in read_by] == [repr(started_by)] * len(read_by), (
            f'the root origins that the child function and its step read: {end.value.read_by}'
        )
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        await inv.check_no_stuck_run(app)


@dataclass(frozen=True)
class CrewRuns:
    """A run of `gather_crews` and its child runs, by crew."""

    parent: perennial.DurableRunRef[nested_waits.Crews, nested_waits.CrewsDone, Any]
    members: dict[str, perennial.AnyWorkflowRunRef]


async def _start_crews(
    app: perennial.AsyncPerennial, url: str, prog: nested_waits.Program, names: tuple[str, ...]
) -> CrewRuns:
    """Start `gather_crews`; give its runs once each body stands at the gate of its crew and all the waits are open."""
    started = await when_range_open(lambda: app.start(prog.gather_crews, nested_waits.Crews(names=names)))
    assert isinstance(started, perennial.Started), started
    await wait_body_keys(
        url, 'work', {nested_waits.shift_key(name, n) for name in names for n in range(nested_waits.WORKERS_PER_CREW)}
    )
    members: dict[str, perennial.AnyWorkflowRunRef] = {}
    for number, name in enumerate(names, start=1):
        members[name] = await child_run(app, started.run, number, prog.gather_crew, what=f'the run of crew {name}')

    async def all_wait() -> bool | None:
        for run in (started.run, *members.values()):
            if not await suspended_in_step_of_kind(app, run, perennial.StepKind.WAIT_FOR_ALL):
                return None
        return True

    await wait_until(all_wait, bound=STEP_BOUND, what=f'the waits of {names} open')
    return CrewRuns(parent=started.run, members=members)


def _succeeded(record: list[perennial.WorkflowRunEvent], kind: perennial.StepKind) -> list[int]:
    """The positions in the record of a run at which a step of `kind` succeeded."""
    return [
        position for position, event in enumerate(record)
        if isinstance(event, perennial.StepRecordedEvent) and event.kind is kind
        and event.state is perennial.StepStateCode.SUCCEEDED
    ]


async def _check_waits_resolved_from_below(app: perennial.AsyncPerennial, runs: CrewRuns) -> None:
    """In the record of each member run, its wait resolved before the run ended; in the record of the parent, the steps
    of all member runs ended before its wait resolved."""
    for name, member in runs.members.items():
        record = [event for _, event in await inv.history(app, member)]
        [resolved] = _succeeded(record, perennial.StepKind.WAIT_FOR_ALL)
        [ended] = [position for position, event in enumerate(record) if isinstance(event, perennial.WorkflowRunEndedEvent)]
        # guarantee: D15p
        assert resolved < ended, f'{name}: its run ended before its wait resolved: {record}'
    record = [event for _, event in await inv.history(app, runs.parent)]
    [resolved] = _succeeded(record, perennial.StepKind.WAIT_FOR_ALL)
    ended_members = _succeeded(record, perennial.StepKind.CHILD)
    # guarantee: D15p
    assert len(ended_members) == len(runs.members) and max(ended_members) < resolved, (
        f'the wait of the parent resolved before its member runs ended: {record}'
    )

    # The recorded times agree with that order.
    [wait] = [step for step in await inv.steps(app, runs.parent) if step.kind is perennial.StepKind.WAIT_FOR_ALL]
    assert isinstance(wait, perennial.StepEnded), wait
    for name, member in runs.members.items():
        [ended_at] = [at for at, event in await inv.history(app, member) if isinstance(event, perennial.WorkflowRunEndedEvent)]
        # guarantee: D15p
        assert wait.ended_at >= ended_at, (
            f'{name}: its run ended at {ended_at}, after the recorded end of the wait of its parent, {wait.ended_at}'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_cmp_02_a_wait_resolves_only_after_the_waits_of_its_member_runs(scenario: Scenario) -> None:
    """Two child runs are the members of the wait of their parent, and each waits for its own steps. While the wait of
    one child is open, the end of the other child does not resolve the wait of the parent. When the members of both
    inner waits end together, each inner wait still resolves before the outer one."""
    prog = nested_waits.program()
    url = scenario.url
    worker = scenario.workers.start('tests.e2e.scenarios.programs.nested_waits:app_shared_async', name='w1')
    workers = tuple(range(nested_waits.WORKERS_PER_CREW))
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)

        # The crew `early` ends while the wait of the crew `late` is open.
        apart = await _start_crews(app, url, prog, ('early', 'late'))
        ledger.open_gate(url, nested_waits.crew_gate('early'))

        async def steps_with_early_ended() -> list[perennial.StepFacts] | None:
            steps = await inv.steps(app, apart.parent)
            return steps if isinstance(steps[0], perennial.StepEnded) else None

        steps = await wait_until(steps_with_early_ended, bound=STEP_BOUND, what='the parent took the end of the crew early')
        inner = [s for s in await inv.steps(app, apart.members['late']) if s.kind is perennial.StepKind.WAIT_FOR_ALL]
        assert [type(wait) for wait in inner] == [perennial.StepOpen], inner
        # guarantee: D15p
        assert [type(s) for s in steps if s.kind is perennial.StepKind.WAIT_FOR_ALL] == [perennial.StepOpen], (
            f'the wait of the parent while the wait of its member run is open: {steps}'
        )
        ledger.open_gate(url, nested_waits.crew_gate('late'))
        end = await app.wait(apart.parent, max_wait=END_BOUND)
        crews = tuple(nested_waits.CrewDone(name=name, workers=workers) for name in ('early', 'late'))
        assert end == perennial.Completed(nested_waits.CrewsDone(crews=crews)), end
        await _check_waits_resolved_from_below(app, apart)

        # Every member of both inner waits ends in one window.
        together = await _start_crews(app, url, prog, ('left', 'right'))
        for name in ('left', 'right'):
            ledger.open_gate(url, nested_waits.crew_gate(name))
        end = await app.wait(together.parent, max_wait=END_BOUND)
        crews = tuple(nested_waits.CrewDone(name=name, workers=workers) for name in ('left', 'right'))
        assert end == perennial.Completed(nested_waits.CrewsDone(crews=crews)), end
        await _check_waits_resolved_from_below(app, together)
        inv.check_effects_once(
            url, {'work': {nested_waits.shift_key(name, n) for name in ('early', 'late', 'left', 'right') for n in workers}}
        )
        await inv.check_no_stuck_run(app)
