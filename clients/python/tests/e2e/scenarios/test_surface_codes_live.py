"""Live feature codes: context refusals, oversized values, serialization refusal, pause timers and limit waits.

Every call runs against a real worker and a real PostgreSQL database through the public Python API."""

from __future__ import annotations

import hashlib
import os
import signal
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any, Final, Never, cast

import psycopg
import pytest

import perennial

import perennial.sets
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    WORKER_STOP_BOUND,
    WorkerProcess,
    open_app,
    wait_until,
    when_range_open,
)
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_h import wait_quarantined
from tests.e2e.scenarios.programs import surface_codes as sc
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_codes:app'
INLINE_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_codes:app_inline'
CLUSTER_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_codes:app_cluster'
ISOLATED_ONE_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_codes:app_isolated_one'
OUTBOX_LOCATOR: Final = 'tests.e2e.scenarios.programs.surface_codes:app_outbox'


async def _poll_or_none(worker: WorkerProcess) -> bool | None:
    return True if worker.process.poll() is not None else None


async def _cancel_quarantined(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> None:
    cancelled = await app.cancel(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert isinstance(await wait_for_end(app, run, bound=STEP_BOUND), perennial.NotCompleted)


def failed_with_no_definition(
    read: perennial.sets.DurableStepReadOutcome[perennial.StepState[object, object]], code: perennial.BuiltInCode
) -> bool:
    """Whether `app.step` refused the step because it runs no task and no workflow, and named `code` as its failure."""
    return (
        isinstance(read, perennial.NotRead)
        and isinstance(read.reason, perennial.InvalidCall)
        and read.reason.code is perennial.InvalidCallCode.STEP_OF_ANOTHER_DEFINITION
        and code.value in (read.reason.detail or '')
    )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_step_refusals_and_oversized_values(scenario: Scenario) -> None:
    prog = sc.program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        started = await when_range_open(lambda: app.start(prog.refused_send, sc.Label(label='send')))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert end == perennial.Completed(sc.Done(label='send')), end
        send_steps = [s for s in await inv.steps(app, started.run) if s.kind is perennial.StepKind.SEND]
        assert len(send_steps) == 1, send_steps
        refused = await app.step(started.run, send_steps[0].number, prog.echo)
        assert failed_with_no_definition(refused, perennial.BuiltInCode.STEP_INPUT_REFUSED), refused

        started = await when_range_open(lambda: app.start(prog.record_big, sc.Label(label='record')))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert end == perennial.Completed(sc.Done(label='record')), end
        record_steps = [s for s in await inv.steps(app, started.run) if s.kind is perennial.StepKind.RECORDED_VALUE]
        assert len(record_steps) == 1, record_steps
        big_record = await app.step(started.run, record_steps[0].number, prog.echo)
        assert failed_with_no_definition(big_record, perennial.BuiltInCode.VALUE_TOO_LARGE_TO_RECORD), big_record

        started = await when_range_open(lambda: app.start(prog.publish_big, sc.Label(label='publish')))
        assert isinstance(started, perennial.Started), started
        held = await wait_quarantined(app, started.run, what='the oversize publish quarantined its run')
        assert held.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, held
        assert 'VALUE_TOO_LARGE_TO_PUBLISH' in held.detail, held
        published_steps = [
            s for s in await inv.steps(app, started.run) if s.kind is perennial.StepKind.PUBLISHED_VALUE
        ]
        assert published_steps == [], published_steps
        cancelled = await app.cancel(
            started.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        assert isinstance(await wait_for_end(app, started.run, bound=STEP_BOUND), perennial.NotCompleted)
        await inv.check_no_stuck_run(app)


class RefusingCodec:
    def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
        _ = context
        if b'REFUSE_ME' in data:
            raise ValueError('the test codec refuses the value')
        return data

    def decode(self, data: bytes, context: perennial.CodecContext) -> bytes | None:
        _ = context
        return data


def _deploy_refusal(outcome: perennial.sets.AnyOutcome, code: perennial.DeployCode, what: str = 'deployment refusal:') -> perennial.DeployError:
    assert isinstance(outcome, (perennial.NotSent, perennial.NotStarted, perennial.ScheduleNotCreated)), outcome
    reason = outcome.reason
    assert isinstance(reason, perennial.DeployError), (reason, outcome)
    # SAFETY: the class check above leaves only the code of the reason unknown, and the compare below takes any code.
    refused = cast('perennial.DeployError', reason)
    assert refused.code is code, f'{what} {(refused, code)}'
    return refused


@asynccontextmanager
async def stored_result(url: str, run: perennial.TaskRunRef[Any, Any, Any], stored: bytes) -> AsyncGenerator[None]:
    """`stored` is the result of the ended `run` inside the block. After it, the readable result stands again, because the
    checks at the end of the scenario read every run."""
    write = 'UPDATE perennial.perennial_task_run_ends SET result = %s WHERE task_run_id = %s'
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        read = await connection.execute(
            'SELECT result FROM perennial.perennial_task_run_ends WHERE task_run_id = %s', (uuid_of(run),),
        )
        earlier = await read.fetchone()
        assert earlier is not None, run
        await connection.execute(write, (stored, uuid_of(run)))
        yield
        await connection.execute(write, (earlier[0], uuid_of(run)))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_deploy_refusals_read_codes_and_schedule_store(scenario: Scenario) -> None:
    prog = sc.program()
    alt = sc.alternate_limit_program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    pattern = perennial.SchedulePattern.interval(sc.SCHEDULE_EVERY)
    async with open_app(prog.definitions, scenario.url) as app, open_app(alt.definitions, scenario.url) as app_alt:
        await live_worker_id(app, worker.pid)

        # SAFETY: the test sends a task that the type of `send` refuses, to read the refusal of the core.
        no_queue = cast('perennial.Task[sc.Label, sc.Done, Never]', prog.database_step)
        outcome = await app.send(no_queue, sc.Label(label='db-step'))
        _deploy_refusal(outcome, perennial.DeployCode.TASK_NOT_QUEUED)

        outcome = await app.send(prog.shared_task, sc.Label(label='wrong-mode'), queue=sc.ISOLATED_QUEUE)
        _deploy_refusal(outcome, perennial.DeployCode.QUEUE_NOT_SERVED_FOR_TASK_MODE)

        outcome = await app_alt.send(alt.limited_task, sc.Label(label='limit-task'))
        _deploy_refusal(outcome, perennial.DeployCode.RUN_LIMIT_OF_DEFINITION_DIFFERS)

        outcome = await app_alt.start(alt.limited_flow, sc.Label(label='limit-flow'))
        _deploy_refusal(outcome, perennial.DeployCode.RUN_LIMIT_OF_DEFINITION_DIFFERS)

        outcome = await app.schedules.create(
            'surface_codes_absent_retention',
            prog.schedule_task,
            sc.Label(label='absent-retention'),
            pattern=pattern,
            timezone=sc.UTC,
            catch_up=1,
            reason='test',
            retention=sc.ABSENT_RETENTION,
        )
        # guarantee: S19
        assert _deploy_refusal(outcome, perennial.DeployCode.RETENTION_CLASS_NOT_REGISTERED).code is perennial.DeployCode.RETENTION_CLASS_NOT_REGISTERED, 'reason of the absent retention: '

        outcome = await app.schedules.create(
            'surface_codes_oversize_schedule',
            prog.schedule_task,
            sc.Label(label='x' * sc.OVERSIZE_BYTES),
            pattern=pattern,
            timezone=sc.UTC,
            catch_up=1,
            reason='test',
        )
        _deploy_refusal(outcome, perennial.DeployCode.VALUE_OVER_REGISTERED_LIMIT)

        created = perennial.AsyncPerennial.create(
            prog.definitions, database=perennial.Database(url=scenario.url), value_codec=RefusingCodec()
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app_codec:
            outcome = await app_codec.send(prog.echo, sc.Label(label='REFUSE_ME'))
            refused = _deploy_refusal(outcome, perennial.DeployCode.VALUE_CODEC_REFUSED)
            # The text of the exception can hold a part of the value: it is in the log, and the refusal names the type.
            assert 'value codec raised ValueError during encode' in refused.detail, refused
            assert 'the test codec refuses' not in refused.detail, refused
            outcome = await app_codec.schedules.create(
                'surface_codes_codec_schedule',
                prog.schedule_task,
                sc.Label(label='REFUSE_ME'),
                pattern=pattern,
                timezone=sc.UTC,
                catch_up=1,
                reason='test',
            )
            _deploy_refusal(outcome, perennial.DeployCode.VALUE_CODEC_REFUSED)

        sent = await when_range_open(lambda: app.send(prog.echo, sc.Label(label='malformed-result')))
        assert isinstance(sent, perennial.Sent), sent
        assert await wait_for_end(app, sent.run, bound=STEP_BOUND) == perennial.Completed(
            sc.Done(label='malformed-result')
        )
        async with stored_result(scenario.url, sent.run, b'\x00[1,'):
            end = await app.wait(sent.run, max_wait=timedelta(0))
        assert isinstance(end, perennial.NotRead), end
        assert isinstance(end.reason, perennial.DeployError), end
        assert end.reason.code is perennial.DeployCode.RUN_VALUE_UNREADABLE, end

        sent = await when_range_open(lambda: app.send(prog.echo, sc.Label(label='bad-codec-header')))
        assert isinstance(sent, perennial.Sent), sent
        assert await wait_for_end(app, sent.run, bound=STEP_BOUND) == perennial.Completed(
            sc.Done(label='bad-codec-header')
        )
        async with stored_result(scenario.url, sent.run, b'\x07123'):
            end = await app.wait(sent.run, max_wait=timedelta(0))
        assert isinstance(end, perennial.NotRead), end
        assert isinstance(end.reason, perennial.DeployError), end
        assert end.reason.code is perennial.DeployCode.VALUE_CODEC_REFUSED, end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_definition_options_on_live_runs(scenario: Scenario) -> None:
    prog = sc.program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        first = await when_range_open(lambda: app.start(prog.limited_graph, sc.Label(label='graph-1')))
        assert isinstance(first, perennial.Started), first

        async def gate_started() -> bool | None:
            return True if any(s.key == 'graph-1' for s in ledger.body_starts(scenario.url, 'gate')) else None

        await wait_until(gate_started, bound=STEP_BOUND, what='the graph node standing at its gate')
        refused = await app.start(prog.limited_graph, sc.Label(label='graph-2'))
        assert isinstance(refused, perennial.NotStarted), refused
        assert isinstance(refused.reason, perennial.RunLimitFull), refused
        ledger.open_gate(scenario.url, sc.GATE)
        end = await wait_for_end(app, first.run, bound=STEP_BOUND)
        assert end == perennial.Completed(sc.Done(label='graph-1')), end

        created = await app.schedules.create(
            'surface_codes_options',
            prog.schedule_task,
            sc.Label(label='scheduled'),
            pattern=perennial.SchedulePattern.interval(sc.SCHEDULE_EVERY),
            timezone=sc.UTC,
            catch_up=1,
            reason='test',
            retention=sc.SCHEDULE_RETENTION,
            priority=sc.SCHEDULE_PRIORITY,
            start_within=sc.SCHEDULE_DEADLINE_AFTER,
        )
        assert isinstance(created, perennial.ScheduleCreated), created
        schedule_state = await app.schedules.state('surface_codes_options')
        assert isinstance(schedule_state, perennial.Found), schedule_state
        assert schedule_state.value.next_fire_at is not None, schedule_state.value
        fired = await app.schedules.fire(
            'surface_codes_options', fire_time=schedule_state.value.next_fire_at, reason='test'
        )
        assert isinstance(fired, perennial.Fired), fired
        assert isinstance(fired.run, perennial.TaskRunRef) and fired.run.task_name == prog.schedule_task.name, fired.run
        scheduled = prog.schedule_task.ref(fired.run.id)
        state = await app.state(scheduled)
        assert isinstance(state, perennial.Found), state
        assert state.value.priority == sc.SCHEDULE_PRIORITY, state.value
        assert state.value.start_by == fired.fire_time + sc.SCHEDULE_DEADLINE_AFTER, state.value
        async with await psycopg.AsyncConnection.connect(scenario.url, autocommit=True) as connection:
            cursor = await connection.execute(
                'SELECT c.kind, c.period_days FROM perennial.perennial_task_runs r '
                'JOIN perennial.perennial_retention_classes c USING (retention_class_id) WHERE r.id = %s',
                (uuid_of(scheduled),),
            )
            row = await cursor.fetchone()
        assert row == (1, 2), row
        end = await wait_for_end(app, scheduled, bound=STEP_BOUND)
        assert end == perennial.Completed(sc.Done(label='scheduled')), end
        removed = await app.schedules.remove('surface_codes_options', reason='test end')
        assert isinstance(removed, perennial.Applied), removed

        started = await when_range_open(lambda: app.start(prog.end_hook_flow, sc.Label(label='hook')))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert end == perennial.Completed(sc.Done(label='hook')), end
        found = await app.end_hooks(started.run)
        assert isinstance(found, perennial.Found) and len(found.value.runs) == 1, found
        hook_id = found.value.runs[0]
        assert isinstance(hook_id, perennial.TaskRunId), hook_id
        hook_run = prog.hook_task.ref(hook_id)
        hook_end = await wait_for_end(app, hook_run, bound=STEP_BOUND)
        assert hook_end == perennial.Completed(sc.Done(label='hook')), hook_end
        hook_state = await app.state(hook_run)
        assert isinstance(hook_state, perennial.Found), hook_state
        assert hook_state.value.start_by == hook_state.value.due_at + sc.HOOK_DEADLINE, f'deadline of the end hook run: {hook_state.value}'

        sent = await when_range_open(lambda: app.send(prog.retry_task, sc.Label(label='retry')))
        assert isinstance(sent, perennial.Sent), sent
        end = await wait_for_end(app, sent.run, bound=timedelta(seconds=30))
        assert end == perennial.Completed(sc.Done(label='retry')), end
        attempts = await inv.attempts(app, sent.run)
        assert len(attempts) == 2, attempts
        assert isinstance(attempts[0], perennial.AttemptEnded), attempts[0]
        assert isinstance(attempts[0].end, perennial.AttemptEndedByEngine), attempts[0]
        assert attempts[0].end.code is perennial.BuiltInCode.TASK_TIMEOUT, attempts[0]
        assert isinstance(attempts[1], perennial.AttemptEnded), attempts[1]
        assert isinstance(attempts[1].end, perennial.AttemptCompleted), attempts[1]
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_pool_acquire_timeout_and_cluster_settings(scenario: Scenario) -> None:
    prog = sc.program()
    worker = scenario.workers.start(CLUSTER_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        checked = await app.ops.check_live()
        assert isinstance(checked, perennial.LiveCheckReport), checked
        mismatch = [
            problem
            for problem in (*checked.problems, *checked.findings)
            if problem.code is perennial.CheckProblemCode.WORKERS_DISAGREE_ON_CLUSTER_SETTINGS
        ]
        assert len(mismatch) == 1 and 'batches_at_once' in mismatch[0].detail, f'cluster settings disagreement: {mismatch}'

    checking = perennial.AsyncPerennial.create(
        sc.with_other_cluster_settings(prog.definitions), database=perennial.Database(url=scenario.url), worker=sc.worker('checker')
    )
    assert isinstance(checking, perennial.Ok), checking
    async with checking.value as cluster_app:
        checked = await cluster_app.ops.check_live()
        assert isinstance(checked, perennial.LiveCheckReport), checked
        codes = {problem.code: problem for problem in (*checked.problems, *checked.findings)}
        assert perennial.CheckProblemCode.WORKERS_DISAGREE_ON_CLUSTER_SETTINGS not in codes, codes
        lock_small = codes.get(perennial.CheckProblemCode.SHARED_LOCK_TABLE_SMALL_FOR_BATCHES)
        assert lock_small is not None and 'margin for other apps 1000000' in lock_small.detail, codes

    install_lock = int.from_bytes(hashlib.sha256(b'perennial:schema:v1').digest()[:8], 'big', signed=True)
    async with await psycopg.AsyncConnection.connect(scenario.url, autocommit=True) as holder:
        await holder.execute('SELECT pg_advisory_lock(%s)', (install_lock,))
        locked = perennial.AsyncPerennial.create(
            prog.definitions,
            database=perennial.Database(url=scenario.url, acquire_timeout=timedelta(milliseconds=200)),
            give_up_after=timedelta(0),
        )
        assert isinstance(locked, perennial.Ok), locked
        async with locked.value as locked_app:
            outcome = await locked_app.send(prog.echo, sc.Label(label='install-lock'))
            assert isinstance(outcome, perennial.NotSent), outcome
            assert isinstance(outcome.reason, perennial.TransientError), outcome
            assert outcome.reason.code is perennial.TransientCode.DATABASE_LOCK_WAIT_TIMED_OUT, outcome

        waiting = perennial.AsyncPerennial.create(
            prog.definitions,
            database=perennial.Database(url=scenario.url, pool_size=1, acquire_timeout=timedelta(seconds=10)),
            give_up_after=timedelta(seconds=2),
        )
        assert isinstance(waiting, perennial.Ok), waiting
        async with waiting.value as waiting_app:
            waited = await waiting_app.wait(
                prog.echo.ref(perennial.TaskRunId(uuid.uuid4())), max_wait=timedelta(milliseconds=200)
            )
            assert isinstance(waited, perennial.NotRead), waited
            assert isinstance(waited.reason, perennial.TransientError), waited
            assert waited.reason.code is perennial.TransientCode.DATABASE_POOL_WAIT_TIMED_OUT, waited
            await holder.execute('SELECT pg_advisory_unlock(%s)', (install_lock,))
            health = await waiting_app.ops.health()
            assert isinstance(health, perennial.Found), health


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_serialization_and_paused_timer_causes(scenario: Scenario) -> None:
    prog = sc.program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        paused = await app.queues.pause(sc.SERIALIZE_QUEUE.name, reason='hold the claim')
        assert isinstance(paused, perennial.Applied), paused
        sent = await app.send(prog.serialize, sc.Label(label='serialize'))
        assert isinstance(sent, perennial.Sent), sent
        async with await psycopg.AsyncConnection.connect(scenario.url, autocommit=True) as connection:
            await connection.execute(
                "UPDATE perennial.perennial_task_options o SET options = convert_to("
                "regexp_replace(convert_from(o.options, 'UTF8'), '\"timeout_micros\":[0-9]+', "
                "'\"timeout_micros\":null'), 'UTF8') "
                'FROM perennial.perennial_task_names n WHERE n.options_id = o.options_id AND n.name = %s',
                (prog.serialize.name,),
            )
        resumed = await app.queues.resume(sc.SERIALIZE_QUEUE.name, reason='claim the stored options')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await wait_for_end(app, sent.run, bound=STEP_BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        assert isinstance(end.reason, perennial.BuiltInFailure), end
        # guarantee: X4
        assert end.reason.code is perennial.BuiltInCode.TASK_RUN_RECORD_UNREADABLE, f'cause of the damaged stored options: {end}'

        paused = await app.queues.pause(sc.PAUSED_QUEUE.name, reason='hold the wake-up')
        assert isinstance(paused, perennial.Applied), paused
        started = await when_range_open(lambda: app.start(prog.paused_sleep, sc.Label(label='window')))
        assert isinstance(started, perennial.Started), started
        windowed = started.run
        requested = await app.request_end(windowed, window=timedelta(seconds=2), reason='shutdown')
        assert isinstance(requested, perennial.EndRequestRecorded), requested

        async def ending(run: perennial.AnyWorkflowRunRef) -> bool | None:
            read = await app.state(run)
            assert isinstance(read, perennial.Found), read
            return (
                True
                if read.value.state == perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ENDING)
                else None
            )

        await wait_until(lambda: ending(windowed), bound=STEP_BOUND, what='the end window entered ending')
        resumed = await app.queues.resume(sc.PAUSED_QUEUE.name, reason='drain the ending')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        assert isinstance(end.reason, perennial.Cancelled), end
        assert end.reason.code is perennial.CancelCause.END_WINDOW_PASSED_WHILE_QUEUE_PAUSED, end

        paused = await app.queues.pause(sc.PAUSED_DEADLINE_QUEUE.name, reason='hold the deadline run')
        assert isinstance(paused, perennial.Applied), paused
        started = await when_range_open(lambda: app.start(prog.paused_deadline, sc.Label(label='deadline')))
        assert isinstance(started, perennial.Started), started
        expiring = started.run
        await wait_until(lambda: ending(expiring), bound=STEP_BOUND, what='the run deadline entered ending')
        resumed = await app.queues.resume(sc.PAUSED_DEADLINE_QUEUE.name, reason='drain the expired run')
        assert isinstance(resumed, perennial.Applied), resumed
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        assert isinstance(end.reason, perennial.DeadlinePassed), end
        # guarantee: R52p
        assert end.reason.code is perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED, f'cause of the run deadline in a paused queue: {end}'

        started = await when_range_open(lambda: app.start(prog.limited_holder, sc.Label(label='holder')))
        assert isinstance(started, perennial.Started), started
        holder = started.run
        started = await when_range_open(lambda: app.start(prog.limited_waiter, sc.Label(label='waiter')))
        assert isinstance(started, perennial.Started), started
        waiter = started.run

        async def place_of(run: perennial.AnyWorkflowRunRef, expected: perennial.LimitPlace) -> bool | None:
            read = await app.state(run)
            assert isinstance(read, perennial.Found), read
            return True if read.value.limit_place is expected else None

        await wait_until(
            lambda: place_of(holder, perennial.LimitPlace.HOLDS_PLACE), bound=STEP_BOUND, what='the holder holds the place'
        )
        await wait_until(
            lambda: place_of(waiter, perennial.LimitPlace.WAITS_FOR_PLACE), bound=STEP_BOUND, what='the waiter waits'
        )
        requested = await app.request_end(waiter, window=timedelta(seconds=2), reason='end the waiter')
        assert isinstance(requested, perennial.EndRequestRecorded), requested
        end = await wait_for_end(app, waiter, bound=STEP_BOUND)
        assert isinstance(end, perennial.NotCompleted), end
        assert isinstance(end.reason, perennial.Cancelled), end
        assert end.reason.code is perennial.CancelCause.END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE, end
        cancelled = await app.cancel(
            holder, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        assert isinstance(await app.wait(holder, max_wait=STEP_BOUND), perennial.NotCompleted)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_quarantine_reasons_from_missing_definitions_and_deployment(
    scenario: Scenario,
) -> None:
    prog = sc.program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        cases = (
            (
                prog.missing_hook_flow,
                'missing-hook',
                perennial.QuarantineReason.END_HOOK_TARGET_NOT_IN_DEFINITIONS,
                None,
            ),
            (
                prog.missing_retention_flow,
                'missing-retention',
                perennial.QuarantineReason.STEP_START_DEPLOYMENT_PROBLEM,
                'RETENTION_CLASS_NOT_REGISTERED',
            ),
            (
                prog.missing_segment_flow,
                'missing-segment',
                perennial.QuarantineReason.NEW_SEGMENT_VERSION_NOT_REGISTERED,
                None,
            ),
        )
        for workflow, label, expected_reason, expected_detail in cases:
            started = await when_range_open(lambda wf=workflow, lbl=label: app.start(wf, sc.Label(label=lbl)))
            assert isinstance(started, perennial.Started), (label, started)
            held = await wait_quarantined(app, started.run, what=f'{label} quarantined its run')
            assert held.reason is expected_reason, f'quarantine reason of {label}: {(label, held)}'
            if expected_detail is not None:
                assert expected_detail in held.detail, (label, held)
            await _cancel_quarantined(app, started.run)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_unregistered_send_quarantines_sent_run_not_in_definitions(
    scenario: Scenario,
) -> None:
    prog = sc.program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.missing_send_flow, sc.Label(label='missing-send')))
        assert isinstance(started, perennial.Started), started
        held = await wait_quarantined(app, started.run, what='missing-send quarantined its run')
        try:
            assert held.reason is perennial.QuarantineReason.SENT_RUN_NOT_IN_DEFINITIONS, f'quarantine reason of the unregistered send: {held}'
        finally:
            await _cancel_quarantined(app, started.run)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_wake_up_time_limit_stops_inline_step(
    scenario: Scenario,
) -> None:
    prog = sc.program()
    inline_worker = scenario.workers.start(INLINE_LOCATOR, name='w-inline')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, inline_worker.pid)
        started = await when_range_open(lambda: app.start(prog.inline_flow, sc.Label(label='inline-stop')))
        assert isinstance(started, perennial.Started), started
        inline_end = await wait_for_end(app, started.run, bound=timedelta(seconds=30))
        # guarantee: D68p
        assert inline_end == perennial.Completed(
            sc.Done(label=perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT.value)
        ), f'end of the inline step over the wake-up limit: {inline_end}'
        inline_steps = [s for s in await inv.steps(app, started.run) if s.kind is perennial.StepKind.INLINE_TASK]
        assert len(inline_steps) == 2, inline_steps
        stopped = await app.step(started.run, inline_steps[1].number, prog.inline_probe)
        assert isinstance(stopped, perennial.Found), stopped
        assert isinstance(stopped.value.outcome, perennial.NotCompleted), stopped.value.outcome
        assert isinstance(stopped.value.outcome.reason, perennial.BuiltInFailure), stopped.value.outcome
        assert (
            stopped.value.outcome.reason.code is perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT
        ), stopped.value.outcome
        assert inline_worker.terminate() == 0, inline_worker.log_tail()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_drain_stop_request_releases_attempt(
    scenario: Scenario,
) -> None:
    prog = sc.program()

    async def body_started(body: str, key: str) -> bool | None:
        return True if any(start.key == key for start in ledger.body_starts(scenario.url, body)) else None

    async def stop_effect_seen(expected: str) -> bool | None:
        return (
            True
            if any(effect.effect == 'stop_cause' and effect.key == expected for effect in ledger.effects(scenario.url))
            else None
        )

    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)

        drain_sent = await when_range_open(lambda: app.send(prog.drain_task, sc.Label(label='drain-stop')))
        assert isinstance(drain_sent, perennial.Sent), drain_sent
        await wait_until(
            lambda: body_started('drain', 'drain-stop'), bound=STEP_BOUND, what='drain-stop task body started'
        )
        drained = await app.ops.drain_worker(worker_id, reason='stop cause drain')
        assert isinstance(drained, perennial.Applied), drained
        await wait_until(
            lambda: _poll_or_none(worker), bound=WORKER_STOP_BOUND, what='the drained worker to stop'
        )
        assert worker.process.poll() == 0, worker.log_tail()
        await wait_until(
            lambda: stop_effect_seen(f'drain-stop:{perennial.StopCause.WORKER_DRAINING.value}'),
            bound=STEP_BOUND,
            what='worker draining stop cause recorded',
        )
        attempts = await inv.attempts(app, drain_sent.run)
        assert any(isinstance(attempt, perennial.AttemptReleasedAtDrain) for attempt in attempts), attempts


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_cancel_by_run_reports_cancel_by_run_stop_cause(
    scenario: Scenario,
) -> None:
    prog = sc.program()

    async def body_started(body: str, key: str) -> bool | None:
        return True if any(start.key == key for start in ledger.body_starts(scenario.url, body)) else None

    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(
            lambda: app.start(prog.cancel_task_by_run_flow, sc.Label(label='by-run'))
        )
        assert isinstance(started, perennial.Started), started
        await wait_until(
            lambda: body_started('drain', 'by-run'), bound=STEP_BOUND, what='by-run drain task body started'
        )
        signaled = await app.signal(started.run, sc.Go(note='cancel'), match_key='by-run')
        assert isinstance(signaled, perennial.Signaled), signaled
        by_run_end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert by_run_end == perennial.Completed(
            sc.Done(label=perennial.CancelCause.CANCELLED_BY_RUN.value)
        ), by_run_end
        recorded = [e.key for e in ledger.effects(scenario.url) if e.effect == 'stop_cause']
        assert f'by-run:{perennial.StopCause.TASK_RUN_CANCEL_BY_RUN.value}' in recorded, f'stop cause of the cancel by run: {recorded}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_app_database_outbox_schema_and_value_refusals(scenario: Scenario) -> None:
    prog = sc.program()
    app_admin_url, app_db_name, app_db_url = create_temp_database()
    try:
        async with await psycopg.AsyncConnection.connect(app_db_url, autocommit=True) as conn:
            await conn.execute(f'CREATE SCHEMA {sc.OUTBOX_SCHEMA}')

        worker = scenario.workers.start(
            OUTBOX_LOCATOR,
            name='w-outbox',
            env={
                sc.APP_DATABASE_URL_VARIABLE: app_db_url,
                sc.APP_DATABASE_SCHEMA_VARIABLE: sc.OUTBOX_SCHEMA,
            },
        )
        app_db = perennial.AppDatabase(
            sc.APP_DATABASE_NAME,
            url=app_db_url,
            relay_wake=perennial.RelayWake.poll(sc.OUTBOX_POLL_EVERY),
            schema=sc.OUTBOX_SCHEMA,
        )
        created = perennial.AsyncPerennial.create(
            prog.definitions,
            database=perennial.Database(url=scenario.url),
            worker=sc.worker('surface-codes-outbox-client'),
            app_databases=(app_db,),
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            await live_worker_id(app, worker.pid)
            installed = await app.ops.install_outbox(sc.APP_DATABASE_NAME)
            assert isinstance(installed, perennial.OutboxInstalled), installed
            async with await psycopg.AsyncConnection.connect(app_db_url, autocommit=True) as conn:
                custom_row = await (
                    await conn.execute(
                        "SELECT to_regclass(%s) IS NOT NULL", (f'{sc.OUTBOX_SCHEMA}.perennial_app_outbox',)
                    )
                ).fetchone()
                public_row = await (
                    await conn.execute("SELECT to_regclass('public.perennial_app_outbox') IS NOT NULL")
                ).fetchone()
            assert custom_row == (True,), custom_row
            assert public_row == (False,), public_row

            async with await psycopg.AsyncConnection.connect(app_db_url) as conn:
                async with conn.transaction():
                    tx = app.transaction(conn, database=sc.APP_DATABASE_NAME)
                    oversize = await tx.after_commit.send(prog.echo, sc.Label(label='x' * sc.OVERSIZE_BYTES))
                    _deploy_refusal(oversize, perennial.DeployCode.VALUE_OVER_REGISTERED_LIMIT, 'reason of the oversized outbox send:')
                    raise psycopg.Rollback()

            codec_created = perennial.AsyncPerennial.create(
                prog.definitions,
                database=perennial.Database(url=scenario.url),
                worker=sc.worker('surface-codes-outbox-codec'),
                app_databases=(app_db,),
                value_codec=RefusingCodec(),
            )
            assert isinstance(codec_created, perennial.Ok), codec_created
            async with codec_created.value as app_codec:
                async with await psycopg.AsyncConnection.connect(app_db_url) as conn:
                    async with conn.transaction():
                        tx = app_codec.transaction(conn, database=sc.APP_DATABASE_NAME)
                        refused = await tx.after_commit.send(prog.echo, sc.Label(label='REFUSE_ME'))
                        _deploy_refusal(refused, perennial.DeployCode.VALUE_CODEC_REFUSED)
                        raise psycopg.Rollback()

            async with await psycopg.AsyncConnection.connect(app_db_url) as conn:
                async with conn.transaction():
                    tx = app.transaction(conn, database=sc.APP_DATABASE_NAME)
                    held = await tx.after_commit.send(prog.echo, sc.Label(label='schema-outbox'))
                    assert isinstance(held, perennial.SendHeld), held
            held_call = held.call

            async def relayed() -> perennial.AnyTaskRunRef | None:
                answer = await app.held_answer(held_call)
                return answer.run if isinstance(answer, perennial.Sent) else None

            run = await wait_until(relayed, bound=STEP_BOUND, what='the custom-schema outbox send relayed')
            end = await wait_for_end(app, run, bound=STEP_BOUND)
            assert end == perennial.Completed(sc.Done(label='schema-outbox')), end
        assert worker.terminate() == 0, worker.log_tail()
    finally:
        drop_temp_database(app_admin_url, app_db_name)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_absent_cluster_settings_refuses_send(scenario: Scenario) -> None:
    prog = sc.program()
    _ = scenario
    admin_url, db_name, temp_url = create_temp_database()
    try:
        worker = scenario.workers.start(
            LOCATOR, name='w-schema', env={ledger.DATABASE_URL_VARIABLE: temp_url}
        )
        async with open_app(prog.definitions, temp_url) as app:
            await live_worker_id(app, worker.pid)
        assert worker.terminate() == 0, worker.log_tail()

        async with await psycopg.AsyncConnection.connect(temp_url, autocommit=True) as conn:
            await conn.execute('DELETE FROM perennial.perennial_cluster_settings')

        async with open_app(prog.definitions, temp_url) as app:
            outcome = await app.send(prog.echo, sc.Label(label='no-cluster-settings'))
            _deploy_refusal(outcome, perennial.DeployCode.CLUSTER_SETTINGS_NOT_REGISTERED, 'reason of the send with no cluster settings:')
    finally:
        drop_temp_database(admin_url, db_name)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_surface_codes_graph_published_value_and_reused_child_loss(scenario: Scenario) -> None:
    prog = sc.program()
    worker = scenario.workers.start(ISOLATED_ONE_LOCATOR, name='w-iso-one')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)

        started = await when_range_open(lambda: app.start(prog.published_graph, sc.Label(label='pub')))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert end == perennial.Completed('graph:pub'), end
        seen = await app.wait_published(started.run, sc.BULK, max_wait=STEP_BOUND)
        assert isinstance(seen, perennial.Seen) and seen.value == 'graph:pub', seen

        warm = await when_range_open(lambda: app.send(prog.reused_warm, sc.Label(label='warm')))
        assert isinstance(warm, perennial.Sent), warm
        assert await wait_for_end(app, warm.run, bound=STEP_BOUND) == perennial.Completed(sc.Done(label='warm'))
        warm_starts = [s for s in ledger.body_starts(scenario.url, 'reused_warm') if s.key == 'warm']
        assert len(warm_starts) == 1, warm_starts

        victim = await when_range_open(lambda: app.send(prog.reused_isolated, sc.Label(label='victim')))
        assert isinstance(victim, perennial.Sent), victim

        async def victim_pid() -> int | None:
            starts = [s for s in ledger.body_starts(scenario.url, 'reused_isolated') if s.key == 'victim']
            return starts[0].pid if starts else None

        child_pid = await wait_until(victim_pid, bound=STEP_BOUND, what='the reused isolated child running')
        assert child_pid == warm_starts[0].pid, (child_pid, warm_starts[0].pid)
        os.kill(child_pid, signal.SIGKILL)

        lost = await wait_for_end(app, victim.run, bound=STEP_BOUND)
        assert isinstance(lost, perennial.NotCompleted), lost
        assert isinstance(lost.reason, perennial.BuiltInFailure), lost
        assert lost.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED, f'end of the attempt in a dead reused child: {lost}'
        await inv.check_no_stuck_run(app)
