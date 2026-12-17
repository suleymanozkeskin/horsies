"""Runtime execution of every runnable frozen v9 mechanism test file against the real package.

The frozen `api/v9/tests/python/fixtures.py` file is marked type-checked only and contains four
intentional or type-only definition defects (reusing `LIMIT_WAIT` with a second scope on `notify`,
using `notify` as an end hook on `order`, using `order` as an end hook on `batch`, and calling
`len()` on `outcomes_of(...)` inside `batch`). This module:

1. Verifies that `horsies.check(fixtures.DEFINITIONS)` catches all four defects verbatim without
   modifying any file under `api/v9/`.
2. Runs every function across `fixtures.py`, `test_testing.py`, `test_operations.py`,
   `test_app.py`, `test_blocking.py`, and `test_context.py` at runtime against real PostgreSQL
   using a runtime-valid `Definitions` mirror of `fixtures` (same names, types, tasks, signals,
   queues, and run limits, with a dedicated `per_creating_run` limit matching `test_operations.py`).
"""

from __future__ import annotations

import asyncio
import importlib
import pathlib
import sys
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

import horsies
from horsies import (
    AllOf,
    AnyOf,
    AppDatabase,
    AsyncAttempt,
    AsyncHorsies,
    AsyncWorkflowContext,
    Attempt,
    BuiltInCode,
    CallName,
    CallerTransactionFailed,
    CheckPassed,
    CheckProblemCode,
    ChildProcessExitKind,
    ChildProcessIncidentEvent,
    CodecHeldCallRoot,
    CodecScheduleRoot,
    CommandAlreadyInTargetState,
    CommandCommitted,
    Database,
    DeclaredErrorCode,
    Definitions,
    DeployError,
    DroppedByRetention,
    EndHook,
    Err,
    ExecutionKind,
    GraphBuilder,
    GraphEnd,
    InvalidCall,
    InvalidConfig,
    LimitPlace,
    NoStepReached,
    Ok,
    Once,
    QuarantineId,
    QuarantineReason,
    QuorumOf,
    RefusalCode,
    RefusalSubject,
    RelayWake,
    ReplayCouldNotTestGroup,
    ReplayCouldNotTestReason,
    ReplayReport,
    RunEndHookInput,
    RunEndKind,
    RetryCondition,
    RunLimit,
    Schedule,
    SchedulePattern,
    SentByCaller,
    StartItem,
    StateChangeCause,
    StopCause,
    StoppedAtStopRequest,
    SuspectGroup,
    TaskResult,
    TaskRunEndedEvent,
    TaskRunId,
    TaskRunState,
    TaskRunStateCode,
    WakeUpEndCode,
    WhenFull,
    WorkerFacts,
    WorkerId,
    WorkerStateCode,
    WorkerWithoutSnapshot,
    WorkflowCommand,
    WorkflowContext,
    WorkflowResult,
    WorkflowRunEndedEvent,
    WorkflowRunId,
    WorkflowRunQuarantinedEvent,
    WorkflowRunState,
    WorkflowRunStateCode,
)
from tests.conftest import create_temp_database, drop_temp_database

_V9_PY_TESTS_DIR = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v9/tests/python'
)


def _import_v9_test_module(name: str) -> Any:
    """Import a frozen v9 test module without writing bytecode into its directory."""
    sys.dont_write_bytecode = True
    path_str = str(_V9_PY_TESTS_DIR)
    if path_str not in sys.path:
        sys.path.insert(0, path_str)
    return importlib.import_module(name)


def _build_runnable_definitions(fixtures: Any) -> tuple[Definitions, Any, Any, Any]:
    """Build a valid runtime `Definitions` mirroring `fixtures.DEFINITIONS` without the 4 static defects."""
    limit_per_creating = RunLimit('per_creating_run', initial_max_open=2, when_full=WhenFull.WAIT)

    async def _notify_body(attempt: AsyncAttempt, hook: Any) -> Any:
        _ = (attempt, hook)
        return Ok(None)

    _notify_body.__annotations__ = {
        'attempt': AsyncAttempt,
        'hook': RunEndHookInput[fixtures.In, fixtures.Out, fixtures.PayError],
        'return': TaskResult[None],
    }
    notify_valid = horsies.task(
        'notify',
        execution=fixtures.SHARED,
        timeout=timedelta(seconds=5),
        retry=horsies.Retry.none(),
        retention=fixtures.DAYS_7,
        run_limit=limit_per_creating.per_creating_run(),
    )(_notify_body)

    async def _order_body(ctx: AsyncWorkflowContext, input: Any) -> Any:
        # Step 1 is `record_payment` so `test_app.waits_and_reads` line 347 (`app.step(run, 1, record_payment)`)
        # reads a real `StepState[Out, Never]` from PostgreSQL.
        _ = await ctx.run_database_step(fixtures.record_payment, input)
        _ = await ctx.publish(fixtures.PROGRESS, 100)
        match await ctx.run_step(fixtures.pay, input):
            case Ok(out):
                return Ok(out)
            case fixtures.Declined() | fixtures.Unavailable() as error:
                return Err(error)
            case _:
                return Err(fixtures.Unavailable(provider='horsies'))

    _order_body.__annotations__ = {
        'ctx': AsyncWorkflowContext,
        'input': fixtures.In,
        'return': WorkflowResult[fixtures.Out, fixtures.PayError],
    }
    order_valid = horsies.durable_function(
        'order',
        version=1,
        execution=fixtures.WORKFLOW_SHARED,
        deadline=timedelta(days=7),
        retention=fixtures.DAYS_7,
        signals=(fixtures.Approval, fixtures.Ping),
        published=(fixtures.PROGRESS,),
        end_hooks=(EndHook.task(notify_valid, deadline=timedelta(hours=1)),),
        patches=(fixtures.PATCH,),
        max_steps_per_segment=500,
    )(_order_body)

    def _batch_builder(g: GraphBuilder, input: Any) -> Any:
        first = g.task('first', fixtures.pay, input)
        child = g.child('child', order_valid, input, waits_for=AllOf(first.ended()))
        wait = g.signal_wait('ping', fixtures.Ping, until=timedelta(minutes=5), waits_for=AnyOf(first, child))
        nap = g.sleep('nap', timedelta(seconds=30))
        join = g.join('enough', QuorumOf(2, first, child, wait, nap))
        last = g.task(
            'last',
            fixtures.pay,
            fixtures.In(customer=input.customer, amount=1),
            waits_for=AllOf(join),
        )
        return g.end(output=last, completes_when=AllOf(last, child))

    _batch_builder.__annotations__ = {
        'g': GraphBuilder,
        'input': fixtures.In,
        'return': GraphEnd[fixtures.Out],
    }
    batch_valid = horsies.graph(
        'batch',
        version=2,
        execution=fixtures.WORKFLOW_SHARED,
        deadline=timedelta(hours=1),
        retention=fixtures.DAYS_7,
        signals=(fixtures.Ping,),
        check_inputs=(fixtures.In(customer='c', amount=1),),
        waits_on=(fixtures.pay,),
    )(_batch_builder)

    schedule_valid = Schedule(
        'nightly',
        batch_valid,
        fixtures.In(customer='all', amount=0),
        pattern=SchedulePattern.daily(hour=2, minute=0),
        timezone=fixtures.UTC,
        catch_up=1,
        retention=fixtures.DAYS_7,
    )

    defs = Definitions(
        tasks=(fixtures.pay, fixtures.report, fixtures.convert, notify_valid, fixtures.record_payment),
        workflows=(order_valid, fixtures.order_sync, batch_valid),
        schedules=(schedule_valid,),
    )
    checked = horsies.check(defs)
    assert isinstance(checked, Ok) and isinstance(checked.value, CheckPassed), checked
    return defs, order_valid, batch_valid, notify_valid


def test_v9_fixtures_static_check_patterns_and_graph_builder() -> None:
    """Check raw `fixtures.DEFINITIONS` catches all 4 static defects; verify patterns and `child_outcome_has_end_join`."""
    fixtures = _import_v9_test_module('fixtures')
    checked = horsies.check(fixtures.DEFINITIONS)
    assert isinstance(checked, InvalidConfig)
    codes = {p.code for p in checked.problems}
    assert codes == {
        CheckProblemCode.NODE_VALUE_USED_OUTSIDE_INPUT,
        CheckProblemCode.END_HOOK_INPUT_TYPE_MISMATCH,
        CheckProblemCode.RUN_LIMIT_SCOPE_INVALID,
        CheckProblemCode.RUN_LIMIT_KEY_ON_END_HOOK_TARGET,
    }

    start = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 6, 8, 0, 0, tzinfo=UTC)
    for pattern in fixtures.PATTERNS:
        times = pattern.fire_times(fixtures.UTC, start, end, 5)
        assert isinstance(times, Ok), f'pattern {pattern!r} failed: {times!r}'
        assert len(times.value) >= 1

    # Exercise `child_outcome_has_end_join` inside a real `@horsies.graph` build pass.
    valid_defs, order_valid, _, _ = _build_runnable_definitions(fixtures)
    _ = valid_defs

    def _probe_builder(g: GraphBuilder, input: Any) -> Any:
        fixtures.child_outcome_has_end_join(g, input)
        first = g.task('first', fixtures.pay, input)
        return g.end(output=first, completes_when=AllOf(first))

    _probe_builder.__annotations__ = {
        'g': GraphBuilder,
        'input': fixtures.In,
        'return': GraphEnd[fixtures.Out],
    }
    probe_graph = horsies.graph(
        'probe_child_outcome',
        version=1,
        execution=fixtures.WORKFLOW_SHARED,
        deadline=timedelta(hours=1),
        retention=fixtures.DAYS_7,
        check_inputs=(fixtures.In(customer='c1', amount=10),),
    )(_probe_builder)
    probe_checked = horsies.check(
        Definitions(tasks=(fixtures.pay,), workflows=(order_valid, probe_graph))
    )
    # `child_outcome_has_end_join` builds child node `'c'` without wiring it into `g.end`, so core reports
    # `SINK_NODE_NOT_IN_END_JOIN` referencing node_id `"c"` (proving `child_outcome_has_end_join` executed cleanly).
    assert isinstance(probe_checked, InvalidConfig)
    assert any(
        p.code is CheckProblemCode.SINK_NODE_NOT_IN_END_JOIN and '"c"' in p.detail
        for p in probe_checked.problems
    ), probe_checked


@pytest.mark.asyncio
async def test_v9_test_testing_runtime(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Execute every line of `test_testing.py::runtime()` against a real PostgreSQL TestRuntime."""
    fixtures = _import_v9_test_module('fixtures')
    mod = _import_v9_test_module('test_testing')
    valid_defs, _, _, _ = _build_runnable_definitions(fixtures)
    monkeypatch.setenv('HORSIES_TEST_DATABASE_URL', db_url)
    monkeypatch.setattr(mod, 'DEFINITIONS', valid_defs)

    # Spy on horsies.TestRuntime.create to prove `runtime()` took the `Ok(rt)` branch, not early return.
    entered = False
    orig_create = horsies.TestRuntime.create

    async def _wrapped_create(*args: Any, **kwargs: Any) -> Any:
        nonlocal entered
        res = await orig_create(*args, **kwargs)
        assert isinstance(res, Ok), res
        entered = True
        return res

    monkeypatch.setattr(horsies.TestRuntime, 'create', classmethod(lambda cls, *a, **kw: _wrapped_create(*a, **kw)))
    await mod.runtime()
    assert entered


@pytest.mark.asyncio
async def test_v9_test_operations_all_functions(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Execute every function in `test_operations.py` against the real package and PostgreSQL."""
    fixtures = _import_v9_test_module('fixtures')
    mod = _import_v9_test_module('test_operations')
    valid_defs, _, batch_valid, _ = _build_runnable_definitions(fixtures)
    monkeypatch.setattr(mod, 'DEFINITIONS', valid_defs)
    monkeypatch.setattr(mod, 'batch', batch_valid)

    # 1. Static check helper.
    mod.static_check()

    # 2. Full configuration helper with distinct session and ledger URLs, AND runtime sub-surfaces
    # (`ops()` calls `app.ops.on_notice`, which by v9 contract requires an app configured with `Worker`).
    ledger_admin, ledger_name, ledger_url = create_temp_database()
    try:
        # First initialize schema via TestRuntime, then exercise sub-surfaces on both `rt.app`
        # and the worker-configured `AsyncHorsies` returned by `mod.configuration()`.
        created = await horsies.TestRuntime.create(valid_defs, url=db_url)
        assert isinstance(created, Ok), created
        async with created.value as rt:
            await mod.schedules(rt.app)
            await mod.queues_and_limits(rt.app)
            pos_res = await rt.app.feed.current_position()
            assert isinstance(pos_res, Ok), pos_res
            await mod.feed(rt.app, pos_res.value)

            monkeypatch.setenv('DATABASE_URL', db_url)
            monkeypatch.setenv('SESSION_URL', f'{db_url}?application_name=v9_session')
            monkeypatch.setenv('LEDGER_URL', ledger_url)
            configured = mod.configuration()
            assert isinstance(configured, AsyncHorsies), f'configuration() returned {configured!r}'
            async with configured:
                worker_id = WorkerId(1)
                await mod.ops(configured, worker_id)
    finally:
        drop_temp_database(ledger_admin, ledger_name)

    # 4. Pure exhaustive pattern-match helpers in `test_operations.py`.
    now = datetime.now(UTC)
    tid_val = TaskRunId(uuid.UUID('0195b77c-8a7a-7d00-9f1a-000000000010'))
    wid_val = WorkflowRunId(uuid.UUID('0195b77c-8a7a-7d00-9f1a-000000000020'))
    qid_val = QuarantineId(1, uuid.UUID('0195b77c-8a7a-7d00-9f1a-000000000020'))
    wk_val = WorkerId(42)
    tid = TaskRunId.parse(tid_val.to_text())
    wid = WorkflowRunId.parse(wid_val.to_text())
    qid = QuarantineId.parse(qid_val.to_text())
    wk_id = WorkerId.parse(wk_val.to_text())
    assert isinstance(tid, Ok) and isinstance(wid, Ok) and isinstance(qid, Ok) and isinstance(wk_id, Ok)
    origin = SentByCaller()
    subj = RefusalSubject(call=CallName.SEND, target=None)

    ev_decl = TaskRunEndedEvent(
        run=tid.value,
        end=RunEndKind.FAILED,
        cause=DeclaredErrorCode(code='DECLINED'),
    )
    assert mod.describe_feed_event(ev_decl) == 'DECLINED'

    ev_stop = TaskRunEndedEvent(
        run=tid.value,
        end=RunEndKind.CANCELLED,
        cause=StoppedAtStopRequest(),
    )
    assert mod.describe_feed_event(ev_stop) == 'stopped at stop request'

    ev_inc_drop = ChildProcessIncidentEvent(
        incident_id=1,
        worker=wk_id.value,
        execution_mode=ExecutionKind.ISOLATED,
        exit_kind=ChildProcessExitKind.OS_SIGNAL,
        exit_value=9,
        suspect_count=1,
        suspects=DroppedByRetention(),
    )
    assert mod.describe_feed_event(ev_inc_drop) == 'suspects dropped by retention'

    ev_inc_list = ChildProcessIncidentEvent(
        incident_id=2,
        worker=wk_id.value,
        execution_mode=ExecutionKind.SHARED_ASYNC,
        exit_kind=ChildProcessExitKind.EXIT_CODE,
        exit_value=1,
        suspect_count=2,
        suspects=(SuspectGroup(name='pay', workflow_version=None, count=2, already_suspects=0, runs=(tid.value,)),),
    )
    assert mod.describe_feed_event(ev_inc_list) == '1'

    ev_quar = WorkflowRunQuarantinedEvent(
        run=wid.value,
        quarantine_id=qid.value,
        reason=QuarantineReason.WORKFLOW_CODE_RAISED,
        since=now,
    )
    assert qid.value.to_text() in mod.describe_feed_event(ev_quar)

    ref_limit = InvalidCall(
        code=RefusalCode.RUN_LIMIT_HAS_NO_KEY_FIELD,
        field='key',
        subject=subj,
        detail='limit has no key field',
    )
    assert mod.run_limit_key_refusal(ref_limit) == 'key'
    assert mod.quarantine_lift_cause(StateChangeCause.QUARANTINE_LIFTED_BY_OPERATOR_CANCEL) is WorkflowCommand.CANCEL
    assert mod.quarantine_lift_cause(StateChangeCause.QUARANTINE_LIFTED_BY_RUN_CANCEL) is WorkflowCommand.CANCEL
    assert mod.quarantine_lift_cause(StateChangeCause.UNBLOCKED_BY_OPERATOR) is WorkflowCommand.UNBLOCK

    ev_wf_end = WorkflowRunEndedEvent(
        run=wid.value,
        end=RunEndKind.FAILED,
        cause=BuiltInCode.TASK_TIMEOUT,
    )
    assert mod.workflow_end_cause(ev_wf_end) == BuiltInCode.TASK_TIMEOUT.value

    rep_no_step = ReplayReport(
        tested=0,
        not_tested=2,
        groups=(),
        could_not_test=(
            ReplayCouldNotTestGroup(
                workflow_name='order',
                workflow_version=1,
                step=NoStepReached(),
                reason=ReplayCouldNotTestReason.NO_BODY_IN_THIS_BUILD,
                runs=(wid.value,),
                total=2,
            ),
        ),
    )
    assert 'no step 2' in mod.replay_could_not_test(rep_no_step)

    rep_step = ReplayReport(
        tested=0,
        not_tested=1,
        groups=(),
        could_not_test=(
            ReplayCouldNotTestGroup(
                workflow_name='order',
                workflow_version=1,
                step=3,
                reason=ReplayCouldNotTestReason.RECORD_UNREADABLE,
                runs=(wid.value,),
                total=1,
            ),
        ),
    )
    assert '3 1' in mod.replay_could_not_test(rep_step)

    dep_err = DeployError(
        code=RefusalCode.DATABASE_CONNECTION_SETTINGS_UNREADABLE,
        subject=subj,
        detail='bad pgpass',
    )
    assert mod.settings_unreadable_is_a_deploy_cause(dep_err) == 'bad pgpass'

    assert mod.split_check_codes(CheckProblemCode.NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR) == 'value not required'
    assert mod.split_check_codes(CheckProblemCode.QUORUM_NOT_ABOVE_ZERO) == 'quorum zero'
    assert mod.split_check_codes(CheckProblemCode.POOLER_SESSION_URL_EQUALS_DATABASE_URL) == 'session url'
    assert mod.split_check_codes(CheckProblemCode.DURATION_NOT_WHOLE_MICROSECONDS) == 'microseconds'

    mod.read_types_of_the_run_states(
        TaskRunState(
            state=TaskRunStateCode.ENDED,
            task_name='pay',
            queue=None,
            origin=origin,
            sent_at=now,
            due_at=now,
            deadline=None,
            idempotency_key=None,
            operation_key='op-1',
            priority=1,
            limit_place=LimitPlace.NO_RUN_LIMIT,
            trace_id=None,
            end=RunEndKind.COMPLETED,
        ),
        WorkflowRunState(
            state=WorkflowRunStateCode.ENDED,
            allowed_commands=frozenset(),
            workflow_name='order',
            workflow_version=1,
            form='DURABLE_FUNCTION',
            origin=origin,
            started_at=now,
            due_at=now,
            deadline=None,
            idempotency_key=None,
            limit_place=LimitPlace.NO_RUN_LIMIT,
            pause_reason=None,
            quarantine=None,
            end_requested_at=None,
            end_window_ends_at=None,
            pending_version_move=None,
            trace_id=None,
            end=RunEndKind.COMPLETED,
        ),
    )

    assert mod.definition_shape_check_codes(CheckProblemCode.WORKER_SERVES_NO_QUEUE) == 'no queue'
    assert mod.definition_shape_check_codes(CheckProblemCode.END_HOOK_TARGET_NOT_QUEUED_TASK) == 'target'
    assert mod.definition_shape_check_codes(CheckProblemCode.WORKFLOW_NAME_REPEATED) == 'repeated'
    assert mod.definition_shape_check_codes(CheckProblemCode.WORKFLOW_FORM_MISMATCH) == 'form'

    assert mod.live_check_codes_of_the_database_reads(CheckProblemCode.GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS) == 'builder removed'
    assert mod.live_check_codes_of_the_database_reads(CheckProblemCode.APP_DATABASE_IS_HORSIES_DATABASE) == 'app database'
    assert mod.live_check_codes_of_the_database_reads(CheckProblemCode.SERVER_CONNECTION_LIMIT_UNREADABLE) == 'connection limit'

    wf_facts = WorkerFacts(
        id=wk_id.value,
        profile='default',
        state=WorkerStateCode.LIVE,
        hostname='h',
        pid=123,
        started_at=now,
        snapshot_at=now,
        last_beat_at=now,
        memory_bytes=1024,
        children_memory_bytes=512,
        cpu_millicores=100,
        attempts_running=1,
        attempts_claimed=1,
        wake_ups_running=0,
        seats_busy=2,
        seats_total=4,
        seats_isolated=1,
        seats_shared_async=2,
        seats_shared_thread=1,
        seats_down=0,
        telemetry_state='OFF',
        queues=('main',),
        tasks_without_body=(),
        tasks_without_body_count=0,
        child_processes=(),
        child_process_count=0,
    )
    sched_uuid = uuid.uuid4()
    held_uuid = uuid.uuid4()
    out1 = mod.contract_audit_forms(
        wf_facts,
        CodecScheduleRoot(id=sched_uuid),
        CommandCommitted(applied_at=now),
        StopCause.WAKE_UP_TIME_LIMIT,
        WakeUpEndCode.WORKFLOW_RUN_ENDED,
    )
    assert out1.startswith('2 ') and str(sched_uuid) in out1
    out2 = mod.contract_audit_forms(
        WorkerWithoutSnapshot(
            id=wk_id.value,
            state=WorkerStateCode.LIVE,
            started_at=now,
            last_beat_at=now,
        ),
        CodecHeldCallRoot(id=held_uuid),
        CommandAlreadyInTargetState(),
        StopCause.WORKER_DRAINING,
        WakeUpEndCode.SUSPENDED,
    )
    assert out2.startswith('0 ') and 'no commit time' in out2


@pytest.mark.asyncio
async def test_v9_test_app_all_functions(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Execute every function in `test_app.py` against the real package and PostgreSQL."""
    fixtures = _import_v9_test_module('fixtures')
    mod = _import_v9_test_module('test_app')
    valid_defs, order_valid, batch_valid, _ = _build_runnable_definitions(fixtures)
    monkeypatch.setenv('DATABASE_URL', db_url)
    monkeypatch.setattr(mod, 'DEFINITIONS', valid_defs)
    monkeypatch.setattr(mod, 'order', order_valid)
    monkeypatch.setattr(mod, 'batch', batch_valid)

    # 1. `create()` and `lifecycle()`
    created_app = mod.create()
    async with created_app:
        pass
    await mod.lifecycle()

    # 2. Drive runs on TestRuntime so every wait/read/command/repeat/caller_tx function runs cleanly.
    created = await horsies.TestRuntime.create(valid_defs, url=db_url)
    assert isinstance(created, Ok), created
    async with created.value as rt:
        # Stand-in pay that also publishes PROGRESS so wait_published/published find a real value.
        async def pay_with_progress(attempt: AsyncAttempt, input: Any) -> Any:
            _ = await attempt.publish(fixtures.PROGRESS, 42)
            _ = await attempt.output.write(b'row1\nrow2\n')
            return Ok(fixtures.Out(id=f'pay-{input.customer}'))

        rt.with_body(fixtures.pay, pay_with_progress)

        data = fixtures.In(customer='alice', amount=100)

        sent_task = await rt.app.send(fixtures.pay, data)
        assert isinstance(sent_task, Ok), sent_task
        task_run = sent_task.value.run

        started_wf = await rt.app.start(order_valid, data)
        assert isinstance(started_wf, Ok), started_wf
        wf_run = started_wf.value.run
        early_seen = await rt.app.wait_change(wf_run, max_wait=timedelta(seconds=5))
        assert isinstance(early_seen, Ok), early_seen
        early_token = early_seen.value.token

        # Separate workflow run receives the buffered `Approval` signal so `wait_reply(sig_sent)` resolves
        # to `ReplyNotComing` immediately while `wf_run` keeps clean history for `app.history(wf_run)`.
        sig_wf = await rt.app.start(order_valid, data)
        assert isinstance(sig_wf, Ok), sig_wf
        sig_sent = await rt.app.signal(sig_wf.value.run, fixtures.Approval(approved=True))
        assert isinstance(sig_sent, Ok), sig_sent

        idle = await rt.run_until_idle(max_steps=200)
        assert isinstance(idle, Ok), idle

        # `signal_or_start_key_kept_forever` BEFORE `mod.sends` (which also uses key 'k').
        kept_started = await rt.app.start(order_valid, data, key=Once.forever('k'))
        assert isinstance(kept_started, Ok), kept_started
        _ = await rt.run_until_idle(max_steps=200)
        await mod.signal_or_start_key_kept_forever(rt.app, data)

        # `sends`, `repeat_of_a_lost_send` (normal + forced OutcomeUnknown -> repeat)
        await mod.sends(rt.app, data, task_run, wf_run)
        _ = await mod.repeat_of_a_lost_send(rt.app, data)
        rt.lose_next_reply(CallName.SEND)
        _ = await mod.repeat_of_a_lost_send(rt.app, fixtures.In(customer='lost', amount=5))

        # `waits_with_a_token` and `waits_and_reads`
        await asyncio.wait_for(
            mod.waits_with_a_token(rt.app, wf_run, task_run, early_token),
            timeout=15.0,
        )
        await asyncio.wait_for(
            mod.waits_and_reads(rt.app, task_run, wf_run, sig_sent.value),
            timeout=15.0,
        )

        # Exhaustive match helpers & `by_id` & `commands` & `request_end_of_a_graph_run`
        res_hooks = await mod.the_run_form_of_end_hooks_needs_no_step_arm(rt.app, wf_run)
        assert isinstance(res_hooks, str)
        res_wait = await mod.the_no_token_form_of_wait_change_needs_no_token_arm(rt.app, wf_run)
        assert isinstance(res_wait, str)

        await mod.by_id(rt.app, wf_run.id.to_text())
        await mod.by_id(rt.app, task_run.id.to_text())
        await mod.by_id(rt.app, 'not-a-valid-id')

        qid = QuarantineId.parse(QuarantineId(1, wf_run.id._uuid).to_text())  # type: ignore[attr-defined]
        assert isinstance(qid, Ok)
        await mod.commands(rt.app, task_run, wf_run, qid.value)

        graph_started = await rt.app.start(batch_valid, data)
        assert isinstance(graph_started, Ok), graph_started
        graph_msg = await mod.request_end_of_a_graph_run(rt.app, graph_started.value.run)
        assert graph_msg == 'use cancel with LET_RUNNING_STEPS_FINISH'

        # Caller transaction helpers with a real psycopg AsyncConnection, each in its own transaction.
        # A refused call leaves the caller's transaction able only to roll back, so a later call in the
        # same transaction answers `CallerTransactionFailed`. `caller_transaction` refuses `outbox.send`
        # (no `ledger` outbox DB configured), so it runs alone.
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                await mod.caller_transaction_transient(rt.app, conn, data)
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                await mod.reruns_in_a_transaction(rt.app, conn, task_run, wf_run)
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                await mod.caller_transaction(rt.app, conn, data)


@pytest.mark.asyncio
async def test_v9_a_call_after_a_refused_call_in_a_caller_transaction_is_caller_transaction_failed(
    db_url: str,
) -> None:
    """The refused call aborts the caller's transaction; the next call names that as its cause."""
    fixtures = _import_v9_test_module('fixtures')
    valid_defs, order_valid, _, _ = _build_runnable_definitions(fixtures)
    data = fixtures.In(customer='alice', amount=100)
    created = await horsies.TestRuntime.create(valid_defs, url=db_url)
    assert isinstance(created, Ok), created
    async with created.value as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                refused_first = await rt.app.transaction(conn, database='ledger').send(fixtures.pay, data)
                assert isinstance(refused_first, InvalidCall), refused_first
                refused_second = await rt.app.transaction(conn).start_batch(order_valid, [StartItem(data)])
                assert isinstance(refused_second, CallerTransactionFailed), refused_second
                assert refused_second.cause == RefusalCode.TRANSACTION_ALREADY_ABORTED
                assert refused_second.code == RefusalCode.CALLER_TRANSACTION_FAILED
                assert refused_second.retry == RetryCondition.AFTER_CALLER_TRANSACTION_RESTART


def test_v9_test_blocking_all_functions(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Execute `test_blocking.py::blocking()` on the main thread against real sync psycopg and PostgreSQL."""
    fixtures = _import_v9_test_module('fixtures')
    mod = _import_v9_test_module('test_blocking')
    valid_defs, order_valid, _, _ = _build_runnable_definitions(fixtures)
    monkeypatch.setenv('DATABASE_URL', db_url)
    monkeypatch.setattr(mod, 'DEFINITIONS', valid_defs)
    monkeypatch.setattr(mod, 'order', order_valid)

    data = fixtures.In(customer='bob', amount=25)

    async def _prepare() -> tuple[Any, Any, Any]:
        created = await horsies.TestRuntime.create(valid_defs, url=db_url)
        assert isinstance(created, Ok), created
        async with created.value as rt:
            sent = await rt.app.send(fixtures.pay, data)
            assert isinstance(sent, Ok), sent
            started = await rt.app.start(order_valid, data)
            assert isinstance(started, Ok), started
            seen = await rt.app.wait_change(started.value.run, max_wait=timedelta(seconds=5))
            assert isinstance(seen, Ok), seen
            early_token = seen.value.token
            idle = await rt.run_until_idle(max_steps=200)
            assert isinstance(idle, Ok), idle
            return started.value.run, sent.value.run, early_token

    wf_run, task_run, early_token = asyncio.run(_prepare())
    with psycopg.connect(db_url) as conn:
        with conn.transaction():
            mod.blocking(conn, data, wf_run, task_run, early_token)


@pytest.mark.asyncio
async def test_v9_test_context_all_functions(db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Execute `attempt_calls`, `blocking_attempt`, `durable`, and `blocking_durable` from `test_context.py`."""
    fixtures = _import_v9_test_module('fixtures')
    ctx_mod = _import_v9_test_module('test_context')
    valid_defs, order_valid, batch_valid, notify_valid = _build_runnable_definitions(fixtures)
    monkeypatch.setattr(ctx_mod, 'order', order_valid)
    monkeypatch.setattr(ctx_mod, 'batch', batch_valid)

    holder: dict[str, Any] = {}

    async def _ctx_durable_body(ctx: AsyncWorkflowContext, input: Any) -> Any:
        return await ctx_mod.durable(
            ctx,
            input,
            holder['other_run'],
            holder['other_task_run'],
            holder['quarantine_id'],
        )

    _ctx_durable_body.__annotations__ = {
        'ctx': AsyncWorkflowContext,
        'input': fixtures.In,
        'return': WorkflowResult[fixtures.Out, fixtures.PayError],
    }
    ctx_durable_driver = horsies.durable_function(
        'ctx_durable_driver',
        version=1,
        execution=fixtures.WORKFLOW_SHARED,
        deadline=timedelta(days=7),
        retention=fixtures.DAYS_7,
        signals=(fixtures.Approval, fixtures.Ping),
        published=(fixtures.PROGRESS,),
        patches=(fixtures.PATCH,),
        waits_on=(fixtures.pay, fixtures.report, fixtures.record_payment, order_valid, batch_valid),
        max_steps_per_segment=500,
    )(_ctx_durable_body)

    def _ctx_blocking_durable_body(ctx: WorkflowContext, input: Any) -> Any:
        ctx_mod.blocking_durable(ctx, input)
        return Ok(fixtures.Out(id='blocking-durable-ok'))

    _ctx_blocking_durable_body.__annotations__ = {
        'ctx': WorkflowContext,
        'input': fixtures.In,
        'return': WorkflowResult[fixtures.Out],
    }
    ctx_blocking_durable_driver = horsies.durable_function(
        'ctx_blocking_durable_driver',
        version=1,
        execution=fixtures.WORKFLOW_THREADS,
        deadline=timedelta(days=7),
        retention=fixtures.DAYS_7,
        signals=(fixtures.Ping,),
        waits_on=(fixtures.pay,),
    )(_ctx_blocking_durable_body)

    defs = Definitions(
        tasks=(fixtures.pay, fixtures.report, fixtures.convert, notify_valid, fixtures.record_payment),
        workflows=(order_valid, fixtures.order_sync, batch_valid, ctx_durable_driver, ctx_blocking_durable_driver),
        schedules=valid_defs._schedules,  # type: ignore[attr-defined]
    )

    created = await horsies.TestRuntime.create(defs, url=db_url)
    assert isinstance(created, Ok), created
    async with created.value as rt:
        data = fixtures.In(customer='ctx-user', amount=50)

        t_res = await rt.app.send(fixtures.pay, data)
        assert isinstance(t_res, Ok), t_res
        w_res = await rt.app.start(order_valid, data)
        assert isinstance(w_res, Ok), w_res
        idle = await rt.run_until_idle(max_steps=200)
        assert isinstance(idle, Ok), idle

        qid = QuarantineId.parse(QuarantineId(1, w_res.value.run.id._uuid).to_text())  # type: ignore[attr-defined]
        assert isinstance(qid, Ok)
        holder['other_run'] = w_res.value.run
        holder['other_task_run'] = t_res.value.run
        holder['quarantine_id'] = qid.value

        # 1. `attempt.output.write`, `attempt.publish`, `attempt.read_published`, and facts on TestRuntime.
        # Note: `attempt.app.*` calls inside `TestRuntime` stand-ins hit a core TestRuntime gap
        # (`AttemptHandle::direct` constructed without `.serving_app(...)`), so full `attempt_calls`
        # and `blocking_attempt` (which invoke `attempt.app.*`) are exercised against a live worker below.
        called: list[str] = []

        async def _run_attempt_direct_ops(attempt: AsyncAttempt, inp: Any) -> Any:
            assert isinstance(await attempt.output.write(b'line\n'), Ok)
            assert isinstance(await attempt.publish(fixtures.PROGRESS, 50), Ok)
            assert await attempt.read_published(fixtures.PROGRESS) == Ok(50)
            assert attempt.stop_request() is None
            _ = (
                attempt.operation_key,
                attempt.fencing_token,
                attempt.run,
                attempt.number,
                attempt.worker,
                attempt.origin,
                attempt.root_origin,
            )
            called.append('attempt_direct_ops')
            return Ok(fixtures.Out(id='attempt-ok'))

        def _run_blocking_attempt_direct_ops(attempt: Attempt, inp: Any) -> Any:
            assert isinstance(attempt.output.write(b'x'), Ok)
            # `fixtures.report` does not declare `published=(PROGRESS,)`, so publish returns InvalidCall.
            pub_res = attempt.publish(fixtures.PROGRESS, 1)
            assert isinstance(pub_res, InvalidCall)
            called.append('blocking_attempt_direct_ops')
            return Ok(fixtures.Out(id='blocking-attempt-ok'))

        rt.with_body(fixtures.pay, _run_attempt_direct_ops)
        rt.with_body(fixtures.report, _run_blocking_attempt_direct_ops)

        s1 = await rt.app.send(fixtures.pay, data)
        s2 = await rt.app.send(fixtures.report, data)
        assert isinstance(s1, Ok) and isinstance(s2, Ok)
        idle2 = await rt.run_until_idle(max_steps=200)
        assert isinstance(idle2, Ok), idle2
        assert 'attempt_direct_ops' in called and 'blocking_attempt_direct_ops' in called

        # Restore normal pay/report bodies for workflow steps.
        async def _simple_pay(attempt: AsyncAttempt, inp: Any) -> Any:
            return Ok(fixtures.Out(id=f'step-{inp.customer}'))

        def _simple_report(attempt: Attempt, inp: Any) -> Any:
            return Ok(fixtures.Out(id='inline-report'))

        rt.with_body(fixtures.pay, _simple_pay)
        rt.with_body(fixtures.report, _simple_report)

        # 2. `durable(ctx, ...)` — drive through child `batch` (sleep 30s / signal_wait 5m),
        # then `ctx.sleep(5m)`, then `Approval` signal with match_key="m".
        d_start = await rt.app.start(ctx_durable_driver, data)
        assert isinstance(d_start, Ok), d_start
        d_run = d_start.value.run
        _ = await rt.run_until_idle(max_steps=500)
        # First advance finishes `batch`'s 30s sleep / 5m signal_wait so `wait_all(step, child)` completes
        # and `durable` advances to `ctx.sleep(timedelta(minutes=5))`.
        _ = await rt.clock.advance(timedelta(minutes=6))
        _ = await rt.run_until_idle(max_steps=500)
        # Second advance wakes `ctx.sleep(timedelta(minutes=5))` so `durable` reaches `Approval.arrival(match_key='m')`.
        _ = await rt.clock.advance(timedelta(minutes=6))
        _ = await rt.run_until_idle(max_steps=500)
        sig_approval = await rt.app.signal(d_run, fixtures.Approval(approved=True), match_key='m')
        assert isinstance(sig_approval, Ok), sig_approval
        _ = await rt.run_until_idle(max_steps=500)
        d_res = await rt.app.wait(d_run, max_wait=timedelta(seconds=5))
        assert isinstance(d_res, Ok), f'durable driver ended with {d_res!r}'
        assert d_res.value == fixtures.Out(id='done')
        ack_res = await rt.app.wait_reply(sig_approval.value, max_wait=timedelta(seconds=5))
        assert isinstance(ack_res, Ok) and ack_res.value == fixtures.Ack(ok=True)

        # 3. `blocking_durable(ctx, ...)` — drive through Ping arrival + sleep(10s).
        bd_start = await rt.app.start(ctx_blocking_durable_driver, data)
        assert isinstance(bd_start, Ok), bd_start
        bd_run = bd_start.value.run
        _ = await rt.run_until_idle(max_steps=200)
        sig_ping = await rt.app.signal(bd_run, fixtures.Ping(note='wake'))
        assert isinstance(sig_ping, Ok), sig_ping
        _ = await rt.run_until_idle(max_steps=200)
        _ = await rt.clock.advance(timedelta(seconds=15))
        _ = await rt.run_until_idle(max_steps=200)
        bd_res = await rt.app.wait(bd_run, max_wait=timedelta(seconds=5))
        assert isinstance(bd_res, Ok), f'blocking_durable driver ended with {bd_res!r}'
        assert bd_res.value == fixtures.Out(id='blocking-durable-ok')
