"""Tests of the refusal matrix: generated valid and nearby invalid values of each supported type at each boundary."""

from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Callable, Iterator
from datetime import timedelta
from typing import Any, Never, cast
from zoneinfo import ZoneInfo

import psycopg
import pytest

import perennial
from perennial.core.codec import encode_value
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.generated import refusal_matrix as rm
from tests.ss_support import uuid_of

SECONDS = timedelta(seconds=1)
KIND_IDS = [kind.name for kind in rm.KINDS]
Body = Callable[[perennial.AsyncAttempt, Any], Awaitable[perennial.TaskResult[Any]]]
type MatrixTask = perennial.Task[Any, Any, Never]
"""A task of a generated value kind: its annotations carry the types, so a type checker knows none of them."""
type MatrixGraph = perennial.Graph[Any, Any]
"""A graph of a generated value kind, as `MatrixTask`."""
type MatrixRun = perennial.TaskRunRef[Any, Any, Never]
"""A run of a `MatrixTask`."""


# SAFETY: input_type and output_type are Python type expressions of the generated value kind; the annotations carry them to the core check.
def _task(name: str, input_type: object, output_type: object, body: Body) -> MatrixTask:
    # SAFETY: the checker calls the body with the decoded value of the generated Python type, so the runner accepts Any.
    async def runner(attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[Any]:
        return await body(attempt, value)

    runner.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': input_type, 'return': perennial.TaskResult[output_type]}
    return perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=10 * SECONDS,
        cancel_grace=SECONDS,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
    )(runner)


def _echo_task(kind: rm.ValueKind) -> MatrixTask:
    # SAFETY: the checker calls the body with a decoded value of the generated Python type, so the body accepts Any.
    async def body(_attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[Any]:
        return perennial.Ok(value)

    return _task(f'rm_echo_{kind.name.replace("-", "_")}', kind.python_type, kind.python_type, body)


def _return_task(kind: rm.ValueKind, samples: tuple[rm.InvalidSample, ...]) -> MatrixTask:
    values = tuple(sample.value for sample in samples)

    # SAFETY: the checker calls the body with a decoded selector of the generated type, so the body accepts Any.
    async def body(_attempt: perennial.AsyncAttempt, selector: Any) -> perennial.TaskResult[Any]:
        return perennial.Ok(values[selector.n])

    return _task(f'rm_return_{kind.name.replace("-", "_")}', rm.Selector, kind.python_type, body)


# SAFETY: output_type is a Python type expression of the generated value kind and value is one of its matrix values, passed to the core codec check.
def _deploy_task(kind: rm.ValueKind, name: str, output_type: object, value: object) -> MatrixTask:
    # SAFETY: the checker calls the body with a decoded selector of the generated type, so the body accepts Any.
    async def body(_attempt: perennial.AsyncAttempt, selector: Any) -> perennial.TaskResult[Any]:
        _ = selector
        return perennial.Ok(value)

    return _task(name, rm.Selector, output_type, body)


# SAFETY: check_input and static_inputs are generated matrix values of the kind's Python type, and the builder annotations carry the generated types to the core check.
def _graph(
    name: str,
    kind: rm.ValueKind,
    check_input: object,
    static_inputs: tuple[object, ...],
    task: MatrixTask,
) -> MatrixGraph:
    # SAFETY: data is the generated check input of the kind's Python type, read by the builder and annotated on `build` below.
    def build(g: perennial.GraphBuilder, data: object) -> perennial.GraphEnd[Any]:
        _ = data
        previous: perennial.WorkNode[Any, Never] | None = None
        for index, static in enumerate(static_inputs):
            previous = g.task(f'n{index}', task, static)
        assert previous is not None
        return g.end(output=previous, completes_when=perennial.AllOf(previous))

    build.__annotations__ = {'g': perennial.GraphBuilder, 'data': kind.python_type, 'return': perennial.GraphEnd[kind.python_type]}
    return perennial.graph(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=perennial.Retention.days(1),
        check_inputs=(check_input,),
    )(build)


@perennial.signal('rm_refusal_int_signal', buffer_limit=4)
@dataclasses.dataclass(frozen=True, slots=True)
class _IntSignal(perennial.Signal[int]):
    count: int


@perennial.durable_function(
    'rm_refusal_signal_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
    signals=(_IntSignal,),
)
async def _signal_flow(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    match await ctx.wait(_IntSignal.arrival(), until=timedelta(minutes=1)):
        case perennial.SignalReceived():
            return perennial.Ok(value)
        case _:
            return perennial.Ok(value)


def _bound_graph(name: str, kind: rm.ValueKind, task: MatrixTask) -> MatrixGraph:
    # SAFETY: data is a generated check input of the kind's Python type, annotated on `build` below.
    def build(g: perennial.GraphBuilder, data: object) -> perennial.GraphEnd[Any]:
        node = g.task('n0', task, data)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    build.__annotations__ = {'g': perennial.GraphBuilder, 'data': kind.python_type, 'return': perennial.GraphEnd[kind.python_type]}
    return perennial.graph(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=perennial.Retention.days(1),
        check_inputs=(kind.valid[0],),
    )(build)


def _bad_signal() -> _IntSignal:
    # SAFETY: the int signal is given a text value on purpose by the refusal matrix; the check must refuse it.
    return _IntSignal(count=cast('Any', 'not-an-int'))


# SAFETY: input_value is a generated matrix value of the task input's Python type, passed through to the schedule input codec check.
def _schedule(name: str, task: MatrixTask, input_value: object) -> perennial.Schedule:
    return perennial.Schedule(
        name,
        target=task,
        input=input_value,
        pattern=perennial.SchedulePattern.daily(hour=1, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )


# SAFETY: error is the Err payload of `check`, checked with isinstance before its problems are read.
def _problem_codes(error: object) -> set[str]:
    assert isinstance(error, perennial.InvalidConfig), error
    return {problem.code.value for problem in error.problems}


def _check_codes(definitions: perennial.Definitions) -> tuple[str, set[str]]:
    checked = perennial.check(definitions)
    if isinstance(checked, perennial.Ok):
        return 'ok', set()
    assert isinstance(checked, perennial.Err), checked
    return 'err', _problem_codes(checked.error)


def _created_codes(definitions: perennial.Definitions, url: str, *, stored_limit: int | None = None) -> tuple[str, set[str]]:
    worker = None
    if stored_limit is not None:
        definitions = perennial.Definitions(
            tasks=definitions._tasks,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
            workflows=definitions._workflows,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
            schedules=definitions._schedules,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
            cluster=perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(stored_limit)),
        )
        worker = perennial.Worker(
            'rm-worker',
            shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECONDS),
            workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3),
        )
    created = perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=url), worker=worker)
    if isinstance(created, perennial.Ok):
        return 'ok', set()
    assert isinstance(created, perennial.Err), created
    return 'err', _problem_codes(created.error)


async def _open(definitions: perennial.Definitions, url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(definitions, url=url)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _row_count(url: str) -> int:
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        cursor = await conn.execute('SELECT count(*) FROM perennial.perennial_task_runs')
        row = await cursor.fetchone()
    assert row is not None
    return int(row[0])


async def _run_counts(url: str) -> tuple[int, int]:
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        task_cursor = await conn.execute('SELECT count(*) FROM perennial.perennial_task_runs')
        task_row = await task_cursor.fetchone()
        flow_cursor = await conn.execute('SELECT count(*) FROM perennial.perennial_workflow_runs')
        flow_row = await flow_cursor.fetchone()
    assert task_row is not None and flow_row is not None
    return int(task_row[0]), int(flow_row[0])


async def _live_problems(app: perennial.AsyncPerennial) -> tuple[perennial.ConfigProblem, ...]:
    outcome = await app.ops.check_live()
    if isinstance(outcome, perennial.LiveCheckPassed):
        return ()
    assert isinstance(outcome, perennial.LiveCheckReport), outcome
    return (*outcome.problems, *outcome.findings)


@pytest.fixture(scope='module')
def database_url() -> Iterator[str]:
    admin_url, name, url = create_temp_database()
    try:
        yield url
    finally:
        drop_temp_database(admin_url, name)


def test_every_matrix_code_is_in_the_model_catalog() -> None:
    missing = set(rm.MATRIX_CODES) - rm.catalog_codes()
    assert missing == set()


@pytest.mark.asyncio
async def test_every_value_kind_round_trips_at_send_and_read(database_url: str) -> None:
    tasks = tuple(_echo_task(kind) for kind in rm.KINDS)
    runtime = await _open(perennial.Definitions(tasks=tasks), database_url)
    async with runtime:
        sent: list[tuple[rm.ValueKind, MatrixRun]] = []
        for kind, task in zip(rm.KINDS, tasks, strict=True):
            outcome = await runtime.app.send(task, kind.valid[0])
            assert isinstance(outcome, perennial.Sent), (kind.name, outcome)
            sent.append((kind, outcome.run))
        idle = await runtime.run_until_idle(max_items=5_000)
        assert isinstance(idle, perennial.Ok), idle
        for kind, run in sent:
            found = await runtime.app.input(run)
            assert found == perennial.Found(kind.valid[0]), (kind.name, found)
            ended = await runtime.app.wait(run, max_wait=10 * SECONDS)
            assert ended == perennial.Completed(kind.valid[0]), (kind.name, ended)


@pytest.mark.asyncio
async def test_every_unencodable_value_is_refused_at_send_and_writes_nothing(database_url: str) -> None:
    tasks = {kind.name: _echo_task(kind) for kind in rm.KINDS}
    runtime = await _open(perennial.Definitions(tasks=tuple(tasks.values())), database_url)
    async with runtime:
        before = await _row_count(database_url)
        for kind in rm.KINDS:
            for sample in kind.unencodable:
                outcome = await runtime.app.send(tasks[kind.name], sample.value)
                assert isinstance(outcome, perennial.NotSent), (kind.name, sample.label, outcome)
                assert isinstance(outcome.reason, perennial.InvalidCall), outcome.reason
                assert outcome.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, (kind.name, sample.label, outcome.reason)
        assert await _row_count(database_url) == before


@pytest.mark.parametrize('kind', rm.KINDS, ids=KIND_IDS)
@pytest.mark.asyncio
async def test_a_misfit_input_is_refused_at_send_and_writes_nothing(kind: rm.ValueKind, database_url: str) -> None:
    task = _echo_task(kind)
    runtime = await _open(perennial.Definitions(tasks=(task,)), database_url)
    async with runtime:
        before = await _row_count(database_url)
        outcome = await runtime.app.send(task, kind.misfits[0].value)
        assert isinstance(outcome, perennial.NotSent), outcome
        assert isinstance(outcome.reason, perennial.InvalidCall), outcome.reason
        assert outcome.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, outcome.reason
        assert await _row_count(database_url) == before


@pytest.mark.asyncio
async def test_a_misfit_start_is_refused_and_writes_nothing(database_url: str) -> None:
    kind = rm.KINDS_BY_NAME['int']
    task = _echo_task(kind)
    flow = _bound_graph('rm_start_bad_type_flow', kind, task)
    runtime = await _open(perennial.Definitions(tasks=(task,), workflows=(flow,)), database_url)
    async with runtime:
        before = await _run_counts(database_url)
        outcome = await runtime.app.start(flow, kind.misfits[0].value)
        assert isinstance(outcome, perennial.NotStarted), outcome
        assert isinstance(outcome.reason, perennial.InvalidCall), outcome.reason
        assert outcome.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, outcome.reason
        assert await _run_counts(database_url) == before


def _assert_first_item_refused(reason: perennial.Reason) -> None:
    """The batch names its item 0, and the check of that item is the refused input."""
    assert isinstance(reason, perennial.BatchItemRefused), reason
    assert reason.item == 0, reason
    assert reason.cause.code is perennial.InvalidCallCode.INPUT_REFUSED, reason
    assert reason.cause.field == 'input', reason


@pytest.mark.asyncio
async def test_a_misfit_send_batch_item_is_refused_and_writes_nothing(database_url: str) -> None:
    kind = rm.KINDS_BY_NAME['int']
    task = _echo_task(kind)
    runtime = await _open(perennial.Definitions(tasks=(task,)), database_url)
    async with runtime:
        before = await _run_counts(database_url)
        outcome = await runtime.app.send_batch(task, (perennial.SendItem(kind.misfits[0].value),))
        assert isinstance(outcome, perennial.NotSent), outcome
        _assert_first_item_refused(outcome.reason)
        assert await _run_counts(database_url) == before


@pytest.mark.asyncio
async def test_a_misfit_start_batch_item_is_refused_and_writes_nothing(database_url: str) -> None:
    kind = rm.KINDS_BY_NAME['int']
    task = _echo_task(kind)
    flow = _bound_graph('rm_start_batch_bad_type_flow', kind, task)
    runtime = await _open(perennial.Definitions(tasks=(task,), workflows=(flow,)), database_url)
    async with runtime:
        before = await _run_counts(database_url)
        outcome = await runtime.app.start_batch(flow, (perennial.StartItem(kind.misfits[0].value),))
        assert isinstance(outcome, perennial.NotStarted), outcome
        _assert_first_item_refused(outcome.reason)
        assert await _run_counts(database_url) == before


@pytest.mark.asyncio
async def test_a_misfit_signal_payload_is_refused_and_writes_nothing(database_url: str) -> None:
    runtime = await _open(perennial.Definitions(workflows=(_signal_flow,)), database_url)
    async with runtime:
        started = await runtime.app.start(_signal_flow, 1)
        assert isinstance(started, perennial.Started), started
        idle = await runtime.run_until_idle(max_items=1_000)
        assert isinstance(idle, perennial.Ok), idle
        before = await _run_counts(database_url)
        bad = _bad_signal()
        outcome = await runtime.app.signal(started.run, bad)
        assert isinstance(outcome, perennial.NotSignaled), outcome
        assert isinstance(outcome.reason, perennial.InvalidCall), outcome.reason
        assert outcome.reason.code is perennial.InvalidCallCode.PAYLOAD_REFUSED, outcome.reason
        sos = await runtime.app.signal_or_start(
            _signal_flow, 1, bad, key=perennial.Once('rm-bad-signal-or-start', keep=timedelta(days=1)), dedup_key='rm-bad'
        )
        assert isinstance(sos, perennial.NotSignaledOrStarted), sos
        assert isinstance(sos.reason, perennial.InvalidCall), sos.reason
        assert sos.reason.code is perennial.InvalidCallCode.PAYLOAD_REFUSED, sos.reason
        assert await _run_counts(database_url) == before


@pytest.mark.asyncio
async def test_a_misfit_caller_transaction_call_is_refused_and_writes_nothing(database_url: str) -> None:
    kind = rm.KINDS_BY_NAME['int']
    task = _echo_task(kind)
    flow = _bound_graph('rm_tx_bad_type_flow', kind, task)
    runtime = await _open(perennial.Definitions(tasks=(task,), workflows=(flow, _signal_flow)), database_url)
    async with runtime:
        started = await runtime.app.start(_signal_flow, 1)
        assert isinstance(started, perennial.Started), started
        idle = await runtime.run_until_idle(max_items=1_000)
        assert isinstance(idle, perennial.Ok), idle
        before = await _run_counts(database_url)
        bad = kind.misfits[0].value
        async with await psycopg.AsyncConnection.connect(database_url) as conn:
            async with conn.transaction():
                tx = runtime.app.transaction(conn)
                sent = await tx.now.send(task, bad)
                assert isinstance(sent, perennial.NotSent), sent
                assert isinstance(sent.reason, perennial.InvalidCall), sent.reason
                assert sent.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, sent.reason
                started_bad = await tx.now.start(flow, bad)
                assert isinstance(started_bad, perennial.NotStarted), started_bad
                assert isinstance(started_bad.reason, perennial.InvalidCall), started_bad.reason
                assert started_bad.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, started_bad.reason
                sent_batch = await tx.now.send_batch(task, (perennial.SendItem(bad),))
                assert isinstance(sent_batch, perennial.NotSent), sent_batch
                _assert_first_item_refused(sent_batch.reason)
                started_batch = await tx.now.start_batch(flow, (perennial.StartItem(bad),))
                assert isinstance(started_batch, perennial.NotStarted), started_batch
                _assert_first_item_refused(started_batch.reason)
                signaled = await tx.after_commit.signal(started.run, _bad_signal())
                assert isinstance(signaled, perennial.NotSignaled), signaled
                assert isinstance(signaled.reason, perennial.InvalidCall), signaled.reason
                assert signaled.reason.code is perennial.InvalidCallCode.PAYLOAD_REFUSED, signaled.reason
        assert await _run_counts(database_url) == before


@pytest.mark.asyncio
async def test_a_misfit_outbox_call_is_refused_and_writes_nothing(database_url: str) -> None:
    kind = rm.KINDS_BY_NAME['int']
    task = _echo_task(kind)
    flow = _bound_graph('rm_outbox_bad_type_flow', kind, task)
    runtime = await _open(perennial.Definitions(tasks=(task,), workflows=(flow, _signal_flow)), database_url)
    async with runtime:
        started = await runtime.app.start(_signal_flow, 1)
        assert isinstance(started, perennial.Started), started
        idle = await runtime.run_until_idle(max_items=1_000)
        assert isinstance(idle, perennial.Ok), idle
        before = await _run_counts(database_url)
        bad = kind.misfits[0].value
        async with await psycopg.AsyncConnection.connect(database_url) as conn:
            async with conn.transaction():
                tx = runtime.app.transaction(conn, database='app')
                sent = await tx.after_commit.send(task, bad)
                assert isinstance(sent, perennial.NotSent), sent
                assert isinstance(sent.reason, perennial.InvalidCall), sent.reason
                assert sent.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, sent.reason
                started_bad = await tx.after_commit.start(flow, bad)
                assert isinstance(started_bad, perennial.NotStarted), started_bad
                assert isinstance(started_bad.reason, perennial.InvalidCall), started_bad.reason
                assert started_bad.reason.code is perennial.InvalidCallCode.INPUT_REFUSED, started_bad.reason
                signaled = await tx.after_commit.signal(started.run, _bad_signal())
                assert isinstance(signaled, perennial.NotSignaled), signaled
                assert isinstance(signaled.reason, perennial.InvalidCall), signaled.reason
                assert signaled.reason.code is perennial.InvalidCallCode.PAYLOAD_REFUSED, signaled.reason
        assert await _run_counts(database_url) == before


@pytest.mark.asyncio
async def test_every_misfit_or_unencodable_return_ends_with_the_code_of_its_fault_and_stores_nothing(
    database_url: str,
) -> None:
    tasks: list[MatrixTask] = []
    samples: dict[str, tuple[rm.InvalidSample, ...]] = {
        kind.name: (*kind.unencodable, *kind.misfits) for kind in rm.KINDS
    }
    for kind in rm.KINDS:
        tasks.append(_return_task(kind, samples[kind.name]))
    runtime = await _open(perennial.Definitions(tasks=tuple(tasks)), database_url)
    async with runtime:
        runs: list[tuple[str, str, MatrixRun]] = []
        for kind, task in zip(rm.KINDS, tasks, strict=True):
            for index, sample in enumerate(samples[kind.name]):
                sent = await runtime.app.send(task, rm.Selector(n=index))
                assert isinstance(sent, perennial.Sent), (kind.name, sample.label, sent)
                runs.append((kind.name, sample.label, sent.run))
        idle = await runtime.run_until_idle(max_items=5_000)
        assert isinstance(idle, perennial.Ok), idle
        for name, label, run in runs:
            ended = await runtime.app.wait(run, max_wait=10 * SECONDS)
            assert isinstance(ended, perennial.NotCompleted), (name, label, ended)
            assert isinstance(ended.reason, perennial.BuiltInFailure), (name, label, ended.reason)
            expected = (
                perennial.BuiltInCode.RETURN_VALUE_NOT_STORABLE
                if label in rm.OF_THE_TYPE_WITH_NO_STORED_FORM
                else perennial.BuiltInCode.RETURN_TYPE_MISMATCH
            )
            assert ended.reason.code is expected, (name, label, ended.reason)
        ids = [uuid_of(run) for _, _, run in runs]
        async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as conn:
            cursor = await conn.execute(
                'SELECT count(*) FROM perennial.perennial_task_run_ends e '
                'JOIN perennial.perennial_task_runs r ON r.id = e.task_run_id '
                'WHERE r.id = ANY(%s) AND e.result IS NOT NULL',
                (ids,),
            )
            row = await cursor.fetchone()
        assert row is not None and int(row[0]) == 0


@pytest.mark.asyncio
async def test_every_misfit_stored_input_ends_as_stored_input_unreadable_and_reads_as_run_value_unreadable(
    database_url: str,
) -> None:
    tasks = tuple(_echo_task(kind) for kind in rm.KINDS)
    runtime = await _open(perennial.Definitions(tasks=tasks), database_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        runs: list[tuple[rm.ValueKind, MatrixRun]] = []
        for kind, task in zip(rm.KINDS, tasks, strict=True):
            sent = await runtime.app.send(task, kind.valid[0])
            assert isinstance(sent, perennial.Sent), (kind.name, sent)
            runs.append((kind, sent.run))
        async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as conn:
            for kind, run in runs:
                await conn.execute(
                    'UPDATE perennial.perennial_task_runs SET input = %s WHERE id = %s',
                    (rm.stored_bytes(kind.misfits[0].value), uuid_of(run)),
                )
        assert isinstance(await runtime.app.queues.resume('default', reason='go'), perennial.Applied)
        idle = await runtime.run_until_idle(max_items=5_000)
        assert isinstance(idle, perennial.Ok), idle
        for kind, run in runs:
            read = await runtime.app.input(run)
            assert isinstance(read, perennial.NotRead), (kind.name, read)
            assert isinstance(read.reason, perennial.DeployError), (kind.name, read.reason)
            assert read.reason.code is perennial.DeployCode.RUN_VALUE_UNREADABLE, (kind.name, read.reason)
            ended = await runtime.app.wait(run, max_wait=10 * SECONDS)
            assert isinstance(ended, perennial.NotCompleted), (kind.name, ended)
            assert isinstance(ended.reason, perennial.BuiltInFailure), (kind.name, ended.reason)
            assert ended.reason.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE, (kind.name, ended.reason)


@pytest.mark.asyncio
async def test_a_stored_value_with_an_unknown_codec_header_reads_as_value_codec_refused(database_url: str) -> None:
    task = _echo_task(rm.KINDS_BY_NAME['int'])
    runtime = await _open(perennial.Definitions(tasks=(task,)), database_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        sent = await runtime.app.send(task, 1)
        assert isinstance(sent, perennial.Sent), sent
        async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as conn:
            await conn.execute(
                'UPDATE perennial.perennial_task_runs SET input = %s WHERE id = %s',
                (b'\x071', uuid_of(sent.run)),
            )
        assert isinstance(await runtime.app.queues.resume('default', reason='go'), perennial.Applied)
        read = await runtime.app.input(sent.run)
    assert isinstance(read, perennial.NotRead), read
    assert isinstance(read.reason, perennial.DeployError), read.reason
    assert read.reason.code is perennial.DeployCode.VALUE_CODEC_REFUSED, read.reason


@pytest.mark.asyncio
async def test_a_value_above_the_registered_stored_limit_is_refused_at_send_without_a_write(database_url: str) -> None:
    text = _echo_task(rm.KINDS_BY_NAME['text'])
    runtime = await _open(perennial.Definitions(tasks=(text,)), database_url)
    async with runtime:
        before = await _row_count(database_url)
        outcome = await runtime.app.send(text, 'a' * 8_388_608)
        assert isinstance(outcome, perennial.NotSent), outcome
        assert isinstance(outcome.reason, perennial.DeployError), outcome.reason
        assert outcome.reason.code is perennial.DeployCode.VALUE_OVER_REGISTERED_LIMIT, outcome.reason
        assert await _row_count(database_url) == before


@pytest.mark.asyncio
async def test_a_result_above_the_registered_stored_limit_ends_as_result_too_large_without_a_stored_result(
    database_url: str,
) -> None:
    # SAFETY: the runtime calls the body with a decoded int value of the task input, so the body accepts Any.
    async def body(_attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[Any]:
        _ = value
        return perennial.Ok('a' * 8_388_608)

    task = _task('rm_return_too_large', int, str, body)
    runtime = await _open(perennial.Definitions(tasks=(task,)), database_url)
    async with runtime:
        sent = await runtime.app.send(task, 1)
        assert isinstance(sent, perennial.Sent), sent
        idle = await runtime.run_until_idle(max_items=200)
        assert isinstance(idle, perennial.Ok), idle
        ended = await runtime.app.wait(sent.run, max_wait=10 * SECONDS)
        assert isinstance(ended, perennial.NotCompleted), ended
        assert isinstance(ended.reason, perennial.BuiltInFailure), ended.reason
        assert ended.reason.code is perennial.BuiltInCode.RESULT_TOO_LARGE, ended.reason
        async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as conn:
            cursor = await conn.execute(
                'SELECT result FROM perennial.perennial_task_run_ends e '
                'JOIN perennial.perennial_task_runs r ON r.id = e.task_run_id WHERE r.id = %s',
                (uuid_of(sent.run),),
            )
            row = await cursor.fetchone()
        assert row is not None and row[0] is None, row


@pytest.mark.parametrize('kind', rm.KINDS, ids=KIND_IDS)
@pytest.mark.parametrize('sample_index', [0, 1], ids=['first-misfit', 'second-misfit'])
def test_a_schedule_input_that_does_not_fit_is_refused_at_definition(
    kind: rm.ValueKind, sample_index: int, database_url: str
) -> None:
    task = _echo_task(kind)
    misfits = kind.misfits
    sample = misfits[sample_index % len(misfits)]
    valid = _schedule(f'rm_sched_{kind.name}_ok', task, kind.valid[0])
    valid_status, valid_codes = _check_codes(perennial.Definitions(tasks=(task,), schedules=perennial.ScheduleSet('test', (valid,))))
    assert (valid_status, valid_codes) == ('ok', set()), kind.name
    bad = _schedule(f'rm_sched_{kind.name}_bad', task, sample.value)
    status, codes = _check_codes(perennial.Definitions(tasks=(task,), schedules=perennial.ScheduleSet('test', (bad,))))
    assert (status, codes) == ('err', {rm.SCHEDULE_INPUT_DOES_NOT_FIT}), (kind.name, sample.label)
    created, created_codes = _created_codes(perennial.Definitions(tasks=(task,), schedules=perennial.ScheduleSet('test', (bad,))), database_url)
    assert (created, created_codes) == ('err', {rm.SCHEDULE_INPUT_DOES_NOT_FIT}), (kind.name, sample.label)


@pytest.mark.asyncio
async def test_a_schedule_input_with_an_unencodable_value_is_refused_at_definition(database_url: str) -> None:
    for kind in rm.KINDS:
        for sample in kind.unencodable:
            task = _echo_task(kind)
            bad = _schedule(f'rm_sched_u_{kind.name}', task, sample.value)
            status, codes = _check_codes(perennial.Definitions(tasks=(task,), schedules=perennial.ScheduleSet('test', (bad,))))
            assert (status, codes) == ('err', {rm.SCHEDULE_INPUT_DOES_NOT_FIT}), (kind.name, sample.label)
            created, created_codes = _created_codes(perennial.Definitions(tasks=(task,), schedules=perennial.ScheduleSet('test', (bad,))), database_url)
            assert (created, created_codes) == ('err', {rm.SCHEDULE_INPUT_DOES_NOT_FIT}), (kind.name, sample.label)


def test_a_type_that_cannot_cross_the_wire_is_refused_at_definition() -> None:
    for unsupported in (complex, int | complex, dict[int, str]):
        # SAFETY: the body is annotated with an unsupported input type on purpose; the runtime passes a decoded value.
        async def body(_attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[int]:
            _ = value
            return perennial.Ok(1)

        body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': unsupported, 'return': perennial.TaskResult[int]}
        task = perennial.task(
            'rm_unsupported_type',
            execution=perennial.Execution.SHARED,
            timeout=10 * SECONDS,
            cancel_grace=SECONDS,
            retry=perennial.Retry.none(),
            retention=perennial.Retention.days(1),
        )(body)
        status, codes = _check_codes(perennial.Definitions(tasks=(task,)))
        assert (status, codes) == ('err', {rm.TYPE_CANNOT_CROSS_WIRE}), unsupported


def test_a_schedule_input_above_the_registered_stored_limit_is_refused_at_definition(database_url: str) -> None:
    kind = rm.KINDS_BY_NAME['text']
    task = _echo_task(kind)
    schedule = _schedule('rm_sched_too_large', task, 'a' * 2_000)
    created, codes = _created_codes(
        perennial.Definitions(tasks=(task,), schedules=perennial.ScheduleSet('test', (schedule,))), database_url, stored_limit=1024
    )
    assert (created, codes) == ('err', {rm.SCHEDULE_INPUT_TOO_LARGE})


@pytest.mark.parametrize('kind', rm.KINDS, ids=KIND_IDS)
def test_every_kind_passes_a_valid_graph_binding_and_refuses_its_unencodable_check_input(
    kind: rm.ValueKind, database_url: str
) -> None:
    task = _echo_task(kind)
    suffix = kind.name.replace('-', '_')
    valid = _graph(f'rm_graph_valid_{suffix}', kind, kind.valid[0], (kind.valid[0],), task)
    status, codes = _check_codes(perennial.Definitions(tasks=(task,), workflows=(valid,)))
    assert (status, codes) == ('ok', set()), kind.name
    if kind.unencodable:
        sample = kind.unencodable[0]
        bad_input = _graph(f'rm_graph_bad_check_{suffix}', kind, sample.value, (kind.valid[0],), task)
        status, codes = _check_codes(perennial.Definitions(tasks=(task,), workflows=(bad_input,)))
        assert (status, codes) == ('err', {rm.GRAPH_CHECK_INPUT_DOES_NOT_ENCODE}), (kind.name, sample.label)
        bad_static = _graph(f'rm_graph_bad_static_{suffix}', kind, kind.valid[0], (sample.value,), task)
        status, codes = _check_codes(perennial.Definitions(tasks=(task,), workflows=(bad_static,)))
        assert (status, codes) == ('err', {rm.GRAPH_BUILDER_RAISED_ON_CHECK_INPUT}), (kind.name, sample.label)
    _ = database_url


@pytest.mark.parametrize('kind', rm.KINDS, ids=KIND_IDS)
def test_a_graph_static_input_that_does_not_fit_is_refused_at_definition(kind: rm.ValueKind, database_url: str) -> None:
    task = _echo_task(kind)
    suffix = kind.name.replace('-', '_')
    sample = kind.misfits[0]
    graph = _graph(f'rm_graph_bad_type_{suffix}', kind, kind.valid[0], (sample.value,), task)
    status, codes = _check_codes(perennial.Definitions(tasks=(task,), workflows=(graph,)))
    assert (status, codes) == ('err', {rm.NODE_INPUT_TYPE_MISMATCH}), (kind.name, sample.label)
    created, created_codes = _created_codes(perennial.Definitions(tasks=(task,), workflows=(graph,)), database_url)
    assert (created, created_codes) == ('err', {rm.NODE_INPUT_TYPE_MISMATCH}), (kind.name, sample.label)


def test_a_graph_static_input_above_the_registered_stored_limit_is_refused_at_definition(database_url: str) -> None:
    kind = rm.KINDS_BY_NAME['text']
    task = _echo_task(kind)
    graph = _graph('rm_graph_too_large', kind, kind.valid[0], ('a' * 2_000,), task)
    created, codes = _created_codes(perennial.Definitions(tasks=(task,), workflows=(graph,)), database_url, stored_limit=1024)
    assert (created, codes) == ('err', {rm.NODE_INPUT_TOO_LARGE})


@pytest.mark.asyncio
async def test_every_stored_outcome_of_a_changed_type_is_stored_outcome_type_changed(database_url: str) -> None:
    tasks_a = tuple(
        _deploy_task(kind, f'rm_dep_{kind.name.replace("-", "_")}', kind.python_type, kind.valid[0]) for kind in rm.KINDS
    )
    defs_b = perennial.Definitions(
        tasks=tuple(
            _deploy_task(
                kind,
                f'rm_dep_{kind.name.replace("-", "_")}',
                kind.deploy_rejecting_type(),
                '' if kind.deploy_rejecting_type() is str else 1,
            )
            for kind in rm.KINDS
        )
    )
    runtime = await _open(perennial.Definitions(tasks=tasks_a), database_url)
    async with runtime:
        runs: list[MatrixRun] = []
        for kind, task in zip(rm.KINDS, tasks_a, strict=True):
            outcome = await runtime.app.send(task, rm.Selector(n=0))
            assert isinstance(outcome, perennial.Sent), (kind.name, outcome)
            runs.append(outcome.run)
        idle = await runtime.run_until_idle(max_items=5_000)
        assert isinstance(idle, perennial.Ok), idle
        for run in runs:
            ended = await runtime.app.wait(run, max_wait=10 * SECONDS)
            assert isinstance(ended, perennial.Completed), ended
        same = await _live_problems(runtime.app)
        assert not [p for p in same if p.code is perennial.CheckProblemCode.STORED_OUTCOME_TYPE_CHANGED]
        created = perennial.AsyncPerennial.create(defs_b, database=perennial.Database(url=database_url))
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            changed = await _live_problems(app)
        expected = {f'task rm_dep_{kind.name.replace("-", "_")}' for kind in rm.KINDS}
        found = {
            p.subject.text for p in changed if p.code is perennial.CheckProblemCode.STORED_OUTCOME_TYPE_CHANGED
        }
        assert found == expected


@pytest.mark.asyncio
async def test_a_stored_data_schedule_input_of_a_changed_target_type_is_refused_at_deploy(database_url: str) -> None:
    # SAFETY: the runtime calls the body with a decoded int value of the task input, so the body accepts Any.
    async def body(_attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[Any]:
        return perennial.Ok(value)

    task_a = _task('rm_sched_deploy_target', int, int, body)
    schedule = _schedule('rm_sched_deploy_value', task_a, 7)
    runtime = await _open(perennial.Definitions(tasks=(task_a,), schedules=perennial.ScheduleSet('test', (schedule,))), database_url)
    async with runtime:
        async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as conn:
            await conn.execute('SET session_replication_role = replica')
            await conn.execute(
                'UPDATE perennial.perennial_schedule_definitions d '
                'SET owner = 2, schedule_set = NULL, command_id = gen_random_uuid() '
                'FROM perennial.perennial_schedule_names n '
                "WHERE n.schedule_name_id = d.schedule_name_id AND n.name = 'rm_sched_deploy_value'"
            )
        task_b = _task('rm_sched_deploy_target', str, int, body)
        created = perennial.AsyncPerennial.create(perennial.Definitions(tasks=(task_b,)), database=perennial.Database(url=database_url))
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            problems = await _live_problems(app)
        found = {
            (p.code, p.subject.text)
            for p in problems
            if p.code is perennial.CheckProblemCode.SCHEDULE_STORED_INPUT_DOES_NOT_FIT
        }
        assert found == {(perennial.CheckProblemCode.SCHEDULE_STORED_INPUT_DOES_NOT_FIT, 'rm_sched_deploy_value')}


def test_the_generated_encoder_agrees_with_the_misfit_stored_form() -> None:
    for kind in rm.KINDS:
        if not kind.unencodable:
            continue
        for sample in kind.unencodable:
            result = encode_value(sample.value)
            assert isinstance(result, perennial.Err), (kind.name, sample.label, result)
        for sample in kind.misfits:
            result = encode_value(sample.value)
            assert isinstance(result, perennial.Ok), (kind.name, sample.label, result)
