"""Definitions and the worker app of the live caller-transaction tests.

Every body writes one marker file per execution (`<label>.<attempt>.<pid>.<execution id>`), so a test counts the
executions of a call that Perennial held and applied: exactly one on a commit, none on a rollback.
"""

from __future__ import annotations

import os
import pathlib
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import perennial
from tests import environment

Q_TX = perennial.Queue('tx_main', priority=1)
Q_TX_WF = perennial.Queue('tx_wf', priority=2)


class TxFailure(perennial.Error, code='TX_FAILURE'):
    reason: str


@dataclass(frozen=True)
class Effect:
    """The label of one call and the folder where its executions leave a marker."""

    label: str
    marker_dir: str


@perennial.signal('tx.go', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class GoSignal(perennial.Signal[None]):
    note: str


def leave_marker(data: Effect, attempt_number: int) -> None:
    """Writes the marker of one execution: `<label>.<attempt>.<pid>.<execution id>`. A rerun runs the same input with
    the same attempt number, often in the same child process: the execution id keeps its marker apart."""
    folder = pathlib.Path(data.marker_dir)
    (folder / f'{data.label}.{attempt_number}.{os.getpid()}.{uuid.uuid4().hex}').write_text('1', encoding='utf-8')


@perennial.task(
    'tx_effect',
    execution=perennial.Execution.SHARED,
    queue=Q_TX,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=15),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def tx_effect(attempt: perennial.AsyncAttempt, data: Effect) -> perennial.TaskResult[str]:
    leave_marker(data, attempt.number)
    return perennial.Ok(data.label)


@perennial.task(
    'tx_fail',
    execution=perennial.Execution.SHARED,
    queue=Q_TX,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=15),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def tx_fail(attempt: perennial.AsyncAttempt, data: Effect) -> perennial.TaskResult[str, TxFailure]:
    leave_marker(data, attempt.number)
    return perennial.Err(TxFailure(reason=data.label))


@perennial.durable_function(
    'tx_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    retention=perennial.Retention.days(7),
)
async def tx_flow(ctx: perennial.AsyncWorkflowContext, data: Effect) -> perennial.WorkflowResult[str]:
    leave_marker(data, 1)
    return perennial.Ok(data.label)


@perennial.durable_function(
    'tx_flow_fail',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    retention=perennial.Retention.days(7),
)
async def tx_flow_fail(ctx: perennial.AsyncWorkflowContext, data: Effect) -> perennial.WorkflowResult[str, TxFailure]:
    leave_marker(data, 1)
    return perennial.Err(TxFailure(reason=data.label))


@perennial.graph(
    'tx_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    retention=perennial.Retention.days(7),
    check_inputs=(Effect(label='check', marker_dir='/nonexistent'),),
)
def tx_graph(b: perennial.GraphBuilder, data: Effect) -> perennial.GraphEnd[str]:
    node = b.task('effect', tx_effect, data)
    return b.end(output=node, completes_when=perennial.AllOf(node))


@perennial.durable_function(
    'tx_wait',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    retention=perennial.Retention.days(7),
    signals=(GoSignal,),
)
async def tx_wait(ctx: perennial.AsyncWorkflowContext, data: Effect) -> perennial.WorkflowResult[str]:
    """Waits for one `GoSignal` of the match key `data.label` and returns its note."""
    leave_marker(data, 1)
    match await ctx.wait(GoSignal.arrival(match_key=data.label), until=timedelta(minutes=5)):
        case perennial.SignalReceived(payload=GoSignal(note=note)):
            return perennial.Ok(note)
        case _:
            return perennial.Ok('timed-out')


@dataclass(frozen=True)
class DbStepIn:
    """What the database step does: start `child`, signal the waiting run `target` (a `WorkflowRunId` text), then commit
    (`commit`) or fail (the step transaction rolls back)."""

    child: Effect
    target: str
    signal_label: str
    commit: bool


@perennial.database_step_task('tx_db_step', timeout=timedelta(seconds=15), retry=perennial.Retry.none())
async def tx_db_step(tx: perennial.AsyncCallerTransaction, data: DbStepIn) -> perennial.DatabaseStepResult[str, TxFailure]:
    target = perennial.WorkflowRunId.parse(data.target)
    assert isinstance(target, perennial.Ok), target
    started = await tx.now.start(tx_flow, data.child)
    assert isinstance(started, perennial.StartedOnCommit), f'tx.now.start in a database step: {started}'
    signaled = await tx.after_commit.signal(tx_wait.ref(target.value), GoSignal(note=f'from-step-{data.signal_label}'), match_key=data.signal_label)
    assert isinstance(signaled, perennial.SignalHeld), f'tx.after_commit.signal in a database step: {signaled}'
    if not data.commit:
        return perennial.Err(TxFailure(reason='rolled back'))
    return perennial.Ok(started.run.id.to_text())


@perennial.durable_function(
    'tx_db_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    retention=perennial.Retention.days(7),
)
async def tx_db_flow(ctx: perennial.AsyncWorkflowContext, data: DbStepIn) -> perennial.WorkflowResult[str, TxFailure]:
    res = await ctx.run_database_step(tx_db_step, data)
    match res:
        case perennial.Completed(value):
            return perennial.Ok(value)
        case TxFailure() as failure:
            return perennial.Err(failure)
        case perennial.NotCompleted() as failure:
            return failure


DEFINITIONS = perennial.Definitions(
    tasks=(tx_effect, tx_fail, tx_db_step),
    workflows=(tx_flow, tx_flow_fail, tx_graph, tx_wait, tx_db_flow),
)

APP_DATABASE_NAME = 'sales'


def app_databases_of_env() -> tuple[perennial.AppDatabase, ...]:
    """The app database of the test, when its URL is in `PERENNIAL_APP_DATABASE_URL`. Its outbox is relayed by polling."""
    url = environment.optional_variable('PERENNIAL_APP_DATABASE_URL')
    if not url:
        return ()
    return (
        perennial.AppDatabase(
            APP_DATABASE_NAME, url=url, relay_wake=perennial.RelayWake.poll(timedelta(milliseconds=100))
        ),
    )


def refused_call_line(event: perennial.HeldCallRefusedEvent) -> str:
    """The line that the notice handler writes for a refused held call."""
    return f'{event.call_id} {event.run!r} {event.verb.value} {event.definition!r} {event.item} {event.code}'


def _record_refused_call(event: perennial.FeedEvent) -> None:
    path = environment.optional_variable('PERENNIAL_REFUSED_CALLS_FILE')
    if path and isinstance(event, perennial.HeldCallRefusedEvent):
        with pathlib.Path(path).open('a', encoding='utf-8') as file:
            file.write(f'{refused_call_line(event)}\n')


def _build_worker_app() -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'e2e-caller-tx',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.required_variable('DATABASE_URL')),
        worker=worker,
        app_databases=app_databases_of_env(),
    )
    assert isinstance(created, perennial.Ok), f'AsyncPerennial.create failed: {created}'
    created.value.ops.on_notice(_record_refused_call)
    return created.value


def __getattr__(name: str) -> Any:
    if name == 'caller_tx_app':
        return _build_worker_app()
    raise AttributeError(name)
