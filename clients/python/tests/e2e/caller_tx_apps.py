"""Definitions and the worker app of the live caller-transaction tests.

Every body writes one marker file per execution (`<label>.<attempt>.<pid>.<execution id>`), so a test counts the
executions of a call that horsies held and applied: exactly one on a commit, none on a rollback.
"""

from __future__ import annotations

import os
import pathlib
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import horsies
from tests import environment

Q_TX = horsies.Queue('tx_main', priority=1)
Q_TX_WF = horsies.Queue('tx_wf', priority=2)


class TxFailure(horsies.Error, code='TX_FAILURE'):
    reason: str


@dataclass(frozen=True)
class Effect:
    """The label of one call and the folder where its executions leave a marker."""

    label: str
    marker_dir: str


@horsies.signal('tx.go', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class GoSignal(horsies.Signal[None]):
    note: str


def leave_marker(data: Effect, attempt_number: int) -> None:
    """Writes the marker of one execution: `<label>.<attempt>.<pid>.<execution id>`. A rerun runs the same input with
    the same attempt number, often in the same child process: the execution id keeps its marker apart."""
    folder = pathlib.Path(data.marker_dir)
    (folder / f'{data.label}.{attempt_number}.{os.getpid()}.{uuid.uuid4().hex}').write_text('1', encoding='utf-8')


@horsies.task(
    'tx_effect',
    execution=horsies.Execution.SHARED,
    queue=Q_TX,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=15),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def tx_effect(attempt: horsies.AsyncAttempt, data: Effect) -> horsies.TaskResult[str]:
    leave_marker(data, attempt.number)
    return horsies.Ok(data.label)


@horsies.task(
    'tx_fail',
    execution=horsies.Execution.SHARED,
    queue=Q_TX,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=15),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def tx_fail(attempt: horsies.AsyncAttempt, data: Effect) -> horsies.TaskResult[str, TxFailure]:
    leave_marker(data, attempt.number)
    return horsies.Err(TxFailure(reason=data.label))


@horsies.durable_function(
    'tx_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=timedelta(minutes=10),
    retention=horsies.Retention.days(7),
)
async def tx_flow(ctx: horsies.AsyncWorkflowContext, data: Effect) -> horsies.WorkflowResult[str]:
    leave_marker(data, 1)
    return horsies.Ok(data.label)


@horsies.durable_function(
    'tx_flow_fail',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=timedelta(minutes=10),
    retention=horsies.Retention.days(7),
)
async def tx_flow_fail(ctx: horsies.AsyncWorkflowContext, data: Effect) -> horsies.WorkflowResult[str, TxFailure]:
    leave_marker(data, 1)
    return horsies.Err(TxFailure(reason=data.label))


@horsies.graph(
    'tx_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=timedelta(minutes=10),
    retention=horsies.Retention.days(7),
    check_inputs=(Effect(label='check', marker_dir='/nonexistent'),),
)
def tx_graph(b: horsies.GraphBuilder, data: Effect) -> horsies.GraphEnd[str]:
    node = b.task('effect', tx_effect, data)
    return b.end(output=node, completes_when=horsies.AllOf(node))


@horsies.durable_function(
    'tx_wait',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=timedelta(minutes=10),
    retention=horsies.Retention.days(7),
    signals=(GoSignal,),
)
async def tx_wait(ctx: horsies.AsyncWorkflowContext, data: Effect) -> horsies.WorkflowResult[str]:
    """Waits for one `GoSignal` of the match key `data.label` and returns its note."""
    leave_marker(data, 1)
    match await ctx.wait_first(GoSignal.arrival(match_key=data.label), until=timedelta(minutes=5)):
        case horsies.First(horsies.SignalReceived(payload=GoSignal(note=note))):
            return horsies.Ok(note)
        case _:
            return horsies.Ok('timed-out')


@dataclass(frozen=True)
class DbStepIn:
    """What the database step does: start `child`, signal the waiting run `target` (a `WorkflowRunId` text), then commit
    (`commit`) or fail (the step transaction rolls back)."""

    child: Effect
    target: str
    signal_label: str
    commit: bool


@horsies.database_step_task('tx_db_step', timeout=timedelta(seconds=15), retry=horsies.Retry.none())
async def tx_db_step(tx: horsies.AsyncCallerTransaction, data: DbStepIn) -> horsies.DatabaseStepResult[str, TxFailure]:
    target = horsies.WorkflowRunId.parse(data.target)
    assert isinstance(target, horsies.Ok), target
    started = await tx.after_commit.start(tx_flow, data.child)
    assert isinstance(started, horsies.StartHeld), f'tx.after_commit.start in a database step: {started}'
    signaled = await tx.after_commit.signal(tx_wait.ref(target.value), GoSignal(note=f'from-step-{data.signal_label}'), match_key=data.signal_label)
    assert isinstance(signaled, horsies.SignalHeld), f'tx.after_commit.signal in a database step: {signaled}'
    if not data.commit:
        return horsies.Err(TxFailure(reason='rolled back'))
    return horsies.Ok(started.run.id.to_text())


@horsies.durable_function(
    'tx_db_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_TX_WF,
    deadline=timedelta(minutes=10),
    retention=horsies.Retention.days(7),
)
async def tx_db_flow(ctx: horsies.AsyncWorkflowContext, data: DbStepIn) -> horsies.WorkflowResult[str, TxFailure]:
    res = await ctx.run_database_step(tx_db_step, data)
    match res:
        case horsies.Completed(value):
            return horsies.Ok(value)
        case TxFailure() as failure:
            return horsies.Err(failure)
        case horsies.NotCompleted() as failure:
            return failure


DEFINITIONS = horsies.Definitions(
    tasks=(tx_effect, tx_fail, tx_db_step),
    workflows=(tx_flow, tx_flow_fail, tx_graph, tx_wait, tx_db_flow),
)

APP_DATABASE_NAME = 'sales'


def app_databases_of_env() -> tuple[horsies.AppDatabase, ...]:
    """The app database of the test, when its URL is in `HORSIES_APP_DATABASE_URL`. Its outbox is relayed by polling."""
    url = environment.optional_variable('HORSIES_APP_DATABASE_URL')
    if not url:
        return ()
    return (
        horsies.AppDatabase(
            APP_DATABASE_NAME, url=url, relay_wake=horsies.RelayWake.poll(timedelta(milliseconds=100))
        ),
    )


def refused_call_line(event: horsies.HeldCallRefusedEvent) -> str:
    """The line that the notice handler writes for a refused held call."""
    return f'{event.call_id} {event.run!r} {event.verb.value} {event.definition!r} {event.item} {event.code}'


def _record_refused_call(event: horsies.FeedEvent) -> None:
    path = environment.optional_variable('HORSIES_REFUSED_CALLS_FILE')
    if path and isinstance(event, horsies.HeldCallRefusedEvent):
        with pathlib.Path(path).open('a', encoding='utf-8') as file:
            file.write(f'{refused_call_line(event)}\n')


def _build_worker_app() -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'e2e-caller-tx',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = horsies.AsyncHorsies.create(
        DEFINITIONS,
        database=horsies.Database(url=environment.required_variable('DATABASE_URL')),
        worker=worker,
        app_databases=app_databases_of_env(),
    )
    assert isinstance(created, horsies.Ok), f'AsyncHorsies.create failed: {created}'
    created.value.ops.on_notice(_record_refused_call)
    return created.value


def __getattr__(name: str) -> Any:
    if name == 'caller_tx_app':
        return _build_worker_app()
    raise AttributeError(name)
