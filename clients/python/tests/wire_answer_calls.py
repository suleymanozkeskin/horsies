"""The public calls that read each answer of the core, run against a core stand-in that gives one fixed reply.

`CALLS` names, for each operation of the core, the calls of the API that run it. The name of a call is its id in
`spec/model/calls-*.toml`; a call that runs with two kinds of target has the target after it, in parentheses. A test
gives a reply of the operation to each of them and reads the outcome.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Final, Literal, Never, Protocol, cast
from zoneinfo import ZoneInfo

import perennial
from perennial.core.caller_tx import AsyncDriverRunner
from perennial.core.held_calls import HeldApply, HeldVerb, held_call_of
from tests.wire_answer_samples import WireReplyBytes

QUEUE: Final = perennial.Queue('sample_queue', priority=1)
PRICE: Final = perennial.PublishedValue('sample_price', int)


class SampleError(perennial.Error, code='SAMPLE_ERROR'):
    why: str


@perennial.signal('sample_signal', buffer_limit=4)
@dataclass(frozen=True)
class SampleSignal(perennial.Signal[Never]):
    n: int


@perennial.signal('sample_question', buffer_limit=4)
@dataclass(frozen=True)
class SampleQuestion(perennial.Signal[int]):
    n: int


@perennial.task(
    'sample_task',
    execution=perennial.Execution.SHARED,
    queue=QUEUE,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    published=(PRICE,),
)
async def sample_task(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int, SampleError]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'sample_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    signals=(SampleSignal, SampleQuestion),
    published=(PRICE,),
)
async def sample_flow(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int, SampleError]:
    _ = ctx
    return perennial.Ok(value)


@perennial.graph(
    'sample_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    check_inputs=(1,),
    signals=(SampleSignal,),
    published=(PRICE,),
)
def sample_graph(g: perennial.GraphBuilder, value: int) -> perennial.GraphEnd[int]:
    node = g.task('node', sample_task, value)
    return g.end(output=node, completes_when=perennial.AllOf(node))


DEFINITIONS: Final = perennial.Definitions(tasks=(sample_task,), workflows=(sample_flow, sample_graph))

TASK_UUID: Final = uuid.UUID('0192f6b0-0000-7000-8000-0000000000a1')
WORKFLOW_UUID: Final = uuid.UUID('0192f6b0-0000-7000-8000-0000000000b1')
_TASK_ID: Final = perennial.TaskRunId(TASK_UUID)
_WORKFLOW_ID: Final = perennial.WorkflowRunId(WORKFLOW_UUID)
TASK_RUN: Final = sample_task.ref(_TASK_ID)
FLOW_RUN: Final = sample_flow.ref(_WORKFLOW_ID)
GRAPH_RUN: Final = sample_graph.ref(_WORKFLOW_ID)
_TASK_BY_ID: Final = perennial.TaskRunRef.of_id(_TASK_ID)
_WORKFLOW_RUNS: Final[dict[str, perennial.AnyWorkflowRunRef]] = {
    'durable': FLOW_RUN,
    'graph': GRAPH_RUN,
    'durable by id': perennial.DurableRunRef.of_id(_WORKFLOW_ID),
    'graph by id': perennial.GraphRunRef.of_id(_WORKFLOW_ID),
}

_NOW: Final = datetime(2026, 12, 22, tzinfo=timezone.utc)
_WAIT: Final = timedelta(seconds=1)
_KEY: Final = perennial.Once('sample key', keep=timedelta(minutes=1))
_TOKEN: Final = perennial.ChangeToken('sample token')
_CURSOR: Final = perennial.PageCursor('sample cursor')
_POSITION: Final = perennial.FeedPosition('EVENT', 1, 9)
_STOP: Final = perennial.RunningSteps.STOP_RUNNING_STEPS
AWAITED_REPLY: Final = perennial.SignalAwaitingReply[int](
    _WORKFLOW_ID, perennial.SignalDelivery.DELIVERED, None, 1, int, 1, uuid.UUID('0192f6b0-0000-7000-8000-0000000000c1')
)


class CoreStandIn:
    """A core client that answers every wire call with one fixed reply."""

    def __init__(self, answered: bool, reply: WireReplyBytes) -> None:
        self._reply = (answered, reply.meta, reply.values)

    async def run_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        _ = (meta, values)
        return self._reply

    def run_caller_wire_async(
        self, meta: bytes, values: bytes, runner: AsyncDriverRunner
    ) -> asyncio.Future[tuple[bool, bytes, bytes]]:
        """The bridge gives a future here: the caller runs the statements of the call until it is done."""
        _ = (meta, values, runner)
        reply: asyncio.Future[tuple[bool, bytes, bytes]] = asyncio.get_running_loop().create_future()
        reply.set_result(self._reply)
        return reply


@dataclass(frozen=True)
class Surface:
    """The app, its no-wait form and the two caller transactions over one core stand-in."""

    app: perennial.AsyncPerennial
    no_wait: perennial.AsyncNoWaitApp
    tx: perennial.AsyncCallerTransaction[Any]
    outbox: perennial.AsyncOutboxTransaction[Any]


def surface_over(core: CoreStandIn) -> Surface:
    # SAFETY: the calls of the app use only the two run methods of the core client, which the stand-in has
    client = cast('Any', core)
    database = perennial.Database(url='postgresql://postgres@127.0.0.1:1/never_used')
    # SAFETY: a connection of no known driver: the calls of the stand-in never reach it
    connection = cast('Any', object())
    return Surface(
        app=perennial.AsyncPerennial(client, DEFINITIONS, database, None, None),
        no_wait=perennial.AsyncNoWaitApp(client),
        tx=perennial.AsyncCallerTransaction(client, connection),
        outbox=perennial.AsyncOutboxTransaction(client, connection, database='sample_app_database'),
    )


class Call(Protocol):
    """One call of the API over a surface. Its outcome has the type of its verb; `neutral` reads each of them."""

    def __call__(self, surface: Surface, /) -> Awaitable[object]: ...


def outcome_of[A](call: Awaitable[A]) -> A:
    """The outcome of one call over the stand-in, on an event loop of its own."""
    # SAFETY: each call of the table is a coroutine of the app
    return asyncio.run(cast('Coroutine[object, None, A]', call))


def outcome_on[A](runner: asyncio.Runner, call: Awaitable[A]) -> A:
    """As `outcome_of`, on the event loop of `runner`: the record makes many thousand calls."""
    # SAFETY: each call of the table is a coroutine of the app
    return runner.get_loop().run_until_complete(cast('Coroutine[object, None, A]', call))


def _schedule(app: perennial.AsyncPerennial, *, change: bool) -> Awaitable[object]:
    call = app.schedules.change if change else app.schedules.create
    return call(
        'sample_schedule',
        sample_task,
        1,
        pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
        reason='r',
    )


_HELD_VERBS: Final[dict[str, HeldVerb]] = {
    'send': HeldVerb.TASK_SEND,
    'send_keyed': HeldVerb.TASK_SEND_KEYED,
    'send_batch': HeldVerb.TASK_SEND_BATCH,
    'send_batch_keyed': HeldVerb.TASK_SEND_BATCH_KEYED,
    'rerun (task)': HeldVerb.TASK_RERUN,
    'rerun_keyed (task)': HeldVerb.TASK_RERUN_KEYED,
    'start': HeldVerb.WORKFLOW_START,
    'start_keyed': HeldVerb.WORKFLOW_START_KEYED,
    'start_batch': HeldVerb.WORKFLOW_START_BATCH,
    'start_batch_keyed': HeldVerb.WORKFLOW_START_BATCH_KEYED,
    'rerun (workflow)': HeldVerb.WORKFLOW_RERUN,
    'rerun_keyed (workflow)': HeldVerb.WORKFLOW_RERUN_KEYED,
    'signal': HeldVerb.SIGNAL,
    'signal_or_start': HeldVerb.SIGNAL_OR_START,
}
"""The held verbs by the name that the spec gives their answer (`[held_answer.<name>]`)."""


def _held(verb: HeldVerb) -> perennial.HeldCall:
    """The held call of `verb`, as the call that held it gave it."""
    of_task = verb.name.startswith('TASK')
    run_ids = (TASK_UUID,) if of_task else (WORKFLOW_UUID,)

    def ref(run: uuid.UUID) -> perennial.AnyRunRef:
        if of_task:
            return sample_task.ref(perennial.TaskRunId(run))
        return sample_flow.ref(perennial.WorkflowRunId(run))

    reply_type = int if verb in (HeldVerb.SIGNAL, HeldVerb.SIGNAL_OR_START) else Never
    return held_call_of(verb, 'sample held text', HeldApply(verb, ref, run_ids, reply_type))


class _HeldCall(Protocol):
    """One call that both databases hold, as `Call` is one of the app."""

    def __call__(
        self, calls: perennial.AsyncCallsAfterCommit | perennial.AsyncOutboxCallsAfterCommit, /
    ) -> Awaitable[object]: ...


class _UnkeyedCall(Protocol):
    """One call that a transaction on the Perennial database writes, and that an app database holds."""

    def __call__(self, calls: perennial.AsyncCallsNow | perennial.AsyncOutboxCallsAfterCommit, /) -> Awaitable[object]: ...


def _rerun_of(run: perennial.AnyWorkflowRunRef) -> _UnkeyedCall:
    return lambda calls: calls.rerun(run, reason='r')


def _keyed_rerun_of(run: perennial.AnyWorkflowRunRef) -> _HeldCall:
    return lambda calls: calls.rerun_keyed(run, reason='r', key=_KEY)


def _in_transaction(*, now: Mapping[str, _UnkeyedCall], after_commit: Mapping[str, _HeldCall]) -> dict[str, Call]:
    """Each call in a caller transaction on the Perennial database, and in one on an app database. `now`: the calls of
    `tx.now`, which an app database has in `tx.after_commit`."""

    def written(name: str, call: _UnkeyedCall) -> dict[str, Call]:
        # The spec has one rerun for each kind of run in a transaction on the Perennial database, and one for both on an
        # app database.
        on_outbox = name.replace('rerun.task', 'rerun').replace('rerun.workflow', 'rerun')
        return {
            f'calls_now.{name}': lambda s: call(s.tx.now),
            f'outbox_calls_after_commit.{on_outbox}': lambda s: call(s.outbox.after_commit),
        }

    def held(name: str, call: _HeldCall) -> dict[str, Call]:
        return {
            f'calls_after_commit.{name}': lambda s: call(s.tx.after_commit),
            f'outbox_calls_after_commit.{name}': lambda s: call(s.outbox.after_commit),
        }

    return {key: entry for name, call in now.items() for key, entry in written(name, call).items()} | {
        key: entry for name, call in after_commit.items() for key, entry in held(name, call).items()
    }


def _repeat_of(
    lost_call: Call, call: perennial.CallName, runs: Literal['task', 'workflow'], *, keyed: bool = False
) -> Call:
    """`app.repeat` of the `Maybe...` that `lost_call` gives when its reply is lost."""
    run_id = TASK_UUID if runs == 'task' else WORKFLOW_UUID
    record = {
        'class': 'OutcomeUnknown',
        'code': 'OUTCOME_UNKNOWN',
        'retry': 'SAME_CALL_AGAIN' if keyed else 'ONLY_AS_REPEAT',
        'subject': {'call': call.value, 'target': {'kind': 'run', 'run': {'kind': runs, 'id': str(run_id)}}},
        'detail': 'the detail',
        'why': {'kind': 'REPLY_LOST'},
        'lost_call': {
            'call': call.value,
            'new_runs': [] if call is perennial.CallName.SIGNAL else [{'kind': runs, 'id': str(run_id)}],
            'text': 'sample lost call',
            'keying': 'KEYED' if keyed else 'UNKEYED',
        },
    }
    lost_reply = CoreStandIn(False, WireReplyBytes(json.dumps(record).encode('utf-8'), b''))

    async def repeat(surface: Surface) -> object:
        # SAFETY: a lost write gives the `Maybe...` of its verb, and `repeat` has one overload for each of them
        repeat_of = cast('Callable[[object], Awaitable[object]]', surface.app.repeat)
        return await repeat_of(await lost_call(surface_over(lost_reply)))

    return repeat


def _call_answer_of(held: perennial.HeldCall) -> Call:
    def call(surface: Surface) -> Awaitable[object]:
        # SAFETY: `held` is a held call of one of the verbs, and `held_answer` has one overload for each verb
        held_answer = cast('Callable[[object], Awaitable[object]]', surface.app.held_answer)
        return held_answer(held)

    return call


CALLS: Final[dict[str, dict[str, Call]]] = {
    'send_task': {
        'app.send': lambda s: s.app.send(sample_task, 1),
        'app.send_keyed': lambda s: s.app.send_keyed(sample_task, 1, key=_KEY),
    },
    'send_task_batch': {
        'app.send_batch': lambda s: s.app.send_batch(sample_task, (perennial.SendItem(1),)),
        'app.send_batch_keyed': lambda s: s.app.send_batch_keyed(sample_task, (perennial.KeyedSendItem(1, key=_KEY),)),
    },
    'rerun_task_run': {
        'app.rerun.task': lambda s: s.app.rerun(TASK_RUN, reason='r'),
        'app.rerun_keyed.task': lambda s: s.app.rerun_keyed(TASK_RUN, reason='r', key=_KEY),
    },
    'start_workflow': {
        'app.start': lambda s: s.app.start(sample_flow, 1),
        'app.start_keyed': lambda s: s.app.start_keyed(sample_graph, 1, key=_KEY),
    },
    'start_workflow_batch': {
        'app.start_batch': lambda s: s.app.start_batch(sample_flow, (perennial.StartItem(1),)),
        'app.start_batch_keyed': lambda s: s.app.start_batch_keyed(sample_graph, (perennial.KeyedStartItem(1, key=_KEY),)),
    },
    'rerun_workflow_run': {
        'app.rerun.workflow': lambda s: s.app.rerun(FLOW_RUN, reason='r'),
        'app.rerun_keyed.workflow': lambda s: s.app.rerun_keyed(GRAPH_RUN, reason='r', key=_KEY),
    },
    'signal_workflow': {
        'app.signal': lambda s: s.app.signal(FLOW_RUN, SampleQuestion(1)),
        'app.signal (with dedup_key)': lambda s: s.app.signal(FLOW_RUN, SampleQuestion(1), dedup_key='sample'),
    },
    'signal_or_start_workflow': {
        'app.signal_or_start': lambda s: s.app.signal_or_start(sample_flow, 1, SampleQuestion(1), key=_KEY, dedup_key='sample')
    },
    'task_run_for_key': {'app.run_for_key': lambda s: s.app.run_for_key(sample_task, 'k')},
    'workflow_run_for_key': {'app.run_for_key': lambda s: s.app.run_for_key(sample_flow, 'k')},
    'call_answer': {f'app.held_answer {name}': _call_answer_of(_held(verb)) for name, verb in _HELD_VERBS.items()},
    'send_task_in_caller': _in_transaction(
        now={'send': lambda calls: calls.send(sample_task, 1)},
        after_commit={'send_keyed': lambda calls: calls.send_keyed(sample_task, 1, key=_KEY)},
    ),
    'send_task_batch_in_caller': _in_transaction(
        now={'send_batch': lambda calls: calls.send_batch(sample_task, (perennial.SendItem(1),))},
        after_commit={
            'send_batch_keyed': lambda calls: calls.send_batch_keyed(sample_task, (perennial.KeyedSendItem(1, key=_KEY),))
        },
    ),
    'rerun_task_run_in_caller': _in_transaction(
        now={
            'rerun.task (task)': lambda calls: calls.rerun(TASK_RUN, reason='r'),
            'rerun.task (task by id)': lambda calls: calls.rerun(_TASK_BY_ID, reason='r'),
        },
        after_commit={
            'rerun_keyed (task)': lambda calls: calls.rerun_keyed(TASK_RUN, reason='r', key=_KEY),
            'rerun_keyed (task by id)': lambda calls: calls.rerun_keyed(_TASK_BY_ID, reason='r', key=_KEY),
        },
    ),
    'start_workflow_in_caller': _in_transaction(
        now={
            'start': lambda calls: calls.start(sample_flow, 1),
            'start (graph)': lambda calls: calls.start(sample_graph, 1),
        },
        after_commit={
            'start_keyed': lambda calls: calls.start_keyed(sample_flow, 1, key=_KEY),
            'start_keyed (graph)': lambda calls: calls.start_keyed(sample_graph, 1, key=_KEY),
        },
    ),
    'start_workflow_batch_in_caller': _in_transaction(
        now={
            'start_batch': lambda calls: calls.start_batch(sample_flow, (perennial.StartItem(1),)),
            'start_batch (graph)': lambda calls: calls.start_batch(sample_graph, (perennial.StartItem(1),)),
        },
        after_commit={
            'start_batch_keyed': lambda calls: calls.start_batch_keyed(
                sample_flow, (perennial.KeyedStartItem(1, key=_KEY),)
            ),
            'start_batch_keyed (graph)': lambda calls: calls.start_batch_keyed(
                sample_graph, (perennial.KeyedStartItem(1, key=_KEY),)
            ),
        },
    ),
    'rerun_workflow_run_in_caller': _in_transaction(
        now={f'rerun.workflow ({target})': _rerun_of(run) for target, run in _WORKFLOW_RUNS.items()},
        after_commit={f'rerun_keyed ({target})': _keyed_rerun_of(run) for target, run in _WORKFLOW_RUNS.items()},
    ),
    'signal_workflow_in_caller': _in_transaction(
        now={}, after_commit={'signal': lambda calls: calls.signal(FLOW_RUN, SampleQuestion(1))}
    ),
    'signal_or_start_workflow_in_caller': _in_transaction(
        now={},
        after_commit={
            'signal_or_start': lambda calls: calls.signal_or_start(sample_flow, 1, SampleQuestion(1), key=_KEY),
            'signal_or_start (graph)': lambda calls: calls.signal_or_start(sample_graph, 1, SampleSignal(1), key=_KEY),
        },
    ),
    'repeat': {
        'app.repeat.send': _repeat_of(lambda s: s.app.send(sample_task, 1), perennial.CallName.SEND, 'task'),
        'app.repeat.send_batch': _repeat_of(
            lambda s: s.app.send_batch(sample_task, (perennial.SendItem(1),)), perennial.CallName.SEND_BATCH, 'task'
        ),
        'app.repeat.start': _repeat_of(lambda s: s.app.start(sample_flow, 1), perennial.CallName.START, 'workflow'),
        'app.repeat.start_batch': _repeat_of(
            lambda s: s.app.start_batch(sample_flow, (perennial.StartItem(1),)), perennial.CallName.START_BATCH, 'workflow'
        ),
        'app.repeat.signal': _repeat_of(
            lambda s: s.app.signal(FLOW_RUN, SampleQuestion(1)), perennial.CallName.SIGNAL, 'workflow'
        ),
        'app.repeat.signal_or_start': _repeat_of(
            lambda s: s.app.signal_or_start(sample_flow, 1, SampleQuestion(1), key=_KEY),
            perennial.CallName.SIGNAL_OR_START,
            'workflow',
        ),
        'app.repeat.rerun_task': _repeat_of(
            lambda s: s.app.rerun(TASK_RUN, reason='r'), perennial.CallName.RERUN, 'task'
        ),
        'app.repeat.rerun_workflow': _repeat_of(
            lambda s: s.app.rerun(FLOW_RUN, reason='r'), perennial.CallName.RERUN, 'workflow'
        ),
        'app.repeat.keyed_send': _repeat_of(
            lambda s: s.app.send_keyed(sample_task, 1, key=_KEY), perennial.CallName.SEND, 'task', keyed=True
        ),
        'app.repeat.keyed_send_batch': _repeat_of(
            lambda s: s.app.send_batch_keyed(sample_task, (perennial.KeyedSendItem(1, key=_KEY),)),
            perennial.CallName.SEND_BATCH,
            'task',
            keyed=True,
        ),
        'app.repeat.keyed_start': _repeat_of(
            lambda s: s.app.start_keyed(sample_flow, 1, key=_KEY), perennial.CallName.START, 'workflow', keyed=True
        ),
        'app.repeat.keyed_start_batch': _repeat_of(
            lambda s: s.app.start_batch_keyed(sample_flow, (perennial.KeyedStartItem(1, key=_KEY),)),
            perennial.CallName.START_BATCH,
            'workflow',
            keyed=True,
        ),
        'app.repeat.keyed_signal': _repeat_of(
            lambda s: s.app.signal(FLOW_RUN, SampleQuestion(1), dedup_key='d'),
            perennial.CallName.SIGNAL,
            'workflow',
            keyed=True,
        ),
        'app.repeat.keyed_rerun_task': _repeat_of(
            lambda s: s.app.rerun_keyed(TASK_RUN, reason='r', key=_KEY), perennial.CallName.RERUN, 'task', keyed=True
        ),
        'app.repeat.keyed_rerun_workflow': _repeat_of(
            lambda s: s.app.rerun_keyed(FLOW_RUN, reason='r', key=_KEY), perennial.CallName.RERUN, 'workflow', keyed=True
        ),
    },
    'read_task_state': {'app.state.task': lambda s: s.app.state(TASK_RUN)},
    'read_workflow_state': {
        'app.state.workflow': lambda s: s.app.state(FLOW_RUN),
        'app.state.workflow (graph)': lambda s: s.app.state(GRAPH_RUN),
    },
    'read_workflow_definition': {'app.workflow_run': lambda s: s.app.workflow_run(_WORKFLOW_ID)},
    'read_task_input': {'app.input': lambda s: s.app.input(TASK_RUN)},
    'read_workflow_input': {'app.input': lambda s: s.app.input(FLOW_RUN)},
    'read_task_published': {'app.published': lambda s: s.app.published(TASK_RUN, PRICE)},
    'read_workflow_published': {'app.published': lambda s: s.app.published(FLOW_RUN, PRICE)},
    'read_attempts': {'app.attempts': lambda s: s.app.attempts(TASK_RUN)},
    'read_steps': {
        'app.steps.durable': lambda s: s.app.steps(FLOW_RUN, page_size=5, after=_CURSOR),
        'app.steps.graph': lambda s: s.app.steps(GRAPH_RUN, page_size=5),
    },
    'read_step': {
        'app.step.durable': lambda s: s.app.step(FLOW_RUN, 1, sample_task),
        'app.step.graph': lambda s: s.app.step(GRAPH_RUN, 'node', sample_flow),
        'app.step.graph (graph)': lambda s: s.app.step(GRAPH_RUN, 'node', sample_graph),
    },
    'read_run_end_hooks': {'app.end_hooks.run': lambda s: s.app.end_hooks(FLOW_RUN)},
    'read_step_end_hooks': {
        'app.end_hooks.durable_step': lambda s: s.app.end_hooks(FLOW_RUN, step=1),
        'app.end_hooks.graph_node': lambda s: s.app.end_hooks(GRAPH_RUN, step='node'),
    },
    'read_history': {'app.history': lambda s: s.app.history(FLOW_RUN, page_size=5)},
    'wait_task_run': {'app.wait.task': lambda s: s.app.wait(TASK_RUN, max_wait=_WAIT)},
    'wait_workflow_run': {
        'app.wait.durable': lambda s: s.app.wait(FLOW_RUN, max_wait=_WAIT),
        'app.wait.graph': lambda s: s.app.wait(GRAPH_RUN, max_wait=_WAIT),
    },
    'wait_change': {
        'app.wait_change': lambda s: s.app.wait_change(FLOW_RUN, max_wait=_WAIT),
        'app.wait_change (graph)': lambda s: s.app.wait_change(GRAPH_RUN, max_wait=_WAIT),
    },
    'wait_change_after': {
        'app.wait_change.after_token': lambda s: s.app.wait_change(FLOW_RUN, after=_TOKEN, max_wait=_WAIT),
        'app.wait_change.after_token (graph)': lambda s: s.app.wait_change(GRAPH_RUN, after=_TOKEN, max_wait=_WAIT),
    },
    'wait_task_published': {'app.wait_published': lambda s: s.app.wait_published(TASK_RUN, PRICE, max_wait=_WAIT)},
    'wait_task_published_after': {
        'app.wait_published.after_token': lambda s: s.app.wait_published(TASK_RUN, PRICE, after=_TOKEN, max_wait=_WAIT)
    },
    'wait_workflow_published': {'app.wait_published': lambda s: s.app.wait_published(FLOW_RUN, PRICE, max_wait=_WAIT)},
    'wait_workflow_published_after': {
        'app.wait_published.after_token': lambda s: s.app.wait_published(FLOW_RUN, PRICE, after=_TOKEN, max_wait=_WAIT)
    },
    'wait_reply': {'app.wait_reply': lambda s: s.app.wait_reply(AWAITED_REPLY, max_wait=_WAIT)},
    'wait_output': {'app.wait_output': lambda s: s.app.wait_output(TASK_RUN, max_wait=_WAIT)},
    'cancel_task_run': {
        'app.cancel.task': lambda s: s.app.cancel(TASK_RUN, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='r'),
        'no_wait_app.cancel.task': lambda s: s.no_wait.cancel(
            TASK_RUN, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='r'
        ),
    },
    'cancel_workflow_run': {
        'app.cancel.workflow': lambda s: s.app.cancel(FLOW_RUN, running_steps=_STOP, reason='r'),
        'no_wait_app.cancel.workflow': lambda s: s.no_wait.cancel(FLOW_RUN, running_steps=_STOP, reason='r'),
    },
    'pause_workflow_run': {
        'app.pause': lambda s: s.app.pause(FLOW_RUN, reason='r'),
        'no_wait_app.pause': lambda s: s.no_wait.pause(FLOW_RUN, reason='r'),
    },
    'resume_workflow_run': {
        'app.resume': lambda s: s.app.resume(FLOW_RUN, reason='r'),
        'no_wait_app.resume': lambda s: s.no_wait.resume(FLOW_RUN, reason='r'),
    },
    'unblock_workflow_run': {
        'app.unblock': lambda s: s.app.unblock(FLOW_RUN, quarantine=perennial.QuarantineId(1), reason='r'),
        'no_wait_app.unblock': lambda s: s.no_wait.unblock(
            FLOW_RUN, quarantine=perennial.QuarantineId(1), reason='r'
        ),
    },
    'fail_workflow_run': {
        'app.fail': lambda s: s.app.fail(FLOW_RUN, running_steps=_STOP, reason='r'),
        'no_wait_app.fail': lambda s: s.no_wait.fail(FLOW_RUN, running_steps=_STOP, reason='r'),
    },
    'request_workflow_end': {
        'app.request_end': lambda s: s.app.request_end(FLOW_RUN, window=_WAIT, reason='r'),
        'no_wait_app.request_end': lambda s: s.no_wait.request_end(FLOW_RUN, window=_WAIT, reason='r'),
    },
    'move_workflow_to_version': {
        'app.move_to_version': lambda s: s.app.move_to_version(FLOW_RUN, version=2, reason='r'),
        'no_wait_app.move_to_version': lambda s: s.no_wait.move_to_version(FLOW_RUN, version=2, reason='r'),
    },
    'create_schedule': {'schedules.create': lambda s: _schedule(s.app, change=False)},
    'change_schedule': {'schedules.change': lambda s: _schedule(s.app, change=True)},
    'remove_schedule': {'schedules.remove': lambda s: s.app.schedules.remove('sample_schedule', reason='r')},
    'pause_schedule': {'schedules.pause': lambda s: s.app.schedules.pause('sample_schedule', reason='r')},
    'resume_schedule': {'schedules.resume': lambda s: s.app.schedules.resume('sample_schedule', reason='r')},
    'fire_schedule': {
        'schedules.fire': lambda s: s.app.schedules.fire('sample_schedule', fire_time=_NOW, reason='r')
    },
    'read_schedule_state': {'schedules.state': lambda s: s.app.schedules.state('sample_schedule')},
    'list_schedule_fires': {'schedules.fires': lambda s: s.app.schedules.fires('sample_schedule', page_size=5)},
    'read_queue_state': {'queues.state': lambda s: s.app.queues.state('sample_queue')},
    'pause_queue': {'queues.pause': lambda s: s.app.queues.pause('sample_queue', reason='r')},
    'resume_queue': {'queues.resume': lambda s: s.app.queues.resume('sample_queue', reason='r')},
    'read_task_placement': {'tasks.state': lambda s: s.app.tasks.state('sample_task')},
    'run_task_alone': {'tasks.run_alone': lambda s: s.app.tasks.run_alone('sample_task', reason='r')},
    'share_task_again': {'tasks.share_again': lambda s: s.app.tasks.share_again('sample_task', reason='r')},
    'set_max_open': {'limits.set_max_open': lambda s: s.app.limits.set_max_open('sample_limit', max_open=3, reason='r')},
    'read_limit_state': {'limits.state': lambda s: s.app.limits.state('sample_limit')},
    'list_limit_runs': {'limits.list_runs': lambda s: s.app.limits.list_runs('sample_limit', page_size=5)},
    'register_feed_reader': {
        'feed.register': lambda s: s.app.feed.register(
            'sample_reader', start=perennial.FeedStart.NOW, max_lag=timedelta(minutes=5)
        )
    },
    'unregister_feed_reader': {'feed.unregister': lambda s: s.app.feed.unregister('sample_reader')},
    'read_feed': {'feed.acknowledge_and_read': lambda s: s.app.feed.acknowledge_and_read('sample_reader', acknowledge_to=_POSITION, max_wait=_WAIT)},
    'read_feed_position': {'feed.current_position': lambda s: s.app.feed.current_position()},
    'list_runs': {'ops.list_runs': lambda s: s.app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=5)},
    'read_health': {'ops.health': lambda s: s.app.ops.health()},
    'drain_worker': {'ops.drain_worker': lambda s: s.app.ops.drain_worker(perennial.WorkerId(1), reason='r')},
    'read_registered_workflow': {'ops.registered_workflow': lambda s: s.app.ops.registered_workflow('sample_flow')},
    'read_database_time': {'ops.database_time': lambda s: s.app.ops.database_time()},
    'replay_test': {'ops.replay_test': lambda s: s.app.ops.replay_test(max_runs=5)},
    'check_live': {'ops.check_live': lambda s: s.app.ops.check_live()},
    'install_outbox': {'ops.install_outbox': lambda s: s.app.ops.install_outbox('sample_app_database')},
}
