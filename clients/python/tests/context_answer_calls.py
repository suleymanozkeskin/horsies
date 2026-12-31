"""Every call of a durable body over a core context that gives fixed replies.

`CONTEXT_CALLS` lists, for each context call of the wire, the calls of a body that read its answer, by the name that the
TypeScript test uses too. A call that needs an earlier answer (the wait for a started step, the reply to a received
signal) gets it first: `before` holds these answers in the form of the wire.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Final, Literal, cast

import perennial
from perennial.core.durable import DurableContextEngine
from tests.json_values import Json
from tests.wire_answer_calls import (
    AWAITED_REPLY,
    FLOW_RUN,
    GRAPH_RUN,
    PRICE,
    TASK_RUN,
    SampleError,
    SampleQuestion,
    SampleSignal,
    sample_flow,
    sample_graph,
    sample_task,
)
from tests.wire_answer_samples import WireReplyBytes

_WAIT: Final = timedelta(seconds=1)
_KEY: Final = perennial.Once('sample key', keep=timedelta(minutes=1))
_STOP: Final = perennial.RunningSteps.STOP_RUNNING_STEPS
_PATCH: Final = perennial.Patch('sample_patch')
_STARTED_TASK: Final = uuid.UUID('0192f6b0-0000-7000-8000-0000000000d1')
_STARTED_CHILD: Final = uuid.UUID('0192f6b0-0000-7000-8000-0000000000d2')


@perennial.database_step_task('sample_database_step', timeout=timedelta(seconds=10))
async def sample_database_step(tx: perennial.AsyncCallerTransaction[Any], value: int) -> perennial.DatabaseStepResult[int, SampleError]:
    _ = tx
    return perennial.Ok(value)


_LIMIT: Final = perennial.RunLimit('sample_limit', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)


@perennial.task('sample_limited_task', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=10), run_limit=_LIMIT)
async def sample_limited_task(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int, SampleError]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'sample_limited_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    signals=(SampleSignal,),
    run_limit=_LIMIT,
)
async def sample_limited_flow(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int, SampleError]:
    _ = ctx
    return perennial.Ok(value)


ERASED: Final = b'erased'
"""The encoded bytes of a value that `SampleCodec` can no longer read."""

ENCODED: Final = b'encoded '
"""The start of the encoded bytes of a value that `SampleCodec` reads."""


class SampleCodec:
    """A value codec. The TypeScript test has the same one."""

    def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
        _ = context
        return ENCODED + data

    def decode(self, data: bytes, context: perennial.CodecContext) -> bytes | None:
        _ = context
        return None if data == ERASED else data.removeprefix(ENCODED)


type Replies = Sequence[tuple[bool, WireReplyBytes]]


class ContextStandIn:
    """A core context that answers the calls of a body with fixed replies, in order."""

    input_bytes: Final = b'1'
    origin: Final[Mapping[str, str]] = {'kind': 'SENT_BY_CALLER'}
    root_origin: Final[Mapping[str, str]] = {'kind': 'SENT_BY_CALLER'}

    def __init__(self, replies: Replies) -> None:
        self._replies = deque((answered, reply.meta, reply.values) for answered, reply in replies)

    def _next(self) -> tuple[bool, bytes, bytes]:
        assert self._replies, 'the body made more calls than the test gave replies for'
        return self._replies.popleft()

    def dispatch_wire_async(self, meta: bytes, values: bytes) -> asyncio.Future[tuple[bool, bytes, bytes]]:
        _ = (meta, values)
        reply: asyncio.Future[tuple[bool, bytes, bytes]] = asyncio.get_running_loop().create_future()
        reply.set_result(self._next())
        return reply

    def segment_steps_left(self) -> tuple[bool, bytes, bytes]:
        return self._next()

    def new_segment(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        _ = (meta, values)
        return self._next()


type Body = Callable[[perennial.AsyncWorkflowContext], Awaitable[object]]

type MemberKind = Literal[
    'STEP',
    'TASK_END',
    'WORKFLOW_END',
    'WORKFLOW_STATE',
    'TASK_PUBLISHED',
    'WORKFLOW_PUBLISHED',
    'REPLY',
    'SIGNAL',
    'END_REQUEST',
]
"""What a member of a wait waits for. The answer of the core for a member has the form of this kind."""


@dataclass(frozen=True)
class ContextCall:
    """A call of a durable body. `before` holds the answers of the wire calls that the body makes first, and `after` the
    answers of the ones that it can make after the answer under test. `members` are the members of a wait, and `early`
    the signals that end `wait_all` early, in the order in which the body gives them."""

    body: Body
    before: tuple[WireReplyBytes, ...] = field(default=())
    after: tuple[WireReplyBytes, ...] = field(default=())
    members: tuple[MemberKind, ...] = field(default=())
    early: tuple[MemberKind, ...] = field(default=())


def _answer(answer: Json, values: bytes = b'') -> WireReplyBytes:
    return WireReplyBytes(json.dumps({'answer': answer}).encode('utf-8'), values)


_TASK_STEP: Final = _answer({'step_seq': 3, 'kind': 'QUEUED_TASK', 'task_run_id': str(_STARTED_TASK), 'child_workflow_run_id': None})
_CHILD_STEP: Final = _answer(
    {'step_seq': 3, 'kind': 'CHILD_WORKFLOW', 'task_run_id': None, 'child_workflow_run_id': str(_STARTED_CHILD)}
)
_COMPUTE: Final = _answer({'kind': 'compute_now', 'slot': 0})
_COMPUTED: Final = _answer({'kind': 'succeeded', 'output': {'offset': 0, 'length': 1}}, b'1')
_REQUEST_ID: Final = _answer('0192f6b0-0000-7000-8000-0000000000d3')
"""The answer of `new_id`: a signal records the id of its request before it is sent."""
_QUESTION: Final = _answer(
    {
        'kind': 'signal_received',
        'member': 0,
        'signal': {
            'signal_seq': '1',
            'payload': {'offset': 0, 'length': 7},
            'match_key': None,
            'sent_at': 1_700_000_000_000_000,
            'dedup_digest': '0192f6b0-0000-7000-8000-0000000000c1',
        },
    },
    b'{"n":1}',
)


# SAFETY: a wait member of any kind: `wait_first` and `wait_all` have one overload for each count of members, and each test passes the count that the call takes.
type Member = Callable[[perennial.AsyncWorkflowContext], Awaitable[Any]]


async def _task_step(ctx: perennial.AsyncWorkflowContext) -> object:
    return await ctx.start_step(sample_task, 1)


async def _durable_child(ctx: perennial.AsyncWorkflowContext) -> object:
    return await ctx.start_child(sample_flow, 1, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)


async def _graph_child(ctx: perennial.AsyncWorkflowContext) -> object:
    return await ctx.start_child(sample_graph, 1, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)


def _change[A](member: perennial.WaitAllMember[A]) -> Member:
    async def make(ctx: perennial.AsyncWorkflowContext) -> object:
        _ = ctx
        return member

    return make


@dataclass(frozen=True)
class _SampleMember:
    """A member of a wait. `before`: the answer of the call that makes it."""

    kind: MemberKind
    make: Member
    before: tuple[WireReplyBytes, ...] = ()


def _change_member[A](kind: MemberKind, member: perennial.WaitAllMember[A]) -> _SampleMember:
    return _SampleMember(kind, _change(member))


_MEMBERS: Final[Mapping[str, _SampleMember]] = {
    'task step': _SampleMember('STEP', _task_step, (_TASK_STEP,)),
    'durable child': _SampleMember('STEP', _durable_child, (_CHILD_STEP,)),
    'graph child': _SampleMember('STEP', _graph_child, (_CHILD_STEP,)),
    'end of a task run': _change_member('TASK_END', perennial.ChangeOf.end(TASK_RUN)),
    'end of a durable run': _change_member('WORKFLOW_END', perennial.ChangeOf.end(FLOW_RUN)),
    'end of a graph run': _change_member('WORKFLOW_END', perennial.ChangeOf.end(GRAPH_RUN)),
    'state of a durable run': _change_member('WORKFLOW_STATE', perennial.ChangeOf.state(FLOW_RUN)),
    'state of a graph run': _change_member('WORKFLOW_STATE', perennial.ChangeOf.state(GRAPH_RUN)),
    'published by a task run': _change_member('TASK_PUBLISHED', perennial.ChangeOf.published(TASK_RUN, PRICE)),
    'published by a durable run': _change_member('WORKFLOW_PUBLISHED', perennial.ChangeOf.published(FLOW_RUN, PRICE)),
    'published by a graph run': _change_member('WORKFLOW_PUBLISHED', perennial.ChangeOf.published(GRAPH_RUN, PRICE)),
    'reply': _change_member('REPLY', perennial.ChangeOf.reply(AWAITED_REPLY)),
}
"""The members that both waits take, by their name."""

def _wait_first_of(member: _SampleMember) -> ContextCall:
    async def body(ctx: perennial.AsyncWorkflowContext) -> object:
        waited = await member.make(ctx)
        return await ctx.wait_first(perennial.Named('signal', SampleSignal.arrival()), perennial.Named('waited', waited), until=_WAIT)

    return ContextCall(body, member.before, members=('SIGNAL', member.kind))


def _wait_first_arrival(kind: MemberKind, arrival: perennial.SignalArrival[Any]) -> ContextCall:
    async def body(ctx: perennial.AsyncWorkflowContext) -> object:
        task_end = perennial.ChangeOf.end(TASK_RUN)
        return await ctx.wait_first(perennial.Named('waited', arrival), perennial.Named('task_end', task_end), until=_WAIT)

    return ContextCall(body, members=(kind, 'TASK_END'))


def _wait_first_list_of(member: _SampleMember) -> ContextCall:
    async def body(ctx: perennial.AsyncWorkflowContext) -> object:
        waited = await member.make(ctx)
        return await ctx.wait_first_list([waited], until=_WAIT)

    return ContextCall(body, member.before, members=(member.kind,))


def _wait_arrival(kind: MemberKind, arrival: perennial.SignalArrival[Any]) -> ContextCall:
    async def body(ctx: perennial.AsyncWorkflowContext) -> object:
        return await ctx.wait(arrival, until=_WAIT)

    return ContextCall(body, members=(kind,))


def _wait_all_of(member: _SampleMember) -> ContextCall:
    async def body(ctx: perennial.AsyncWorkflowContext) -> object:
        waited = await member.make(ctx)
        return await ctx.wait_all(waited, on_signal=(SampleSignal.arrival(), perennial.EndRequest.arrival()), until=_WAIT)

    return ContextCall(body, member.before, members=(member.kind,), early=('SIGNAL', 'END_REQUEST'))


def _wait_all_list_of(member: _SampleMember) -> ContextCall:
    async def body(ctx: perennial.AsyncWorkflowContext) -> object:
        waited = await member.make(ctx)
        return await ctx.wait_all_list([waited], on_signal=(SampleSignal.arrival(),), until=_WAIT)

    return ContextCall(body, member.before, members=(member.kind,), early=('SIGNAL',))


async def _reply(ctx: perennial.AsyncWorkflowContext) -> object:
    received = await ctx.wait(SampleQuestion.arrival(), until=_WAIT)
    assert isinstance(received, perennial.SignalReceived), received
    return await ctx.reply(received, 1)


async def _stop_steps(ctx: perennial.AsyncWorkflowContext) -> object:
    return await ctx.stop_steps(await ctx.start_step(sample_task, 1))


async def _of_context(read: Callable[[perennial.AsyncWorkflowContext], object], ctx: perennial.AsyncWorkflowContext) -> object:
    """The outcome of a member of the context that is no coroutine."""
    return read(ctx)


CONTEXT_CALLS: Final[Mapping[str, Mapping[str, ContextCall]]] = {
    'run_step': {'ctx.run_step': ContextCall(lambda ctx: ctx.run_step(sample_task, 1))},
    'start_step': {'ctx.start_step': ContextCall(lambda ctx: ctx.start_step(sample_task, 1))},
    'start_steps': {
        'ctx.start_steps': ContextCall(lambda ctx: ctx.start_steps(sample_task, [perennial.StepItem(1), perennial.StepItem(2)])),
    },
    'run_inline_step': {'ctx.run_inline_step': ContextCall(lambda ctx: ctx.run_inline_step(sample_task, 1))},
    'run_database_step': {'ctx.run_database_step': ContextCall(lambda ctx: ctx.run_database_step(sample_database_step, 1))},
    'run_child': {
        'ctx.run_child (durable)': ContextCall(lambda ctx: ctx.run_child(sample_flow, 1)),
        'ctx.run_child (graph)': ContextCall(lambda ctx: ctx.run_child(sample_graph, 1)),
    },
    'start_child': {
        'ctx.start_child (durable)': ContextCall(_durable_child),
        'ctx.start_child (graph)': ContextCall(_graph_child),
    },
    'sleep': {'ctx.sleep': ContextCall(lambda ctx: ctx.sleep(_WAIT))},
    'stop_steps': {'ctx.stop_steps': ContextCall(_stop_steps, (_TASK_STEP,))},
    'record_begin': {'ctx.record (again)': ContextCall(lambda ctx: ctx.record(lambda: 1), after=(_COMPUTED,))},
    'record_finish': {'ctx.record': ContextCall(lambda ctx: ctx.record(lambda: 1), (_COMPUTE,))},
    'patch_applies': {'ctx.patch_applies': ContextCall(lambda ctx: ctx.patch_applies(_PATCH))},
    'now': {'ctx.now': ContextCall(lambda ctx: ctx.now())},
    'new_id': {'ctx.new_id': ContextCall(lambda ctx: ctx.new_id())},
    'publish': {'ctx.publish': ContextCall(lambda ctx: ctx.publish(PRICE, 1))},
    'send': {
        'ctx.send': ContextCall(lambda ctx: ctx.send(sample_task, 1)),
        'ctx.send_keyed': ContextCall(lambda ctx: ctx.send_keyed(sample_task, 1, key=_KEY)),
        'ctx.send (limited)': ContextCall(lambda ctx: ctx.send(sample_limited_task, 1)),
        'ctx.send_keyed (limited)': ContextCall(lambda ctx: ctx.send_keyed(sample_limited_task, 1, key=_KEY)),
    },
    'start': {
        'ctx.start (durable)': ContextCall(lambda ctx: ctx.start(sample_flow, 1)),
        'ctx.start (graph)': ContextCall(lambda ctx: ctx.start(sample_graph, 1)),
        'ctx.start_keyed (durable)': ContextCall(lambda ctx: ctx.start_keyed(sample_flow, 1, key=_KEY)),
        'ctx.start_keyed (graph)': ContextCall(lambda ctx: ctx.start_keyed(sample_graph, 1, key=_KEY)),
        'ctx.start (limited)': ContextCall(lambda ctx: ctx.start(sample_limited_flow, 1)),
        'ctx.start_keyed (limited)': ContextCall(lambda ctx: ctx.start_keyed(sample_limited_flow, 1, key=_KEY)),
    },
    'signal': {
        'ctx.signal': ContextCall(lambda ctx: ctx.signal(FLOW_RUN, SampleSignal(n=1)), (_REQUEST_ID,)),
        'ctx.signal (question)': ContextCall(lambda ctx: ctx.signal(FLOW_RUN, SampleQuestion(n=1)), (_REQUEST_ID,)),
    },
    'signal_or_start': {
        'ctx.signal_or_start (durable)': ContextCall(
            lambda ctx: ctx.signal_or_start(sample_flow, 1, SampleSignal(n=1), key=_KEY)
        ),
        'ctx.signal_or_start (graph)': ContextCall(
            lambda ctx: ctx.signal_or_start(sample_graph, 1, SampleSignal(n=1), key=_KEY)
        ),
        'ctx.signal_or_start (question)': ContextCall(
            lambda ctx: ctx.signal_or_start(sample_flow, 1, SampleQuestion(n=1), key=_KEY)
        ),
        'ctx.signal_or_start (limited)': ContextCall(
            lambda ctx: ctx.signal_or_start(sample_limited_flow, 1, SampleSignal(n=1), key=_KEY)
        ),
    },
    'reply': {'ctx.reply': ContextCall(_reply, (_QUESTION,))},
    'request_end': {
        'ctx.request_end': ContextCall(lambda ctx: ctx.request_end(FLOW_RUN, window=_WAIT, reason='a reason'))
    },
    'command_workflow_run': {
        'ctx.cancel (workflow)': ContextCall(lambda ctx: ctx.cancel(FLOW_RUN, running_steps=_STOP, reason='a reason')),
        'ctx.pause': ContextCall(lambda ctx: ctx.pause(FLOW_RUN, reason='a reason')),
        'ctx.resume': ContextCall(lambda ctx: ctx.resume(FLOW_RUN, reason='a reason')),
        'ctx.unblock': ContextCall(lambda ctx: ctx.unblock(FLOW_RUN, quarantine=perennial.QuarantineId(1), reason='a reason')),
        'ctx.fail': ContextCall(lambda ctx: ctx.fail(FLOW_RUN, running_steps=_STOP, reason='a reason')),
        'ctx.move_to_version': ContextCall(lambda ctx: ctx.move_to_version(FLOW_RUN, version=1, reason='a reason')),
    },
    'cancel_task_run': {
        'ctx.cancel (task, stop if running)': ContextCall(
            lambda ctx: ctx.cancel(TASK_RUN, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='a reason')
        ),
        'ctx.cancel (task, only if not running)': ContextCall(
            lambda ctx: ctx.cancel(TASK_RUN, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='a reason')
        ),
    },
    'read_other_run': {
        'ctx.state (task)': ContextCall(lambda ctx: ctx.state(TASK_RUN)),
        'ctx.state (durable)': ContextCall(lambda ctx: ctx.state(FLOW_RUN)),
        'ctx.state (graph)': ContextCall(lambda ctx: ctx.state(GRAPH_RUN)),
        'ctx.published (task)': ContextCall(lambda ctx: ctx.published(TASK_RUN, PRICE)),
        'ctx.published (durable)': ContextCall(lambda ctx: ctx.published(FLOW_RUN, PRICE)),
        'ctx.published (graph)': ContextCall(lambda ctx: ctx.published(GRAPH_RUN, PRICE)),
    },
    'wait_first': {
        'ctx.wait (signal)': _wait_arrival('SIGNAL', SampleSignal.arrival()),
        'ctx.wait (question)': _wait_arrival('SIGNAL', SampleQuestion.arrival()),
        'ctx.wait (end request)': _wait_arrival('END_REQUEST', perennial.EndRequest.arrival()),
        'ctx.wait_first (signal)': _wait_first_arrival('SIGNAL', SampleSignal.arrival()),
        'ctx.wait_first (question)': _wait_first_arrival('SIGNAL', SampleQuestion.arrival()),
        'ctx.wait_first (end request)': _wait_first_arrival('END_REQUEST', perennial.EndRequest.arrival()),
        **{f'ctx.wait_first ({name})': _wait_first_of(member) for name, member in _MEMBERS.items()},
        'ctx.wait_first_list (task step)': _wait_first_list_of(_MEMBERS['task step']),
    },
    'wait_all': {
        **{f'ctx.wait_all ({name})': _wait_all_of(member) for name, member in _MEMBERS.items()},
        'ctx.wait_all_list (task step)': _wait_all_list_of(_MEMBERS['task step']),
    },
    'segment_steps_left': {
        'ctx.segment_steps_left': ContextCall(lambda ctx: _of_context(lambda read: read.segment_steps_left(), ctx))
    },
    'new_segment': {
        'ctx.new_segment': ContextCall(lambda ctx: _of_context(lambda read: read.new_segment(sample_flow, 1), ctx))
    },
}


def context_over(replies: Replies) -> perennial.AsyncWorkflowContext:
    # SAFETY: the context uses only the members of the core context that the stand-in has
    core = cast('Any', ContextStandIn(replies))
    return perennial.AsyncWorkflowContext(DurableContextEngine(core, 'sample_flow', value_codec=SampleCodec()))
