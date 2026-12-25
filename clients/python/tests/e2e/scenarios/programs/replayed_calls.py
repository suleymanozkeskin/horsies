"""Durable functions whose wake-ups run in different processes: a step input with a set of texts, which each process
iterates in its own order, and waits on the ends of runs whose values a value codec encodes or has erased."""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
WAIT_WINDOW: Final = timedelta(minutes=5)
TAGS: Final = frozenset({'amber', 'blue', 'cyan', 'green', 'red', 'rose', 'teal', 'violet'})
ERASED: Final = 'the key of this value is destroyed'
_MASK: Final = 0x5A


class MaskCodec:
    """Masks each stored value. An output that holds `ERASED` reads as a value whose key is destroyed."""

    def encode(self, data: bytes, context: horsies.CodecContext) -> bytes:
        return bytes(byte ^ _MASK for byte in data)

    def decode(self, data: bytes, context: horsies.CodecContext) -> bytes | None:
        plain = bytes(byte ^ _MASK for byte in data)
        return None if context.role is horsies.CodecRole.OUTPUT and ERASED.encode() in plain else plain


class Declined(horsies.Error, code='REPLAYED_DECLINED'):
    why: str
    amount: int


@dataclass(frozen=True)
class Tagged:
    tags: frozenset[str]


@horsies.signal('replayed_go_on', buffer_limit=4)
@dataclass(frozen=True)
class GoOn(horsies.Signal):
    reason: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    tagged_flow: horsies.DurableFunction[str, int, Any]
    watcher: horsies.DurableFunction[str, str, Any]


@functools.cache
def program() -> Program:
    shared = horsies.Execution.SHARED

    @horsies.task('replayed_count_tags', execution=shared, timeout=BODY_TIMEOUT, cancel_grace=timedelta(seconds=1))
    async def count_tags(attempt: horsies.AsyncAttempt, value: Tagged) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(len(value.tags))

    @horsies.durable_function(
        'replayed_tagged_flow', version=1, execution=shared, deadline=WORKFLOW_DEADLINE, other_targets=(count_tags,),
        signals=(GoOn,),
    )
    async def tagged_flow(ctx: horsies.AsyncWorkflowContext, label: str) -> horsies.WorkflowResult[int]:
        """Counts the tags in a step, waits for `GoOn`, and gives the count: the second wake-up replays the step."""
        _ = label
        counted = await ctx.run_step(count_tags, Tagged(tags=TAGS))
        match await ctx.wait_first(GoOn.arrival(), until=WAIT_WINDOW):
            case horsies.First() | horsies.TimeReached():
                pass
        match counted:
            case horsies.Completed(count):
                return horsies.Ok(count)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.durable_function('replayed_ends', version=1, execution=shared, deadline=WORKFLOW_DEADLINE)
    async def ends(ctx: horsies.AsyncWorkflowContext, how: str) -> horsies.WorkflowResult[str, Declined]:
        _ = ctx
        return horsies.Err(Declined(why='no funds', amount=7)) if how == 'declined' else horsies.Ok(ERASED)

    @horsies.durable_function(
        'replayed_watcher', version=1, execution=shared, deadline=WORKFLOW_DEADLINE, other_targets=(ends,)
    )
    async def watcher(ctx: horsies.AsyncWorkflowContext, how: str) -> horsies.WorkflowResult[str]:
        """Starts `replayed_ends` and says what its wait on the end of that run read."""
        started = await ctx.start(ends, how)
        assert isinstance(started, horsies.Started), started
        match await ctx.wait_first(horsies.ChangeOf.end(started.run), until=WAIT_WINDOW):
            case horsies.First(Declined(why=why, amount=amount)):
                return horsies.Ok(f'declined: {why}, {amount}')
            case horsies.First(horsies.NotRead(reason=horsies.ValueErased())):
                return horsies.Ok('erased')
            case other:
                raise AssertionError(f'the wait on the end of {how} read {other!r}')

    definitions = horsies.Definitions(tasks=(count_tags,), workflows=(tagged_flow, ends, watcher))
    return Program(definitions=definitions, tagged_flow=tagged_flow, watcher=watcher)


def _app_with_a_codec() -> horsies.AsyncHorsies:
    created = horsies.AsyncHorsies.create(
        program().definitions,
        database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=mixed_worker('replayed-codec', isolated=1, shared_seats=4),
        value_codec=MaskCodec(),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_plain':
            return worker_app(program().definitions, mixed_worker('replayed-plain', isolated=1, shared_seats=4))
        case 'app_codec':
            return _app_with_a_codec()
        case _:
            raise AttributeError(name)
