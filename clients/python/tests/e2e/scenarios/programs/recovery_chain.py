# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-01: the recovery chain.

Graph `recovery_chain`: A -> B -> {C, D} -> E -> F.
- A and B apply an effect and return.
- C and D are slow: they stand at the gates `slow:C` and `slow:D` (no retry: a lost attempt ends the node).
- E waits for AllOf(C.ended(), D.ended()) and reads both outcomes; E and F run on the queue `flt01_recovery`
  (`Cap.at_most(1)`).
- The end: output F, completes_when AllOf(F, C.ended(), D.ended()): the end join tolerates the lost nodes. (A plain
  C or D in the end join would end the run at the first failed member, before E and F run: the engine ends a graph as
  soon as its end join can no longer hold, and skips the nodes that have not begun.)

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.recovery_chain:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial

import perennial.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 4
SEATS_PER_SHARED_PROCESS: Final = 6
RECOVERY_QUEUE_NAME: Final = 'flt01_recovery'
RECOVERY_QUEUE: Final = perennial.Queue(RECOVERY_QUEUE_NAME, priority=5, cap=perennial.Cap.at_most(1))
SLOW_STAGE: Final = 'slow'


def slow_gate(label: str) -> str:
    return gate_name(SLOW_STAGE, label)


@dataclass(frozen=True)
class ChainIn:
    chain_id: str


@dataclass(frozen=True)
class StepOut:
    chain_id: str
    name: str


@dataclass(frozen=True)
class StepIn:
    chain_id: str
    after: StepOut
    """The value of the node before it (the chain through A and B)."""


@dataclass(frozen=True)
class AfterIn:
    chain_id: str
    c: perennial.sets.NodeOutcome[Done, Any]
    d: perennial.sets.NodeOutcome[Done, Any]


@dataclass(frozen=True)
class AfterOut:
    chain_id: str
    c_code: str
    d_code: str
    """The codes of the system failures that E read for C and D."""


@dataclass(frozen=True)
class FinalIn:
    chain_id: str
    after: AfterOut


@dataclass(frozen=True)
class Finished:
    chain_id: str
    seen: AfterOut


def outcome_code(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The code that a node outcome carries as a system failure; any other outcome gives its type name."""
    match outcome:
        case perennial.NotCompleted(reason=perennial.BuiltInFailure() as reason):
            return str(reason.code.value)
        case _:
            return type(outcome).__name__


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    recovery_chain: perennial.Graph[ChainIn, Finished]
    first: perennial.Task[ChainIn, StepOut, Any]
    second: perennial.Task[StepIn, StepOut, Any]
    slow: perennial.Task[Label, Done, Any]
    after: perennial.Task[AfterIn, AfterOut, Any]
    finish: perennial.Task[FinalIn, Finished, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    slow = gated_task('flt01_slow', SLOW_STAGE, mode, cooperative=False)

    @perennial.task('flt01_first', execution=execution, timeout=BODY_TIMEOUT)
    async def first(attempt: perennial.AsyncAttempt, value: ChainIn) -> perennial.TaskResult[StepOut]:
        await ledger.record_start_async('A', value.chain_id, facts_of(attempt))
        await ledger.apply_effect_async('A', value.chain_id, facts_of(attempt))
        return perennial.Ok(StepOut(chain_id=value.chain_id, name='A'))

    @perennial.task('flt01_second', execution=execution, timeout=BODY_TIMEOUT)
    async def second(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[StepOut]:
        await ledger.record_start_async('B', value.chain_id, facts_of(attempt))
        await ledger.apply_effect_async('B', value.chain_id, facts_of(attempt))
        return perennial.Ok(StepOut(chain_id=value.chain_id, name='B'))

    @perennial.task('flt01_after', execution=execution, timeout=BODY_TIMEOUT, queue=RECOVERY_QUEUE)
    async def after(attempt: perennial.AsyncAttempt, value: AfterIn) -> perennial.TaskResult[AfterOut]:
        await ledger.record_start_async('E', value.chain_id, facts_of(attempt))
        await ledger.apply_effect_async('E', value.chain_id, facts_of(attempt))
        return perennial.Ok(
            AfterOut(chain_id=value.chain_id, c_code=outcome_code(value.c), d_code=outcome_code(value.d))
        )

    @perennial.task('flt01_finish', execution=execution, timeout=BODY_TIMEOUT, queue=RECOVERY_QUEUE)
    async def finish(attempt: perennial.AsyncAttempt, value: FinalIn) -> perennial.TaskResult[Finished]:
        await ledger.record_start_async('F', value.chain_id, facts_of(attempt))
        await ledger.apply_effect_async('F', value.chain_id, facts_of(attempt))
        return perennial.Ok(Finished(chain_id=value.chain_id, seen=value.after))

    @perennial.graph(
        'flt01_recovery_chain', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(ChainIn(chain_id='check'),),
    )
    def recovery_chain(g: perennial.GraphBuilder, value: ChainIn) -> perennial.GraphEnd[Finished]:
        a = g.task('A', first, value)
        b = g.task('B', second, StepIn(chain_id=value.chain_id, after=a.value()), waits_for=perennial.AllOf(a))
        c = g.task('C', slow, Label(label='C'), waits_for=perennial.AllOf(b))
        d = g.task('D', slow, Label(label='D'), waits_for=perennial.AllOf(b))
        e = g.task(
            'E', after, AfterIn(chain_id=value.chain_id, c=c.outcome(), d=d.outcome()),
            waits_for=perennial.AllOf(c.ended(), d.ended()),
        )
        f = g.task('F', finish, FinalIn(chain_id=value.chain_id, after=e.value()), waits_for=perennial.AllOf(e))
        return g.end(output=f, completes_when=perennial.AllOf(f, c.ended(), d.ended()))

    definitions = perennial.Definitions(tasks=(first, second, slow, after, finish), workflows=(recovery_chain,))
    return Program(
        mode=mode, definitions=definitions, recovery_chain=recovery_chain, first=first, second=second, slow=slow,
        after=after, finish=finish,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'flt01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
