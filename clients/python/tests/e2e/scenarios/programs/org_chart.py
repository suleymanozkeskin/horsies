# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-07: an org-chart walk that reaches the depth limit, and a chain of end hooks that reaches it.

Durable `walk`: it stamps its own level (the effect `visit`), and while its level is below `LAST_LEVEL` it runs the next
level as a child (`walk`, `level + 1`) and answers the child's `Depth` with its own level; at `LAST_LEVEL` it answers
`Depth(level, level)`. A run of `walk` at a depth below the tree limit completes; the run at the limit cannot start
its child.

Durable `chain_<k>` for `k` in `0..CHAIN_DEFINITIONS - 1`: each stamps its level (the effect `stamp`) and has the run end
hook `chain_<k + 1>` (the last one has none). The input of `chain_0` is `Level`; the input of `chain_<k>` for `k > 0` is the
hook input of `chain_<k - 1>`, so its type nests one level deeper at each `k`. A hook run is one level deeper than the
run that it hooks: the hook of the run at the depth limit is not started.

`program(mode)` builds the definitions; `app_<mode>` is the worker app (shared_async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

TREE_DEPTH_LIMIT: Final = 32
"""`WORKFLOW_TREE_DEPTH_MAXIMUM` of the core (crossclient/bounds.toml): the deepest run of a tree has depth 32 (the root
has depth 0), and a run at depth 32 cannot start a child or a hook run."""
LAST_LEVEL: Final = 40
"""The level at which `walk` stops recursing: above the tree limit, so a walk from level 0 never reaches it."""
CHAIN_DEFINITIONS: Final = TREE_DEPTH_LIMIT + 2
"""`chain_0` to `chain_33`: the runs at depth 0 to 32 run, and `chain_33` is the hook that the depth limit refuses."""
SHALLOW_START_LEVEL: Final = 30
"""The start level of the control walk: it descends from level 30 to `LAST_LEVEL`, ten levels, within the limit."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 12


@dataclass(frozen=True)
class Walk:
    label: str
    level: int


@dataclass(frozen=True)
class Depth:
    level: int
    deepest: int


@dataclass(frozen=True)
class Level:
    level: int


@dataclass(frozen=True)
class Done:
    level: int


@dataclass(frozen=True)
class Stamp:
    key: str


@dataclass(frozen=True)
class Stamped:
    key: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    walk: horsies.DurableFunction[Walk, Depth, Any]
    chains: tuple[Any, ...]
    visit: Any
    stamp: Any


def _stamp_task(name: str, effect: str, execution: horsies.Execution) -> horsies.Task[Stamp, Stamped, Never]:
    @horsies.task(name, execution=execution, timeout=BODY_TIMEOUT)
    async def body(attempt: horsies.AsyncAttempt, value: Stamp) -> horsies.TaskResult[Stamped]:
        await ledger.record_start_async(effect, value.key, facts_of(attempt))
        await ledger.apply_effect_async(effect, value.key, facts_of(attempt))
        return horsies.Ok(Stamped(key=value.key))

    return body


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'CMP-07 runs on async bodies'
    execution = mode.execution
    visit = _stamp_task('cmp07_visit', 'visit', execution)
    stamp = _stamp_task('cmp07_stamp', 'stamp', execution)

    @horsies.durable_function('cmp07_walk', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def walk(ctx: horsies.AsyncWorkflowContext, value: Walk) -> horsies.WorkflowResult[Depth]:
        match await ctx.run_step(visit, Stamp(key=f'{value.label}:{value.level}')):
            case horsies.NotCompleted() as failure:
                return failure
            case horsies.Completed():
                pass
        if value.level >= LAST_LEVEL:
            return horsies.Ok(Depth(level=value.level, deepest=value.level))
        match await ctx.run_child(walk, Walk(label=value.label, level=value.level + 1)):
            case horsies.Completed(below):
                return horsies.Ok(Depth(level=value.level, deepest=below.deepest))
            case horsies.NotCompleted() as failure:
                return failure

    input_types: list[object] = [Level]
    for _ in range(1, CHAIN_DEFINITIONS):
        input_types.append(horsies.RunEndHookInput[input_types[-1], Done, object])
    chains: list[horsies.DurableFunction[object, Done, object]] = []
    hook_target: horsies.DurableFunction[object, Done, object] | None = None
    for level in range(CHAIN_DEFINITIONS - 1, -1, -1):
        chains.append(_chain_definition(level, input_types[level], hook_target, stamp, execution))
        hook_target = chains[-1]
    chains.reverse()
    definitions = horsies.Definitions(tasks=(visit, stamp), workflows=(walk, *chains))
    return Program(mode=mode, definitions=definitions, walk=walk, chains=tuple(chains), visit=visit, stamp=stamp)


def _chain_definition(
    level: int,
    input_type: object,  # SAFETY: the chain input type is built at run time as a nested RunEndHookInput expression; it is assigned to the body annotation of the dynamically built durable function
    hook_target: horsies.DurableFunction[object, Done, object] | None,
    stamp: horsies.Task[Stamp, Stamped, Never],
    execution: horsies.Execution,
) -> horsies.DurableFunction[object, Done, object]:
    async def body(ctx: horsies.AsyncWorkflowContext, value: object) -> horsies.WorkflowResult[Done]:  # SAFETY: the chain body reads no input value; the body annotation is replaced at run time by input_type, of the chain's level
        _ = value
        match await ctx.run_step(stamp, Stamp(key=str(level))):
            case horsies.Completed():
                return horsies.Ok(Done(level=level))
            case horsies.NotCompleted() as failure:
                return failure
            case _:
                raise AssertionError(f'cmp07 chain {level}: unexpected step outcome')

    body.__annotations__ = {'ctx': horsies.AsyncWorkflowContext, 'value': input_type, 'return': horsies.WorkflowResult[Done]}
    hooks = () if hook_target is None else (horsies.EndHook.workflow(hook_target),)
    return horsies.durable_function(
        f'cmp07_chain_{level}', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, end_hooks=hooks
    )(body)


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'cmp07-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (shared_async)."""
    for mode in (Mode.SHARED_ASYNC,):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
