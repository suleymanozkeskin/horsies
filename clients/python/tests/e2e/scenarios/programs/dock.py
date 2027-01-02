# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario LIM-02: warehouse dock slots.

Three run limits, each `WhenFull.WAIT`:
- `lim02_dock` (2 open runs; the live bound is changed to 3) names the task `unload` and the durable `dock_session`.
- `lim02_door` (1 open run per key, key = the field `door`) names the durable `door_session`.
- `lim02_cool` (1 open run, `place_reuse_delay` 2 s) names the task `cool_down`.

`unload` stands at the gate `dock:<ref>` before its effect. `dock_session` runs the unlimited step `log_session`; a session
with `raises=True` raises at once and is quarantined while it holds its place. `door_session` runs the unlimited step
`door_hold`, which stands at the gate `door:<door>:<n>`. `dock_parent` (a durable) and `dock_graph` (a graph) each run
one `dock_session` as a child.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.dock:app_<mode>`; modes isolated and
shared_async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

DOCK_NAME: Final = 'lim02_dock'
DOCK_INITIAL_MAX_OPEN: Final = 2
DOCK_RAISED_MAX_OPEN: Final = 3
DOOR_NAME: Final = 'lim02_door'
COOL_NAME: Final = 'lim02_cool'
COOL_REUSE_DELAY: Final = timedelta(seconds=2)
DOCK_GATE: Final = 'dock'


def dock_gate(ref: str) -> str:
    """The gate that the unload `ref` waits at: one gate per unload, so the harness frees one place at a time."""
    return f'{DOCK_GATE}:{ref}'

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 8
"""Isolated seats: five gated unloads, their sessions and the wake-ups at once."""
SEATS_PER_SHARED_PROCESS: Final = 12

DOCK: Final = perennial.RunLimit(DOCK_NAME, initial_max_open=DOCK_INITIAL_MAX_OPEN, when_full=perennial.WhenFull.WAIT)
DOOR: Final = perennial.RunLimit(DOOR_NAME, initial_max_open=1, when_full=perennial.WhenFull.WAIT)
COOL: Final = perennial.RunLimit(
    COOL_NAME, initial_max_open=1, when_full=perennial.WhenFull.WAIT, place_reuse_delay=perennial.PlaceReuseDelay.from_take(COOL_REUSE_DELAY)
)


def door_gate(door: str, number: int) -> str:
    return f'door:{door}:{number}'


@dataclass(frozen=True)
class UnloadIn:
    ref: str


@dataclass(frozen=True)
class Unloaded:
    ref: str


@dataclass(frozen=True)
class SessionIn:
    ref: str
    raises: bool


@dataclass(frozen=True)
class SessionOut:
    ref: str


@dataclass(frozen=True)
class LogIn:
    ref: str


@dataclass(frozen=True)
class Logged:
    ref: str


@dataclass(frozen=True)
class DoorIn:
    door: str
    number: int


@dataclass(frozen=True)
class DoorOut:
    door: str
    number: int


@dataclass(frozen=True)
class HoldIn:
    door: str
    number: int


@dataclass(frozen=True)
class CoolIn:
    ref: str


@dataclass(frozen=True)
class Cooled:
    ref: str


@dataclass(frozen=True)
class ParentIn:
    ref: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    unload: perennial.Task[UnloadIn, Unloaded, Any]
    log_session: perennial.Task[LogIn, Logged, Any]
    door_hold: perennial.Task[HoldIn, DoorOut, Any]
    cool_down: perennial.Task[CoolIn, Cooled, Any]
    dock_session: perennial.DurableFunction[SessionIn, SessionOut, Any]
    door_session: perennial.DurableFunction[DoorIn, DoorOut, Any]
    dock_parent: perennial.DurableFunction[ParentIn, SessionOut, Any]
    dock_graph: perennial.Graph[ParentIn, SessionOut]


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'LIM-02 runs on async seats only (isolated and shared_async)'
    execution = mode.execution

    @perennial.task('lim02_unload', execution=execution, timeout=GATED_BODY_TIMEOUT, run_limit=DOCK)
    async def unload(attempt: perennial.AsyncAttempt, value: UnloadIn) -> perennial.TaskResult[Unloaded]:
        await ledger.record_start_async('unload', value.ref, facts_of(attempt))
        closed = await ledger.wait_gate_async(dock_gate(value.ref))
        if closed is not None:
            raise RuntimeError(f'unload {value.ref}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('unload', value.ref, facts_of(attempt))
        return perennial.Ok(Unloaded(ref=value.ref))

    @perennial.task('lim02_log_session', execution=execution, timeout=BODY_TIMEOUT)
    async def log_session(attempt: perennial.AsyncAttempt, value: LogIn) -> perennial.TaskResult[Logged]:
        await ledger.record_start_async('session', value.ref, facts_of(attempt))
        await ledger.apply_effect_async('session', value.ref, facts_of(attempt))
        return perennial.Ok(Logged(ref=value.ref))

    @perennial.task('lim02_door_hold', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def door_hold(attempt: perennial.AsyncAttempt, value: HoldIn) -> perennial.TaskResult[DoorOut]:
        key = f'{value.door}:{value.number}'
        await ledger.record_start_async('door', key, facts_of(attempt))
        closed = await ledger.wait_gate_async(door_gate(value.door, value.number))
        if closed is not None:
            raise RuntimeError(f'door {key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('door', key, facts_of(attempt))
        return perennial.Ok(DoorOut(door=value.door, number=value.number))

    @perennial.task('lim02_cool_down', execution=execution, timeout=BODY_TIMEOUT, run_limit=COOL)
    async def cool_down(attempt: perennial.AsyncAttempt, value: CoolIn) -> perennial.TaskResult[Cooled]:
        await ledger.record_start_async('cool', value.ref, facts_of(attempt))
        await ledger.apply_effect_async('cool', value.ref, facts_of(attempt))
        return perennial.Ok(Cooled(ref=value.ref))

    @perennial.durable_function(
        'lim02_dock_session', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), run_limit=DOCK
    )
    async def dock_session(ctx: perennial.AsyncWorkflowContext, value: SessionIn) -> perennial.WorkflowResult[SessionOut]:
        if value.raises:
            raise RuntimeError(f'session {value.ref} raised')
        match await ctx.run_step(log_session, LogIn(ref=value.ref)):
            case perennial.Completed():
                return perennial.Ok(SessionOut(ref=value.ref))
            case perennial.NotCompleted() as failed:
                return failed

    @perennial.durable_function(
        'lim02_door_session', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        run_limit=DOOR.per_key(field='door'),
    )
    async def door_session(ctx: perennial.AsyncWorkflowContext, value: DoorIn) -> perennial.WorkflowResult[DoorOut]:
        match await ctx.run_step(door_hold, HoldIn(door=value.door, number=value.number)):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failed:
                return failed

    @perennial.durable_function(
        'lim02_dock_parent', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(dock_session,)
    )
    async def dock_parent(ctx: perennial.AsyncWorkflowContext, value: ParentIn) -> perennial.WorkflowResult[SessionOut]:
        match await ctx.run_child(dock_session, SessionIn(ref=value.ref, raises=False)):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failed:
                return failed

    @perennial.graph(
        'lim02_dock_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(dock_session,),
        check_inputs=(ParentIn(ref='check'),),
    )
    def dock_graph(g: perennial.GraphBuilder, value: ParentIn) -> perennial.GraphEnd[SessionOut]:
        session = g.child('session', dock_session, SessionIn(ref=value.ref, raises=False))
        return g.end(output=session, completes_when=perennial.AllOf(session))

    definitions = perennial.Definitions(
        tasks=(unload, log_session, door_hold, cool_down),
        workflows=(dock_session, door_session, dock_parent, dock_graph),
    )
    return Program(
        mode=mode, definitions=definitions, unload=unload, log_session=log_session, door_hold=door_hold,
        cool_down=cool_down, dock_session=dock_session, door_session=door_session, dock_parent=dock_parent,
        dock_graph=dock_graph,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'lim02-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
