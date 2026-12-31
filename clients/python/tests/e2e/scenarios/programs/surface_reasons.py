"""Live feature-surface program: reasons, records and outcomes of the durable and operator surfaces.

Tasks:
- `sr_echo(Label)` answers `Done`.
- `sr_decline(Label)` returns the declared error `Declined`.
- `sr_gated(Label)` records its start, waits at the gate `sr_gate:<label>` and answers `Done`.
- `sr_raise_task(Label)` raises, so its step ends `BuiltInFailure(UNHANDLED_EXCEPTION)`.
- `sr_cooperate(Label)` records its start and returns the stop request that its body sees.
- `sr_thread_stuck(Label)` sleeps while holding a shared thread seat under a 1 s timeout.
- `sr_thread_neighbour(Label)` sleeps for the same time beside a stuck task under a long timeout.
- `sr_own_command(Label)` cancels the task run that runs it and answers `OwnReport`.

Workflows:
- `sr_send_missing(Label)` sends a task that the definitions do not list (`SENT_RUN_NOT_IN_DEFINITIONS`).
- `sr_end_hook_missing(Label)` declares an end hook whose target the definitions do not list
  (`END_HOOK_TARGET_NOT_IN_DEFINITIONS`).
- `sr_step_deploy(Label)` sends with an unregistered retention class (`STEP_START_DEPLOYMENT_PROBLEM`).
- `sr_segmenter(Label)` version 1 returns a new segment that names version 2, which is not registered
  (`NEW_SEGMENT_VERSION_NOT_REGISTERED`).
- `sr_wait_go(Label)` waits for the signal `Go` and answers `Done`.
- `sr_wait_rank(Label)` waits for eight `Go` arrivals and answers the winning position and signal.
- `sr_wait_timeout(Label)` waits one second for `Go` and answers `TimeReached`.
- `sr_wait_end(Label)` waits for an end request or `Go` and answers which came first.
- `sr_limited(Label)` versions 1 and 2 wait for `Go` and answer `Versioned`; each version has its own run limit.
- `sr_move_signal(Label)` version 1 declares `Extra`, version 2 does not; both wait for `Go`.
- `sr_keyed(Label)` runs the gated task and answers its `Done`.
- `sr_child(Label)` and `sr_parent(Label)` run a child durable function and answer its `Done`.
- `sr_return_declared(Label)` returns a declared error object, not `Err`.
- `sr_return_failed(Label)` returns the failed outcome of a step that raised.
- `sr_return_nested(Label)` returns the failed outcome of the child `sr_return_failed`.
- `sr_graph(Label)` builds one `sr_echo` node.
- `sr_always_raise(Label)` raises on every wake-up, so the run quarantines with `WORKFLOW_CODE_RAISED`.
- `sr_pause_poison(Label)` runs an inline step that waits at a gate while paused.

`app` is the full worker app with a scheduler; `app_subset` registers only `sr_echo`; `app_outbox` serves the subset
with the optional outbox app database named by `OUTBOX_URL_VARIABLE`; `app_crash_one` and `app_drain_clock` are the
workers with one wake-up crash and a long thread drain window.
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never, assert_never, cast
from zoneinfo import ZoneInfo

import perennial

import perennial.sets
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_g import worker_app_with_scheduler
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    mixed_worker,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SIGNAL_WINDOW: Final = timedelta(minutes=10)
SHORT_WAIT: Final = timedelta(seconds=1)
OUTBOX_NAME: Final = 'surface_outbox'
OUTBOX_URL_VARIABLE: Final = 'PERENNIAL_SURFACE_OUTBOX_URL'
END_WINDOW: Final = timedelta(seconds=5)
UTC: Final = ZoneInfo('UTC')
ISO_PROCESSES: Final = 2
SHARED_SEATS: Final = 4
THREAD_STUCK_SLEEP: Final = 120.0
DRAIN_DEADLINE_SECONDS: Final = 45
"""The `max_drain_time` of the shared thread child of the drain-clock worker: above one snapshot interval."""


@perennial.signal('sr_go', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(perennial.Signal):
    note: str


@perennial.signal('sr_extra', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Extra(perennial.Signal):
    note: str


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


@dataclass(frozen=True)
class WaitSeen:
    position: int
    outcome: str
    note: str
    match_key: str
    window_ok: bool


@dataclass(frozen=True)
class Versioned:
    label: str
    version: int


@dataclass(frozen=True)
class OwnReport:
    outcome_class: str
    reason_class: str
    subject_call: str | None


class Declined(perennial.Error, code='SR_DECLINED'):
    label: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    subset_definitions: perennial.Definitions
    sr_echo: perennial.Task[Label, Done, Never]
    sr_decline: perennial.Task[Label, Done, Declined]
    sr_gated: perennial.Task[Label, Done, Never]
    sr_raise_task: perennial.Task[Label, Done, Never]
    sr_cooperate: perennial.Task[Label, Done, Never]
    sr_thread_stuck: perennial.Task[Label, Done, Never]
    sr_thread_neighbour: perennial.Task[Label, Done, Never]
    sr_own_command: perennial.Task[Label, OwnReport, Never]
    sr_other_task: perennial.Task[Label, Done, Never]
    sr_pause_kill: perennial.Task[Label, Done, Never]
    sr_ghost_task: perennial.Task[Label, Done, Never]
    sr_ghost_hook: perennial.Task[Label, Done, Never]
    sr_send_missing: perennial.DurableFunction[Label, Done, Never]
    sr_end_hook_missing: perennial.DurableFunction[Label, Done, Never]
    sr_step_deploy: perennial.DurableFunction[Label, Done, Never]
    sr_segmenter_1: perennial.DurableFunction[Label, Done, Never]
    sr_segmenter_2: perennial.DurableFunction[Label, Done, Never]
    sr_wait_go: perennial.DurableFunction[Label, Done, Never]
    sr_wait_rank: perennial.DurableFunction[Label, WaitSeen, Never]
    sr_wait_timeout: perennial.DurableFunction[Label, WaitSeen, Never]
    sr_wait_end: perennial.DurableFunction[Label, WaitSeen, Never]
    sr_limited_1: perennial.DurableFunction[Label, Versioned, Never]
    sr_limited_2: perennial.DurableFunction[Label, Versioned, Never]
    sr_move_signal_1: perennial.DurableFunction[Label, Versioned, Never]
    sr_move_signal_2: perennial.DurableFunction[Label, Versioned, Never]
    sr_keyed: perennial.DurableFunction[Label, Done, Never]
    sr_child: perennial.DurableFunction[Label, Done, Never]
    sr_parent: perennial.DurableFunction[Label, Done, Never]
    sr_return_declared: perennial.DurableFunction[Label, Done, Never]
    sr_return_failed: perennial.DurableFunction[Label, Done, Never]
    sr_return_nested: perennial.DurableFunction[Label, Done, Never]
    sr_graph: perennial.Graph[Label, Done]
    sr_always_raise: perennial.DurableFunction[Label, Done, Never]
    sr_pause_poison: perennial.DurableFunction[Label, Done, Never]
    code_schedule: perennial.Schedule


def gate_name(label: str) -> str:
    return f'sr_gate:{label}'


_POSITION_NAMES: Final = (
    'First', 'Second', 'Third', 'Fourth', 'Fifth', 'Sixth', 'Seventh', 'Eighth',
)


async def _send_through_alias(
    ctx_like: perennial.AsyncWorkflowContext,
    task: perennial.Task[Label, Done, Never],
    value: Label,
    retention: perennial.Retention,
) -> perennial.sets.RecordedSendOutcome[perennial.TaskRunRef[Label, Done, Never]]:
    return await ctx_like.send(task, value, retention=retention)


async def _run_step_with_hooks_through_alias(
    ctx_like: perennial.AsyncWorkflowContext, task: perennial.Task[Label, Done, Never], value: Label
) -> perennial.sets.StepOutcome[Done, Never]:
    return await ctx_like.run_step(task, value, end_hooks=(perennial.EndHook.task(program().sr_ghost_hook),))


def _new_segment_through_alias(
    ctx_like: perennial.AsyncWorkflowContext, workflow: perennial.DurableFunction[Label, Done, Never], value: Label
) -> perennial.Ok[perennial.NewSegment] | perennial.Err[perennial.NewSegmentWithOpenSteps] | perennial.Err[perennial.InvalidCall[perennial.sets.RecordedValueInvalid]]:
    return ctx_like.new_segment(workflow, value)


@functools.cache
def program() -> Program:
    execution = perennial.Execution.SHARED
    thread_execution = perennial.Execution.ISOLATED

    @perennial.task('sr_echo', execution=execution, timeout=BODY_TIMEOUT)
    async def sr_echo(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_decline', execution=execution, timeout=BODY_TIMEOUT)
    async def sr_decline(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done, Declined]:
        _ = attempt
        return perennial.Err(Declined(label=value.label))

    @perennial.task('sr_gated', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def sr_gated(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('sr_gated', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(gate_name(value.label))
        if closed is not None:
            raise RuntimeError(f'sr_gated {value.label}: the gate {closed.gate} was never opened')
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_raise_task', execution=execution, timeout=BODY_TIMEOUT)
    async def sr_raise_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        raise RuntimeError(f'sr_raise_task {value.label}: deliberate fault')

    @perennial.task('sr_cooperate', execution=thread_execution, timeout=GATED_BODY_TIMEOUT)
    async def sr_cooperate(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('sr_cooperate', value.label, facts_of(attempt))
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            request = attempt.stop_request()
            if isinstance(request, perennial.StopRequested):
                return request
            await asyncio.sleep(0.05)
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_thread_stuck', execution=execution, timeout=timedelta(seconds=1))
    def sr_thread_stuck(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
        ledger.record_start('sr_thread_stuck', value.label, facts_of(attempt))
        time.sleep(THREAD_STUCK_SLEEP)
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_thread_neighbour', execution=execution, timeout=timedelta(seconds=600))
    def sr_thread_neighbour(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
        ledger.record_start('sr_thread_neighbour', value.label, facts_of(attempt))
        time.sleep(THREAD_STUCK_SLEEP)
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_own_command', execution=execution, timeout=BODY_TIMEOUT)
    async def sr_own_command(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[OwnReport]:
        own: perennial.TaskRunRef[Label, OwnReport, Never] = perennial.TaskRunRef(attempt.run_id, 'sr_own_command', None)
        outcome = await attempt.app.cancel(own, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='own run')
        match outcome:
            case perennial.NotApplied(reason) as refused:
                reason_class = type(reason).__name__
                call = reason.subject.call.value
                _ = refused
            case other:
                reason_class = 'no_refusal'
                call = type(other).__name__
        return perennial.Ok(
            OwnReport(outcome_class=type(outcome).__name__, reason_class=reason_class, subject_call=call)
        )

    @perennial.task('sr_other_task', execution=execution, timeout=BODY_TIMEOUT)
    async def sr_other_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_pause_kill', execution=execution, timeout=timedelta(seconds=30))
    async def sr_pause_kill(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('sr_pause_kill', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(gate_name(f'sr_pause_kill:{value.label}'))
        if closed is not None:
            raise RuntimeError(f'sr_pause_kill {value.label}: the gate {closed.gate} was never opened')
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_ghost_task', execution=execution, timeout=BODY_TIMEOUT)
    async def sr_ghost_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sr_ghost_hook', execution=execution, timeout=BODY_TIMEOUT)
    async def sr_ghost_hook(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'sr_send_missing', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(sr_echo,)
    )
    async def sr_send_missing(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        ctx_alias = ctx
        outcome = await _send_through_alias(
            ctx_alias, sr_ghost_task, Label(label=f'{value.label}:ghost'), perennial.Retention.days(7)
        )
        match outcome:
            case perennial.Sent():
                return perennial.Ok(Done(label=value.label))
            case other:
                raise AssertionError(f'ctx.send of the unlisted task answered {other!r}')

    @perennial.durable_function(
        'sr_end_hook_missing',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        other_targets=(sr_echo,),
    )
    async def sr_end_hook_missing(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        ctx_alias = ctx
        outcome = await _run_step_with_hooks_through_alias(ctx_alias, sr_echo, value)
        match outcome:
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure
            case _:
                assert_never(outcome)

    @perennial.durable_function(
        'sr_step_deploy',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        other_targets=(sr_echo,),
    )
    async def sr_step_deploy(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        outcome = await ctx.send(sr_echo, Label(label=f'{value.label}:deploy'), retention=perennial.Retention.days(9))
        match outcome:
            case perennial.Sent():
                return perennial.Ok(Done(label=value.label))
            case perennial.NotSent() as refused:
                raise AssertionError(f'the send with the unregistered retention answered {refused!r}')

    @perennial.durable_function('sr_segmenter', version=2, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def sr_segmenter_2(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'sr_segmenter', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(sr_echo,)
    )
    async def sr_segmenter_1(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        ctx_alias = ctx
        decided = _new_segment_through_alias(ctx_alias, sr_segmenter_2, Label(label=f'{value.label}:seg'))
        match decided:
            case perennial.Ok(new_segment):
                return new_segment
            case perennial.Err(refused):
                raise AssertionError(f'ctx.new_segment answered the refusal {refused!r}')

    @perennial.durable_function(
        'sr_wait_go', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Go,)
    )
    async def sr_wait_go(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.wait(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case perennial.SignalReceived():
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        return perennial.Ok(Done(label=value.label))

    # SAFETY: `answer` is the outcome of one wait member of any kind; the match reads only a `SignalReceived` of `Go` and refuses every other value.
    def _signal_seen(position: int, answer: Any) -> WaitSeen:
        match answer:
            case perennial.SignalReceived(payload=Go(note=note), match_key=match_key):
                return WaitSeen(
                    position=position,
                    outcome=_POSITION_NAMES[position - 1],
                    note=note,
                    match_key=match_key or '',
                    window_ok=False,
                )
            case other:
                raise AssertionError(f'member {position} of wait_first answered {other!r}')

    @perennial.durable_function(
        'sr_wait_rank', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Go,)
    )
    async def sr_wait_rank(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[WaitSeen]:
        def go(index: int) -> perennial.SignalArrival[perennial.SignalReceived[Go]]:
            return Go.arrival(match_key=f'{value.label}:{index}')

        ranked = await ctx.wait_first(
            perennial.Named('first', go(0)),
            perennial.Named('second', go(1)),
            perennial.Named('third', go(2)),
            perennial.Named('fourth', go(3)),
            perennial.Named('fifth', go(4)),
            perennial.Named('sixth', go(5)),
            perennial.Named('seventh', go(6)),
            perennial.Named('eighth', go(7)),
            until=SIGNAL_WINDOW,
        )
        match ranked:
            case perennial.First('first', answer):
                return perennial.Ok(_signal_seen(1, answer))
            case perennial.First('second', answer):
                return perennial.Ok(_signal_seen(2, answer))
            case perennial.First('third', answer):
                return perennial.Ok(_signal_seen(3, answer))
            case perennial.First('fourth', answer):
                return perennial.Ok(_signal_seen(4, answer))
            case perennial.First('fifth', answer):
                return perennial.Ok(_signal_seen(5, answer))
            case perennial.First('sixth', answer):
                return perennial.Ok(_signal_seen(6, answer))
            case perennial.First('seventh', answer):
                return perennial.Ok(_signal_seen(7, answer))
            case perennial.First('eighth', answer):
                return perennial.Ok(_signal_seen(8, answer))
            case perennial.TimeReached():
                return perennial.Ok(
                    WaitSeen(position=0, outcome='TimeReached', note='', match_key='', window_ok=False)
                )
            case _:
                assert_never(ranked)

    @perennial.durable_function(
        'sr_wait_timeout', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Go,)
    )
    async def sr_wait_timeout(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[WaitSeen]:
        arrived = await ctx.wait(Go.arrival(match_key=value.label), until=SHORT_WAIT)
        match arrived:
            case perennial.TimeReached():
                return perennial.Ok(
                    WaitSeen(position=0, outcome='TimeReached', note='', match_key='', window_ok=False)
                )
            case perennial.SignalReceived() as answer:
                return perennial.Ok(_signal_seen(1, answer))
            case _:
                assert_never(arrived)

    @perennial.durable_function(
        'sr_wait_end', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Go,)
    )
    async def sr_wait_end(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[WaitSeen]:
        match await ctx.wait_first(
            perennial.Named('end_request', perennial.EndRequest.arrival()),
            perennial.Named('go', Go.arrival(match_key=value.label)),
            until=SIGNAL_WINDOW,
        ):
            case perennial.First('end_request', requested):
                return perennial.Ok(
                    WaitSeen(
                        position=1,
                        outcome='EndRequested',
                        note=requested.reason,
                        match_key='',
                        window_ok=requested.window_ends_at - requested.requested_at == END_WINDOW,
                    )
                )
            case perennial.First('go', answer):
                return perennial.Ok(_signal_seen(2, answer))
            case perennial.TimeReached():
                return perennial.Ok(
                    WaitSeen(position=0, outcome='TimeReached', note='', match_key='', window_ok=False)
                )

    limit_one = perennial.RunLimit('sr_limit_one', initial_max_open=2, when_full=perennial.WhenFull.REFUSE)
    limit_two = perennial.RunLimit('sr_limit_two', initial_max_open=3, when_full=perennial.WhenFull.REFUSE)

    @perennial.durable_function(
        'sr_limited',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(Go,),
        run_limit=limit_one,
    )
    async def sr_limited_1(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Versioned]:
        match await ctx.wait(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case perennial.SignalReceived():
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        return perennial.Ok(Versioned(label=value.label, version=1))

    @perennial.durable_function(
        'sr_limited',
        version=2,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(Go,),
        run_limit=limit_two,
    )
    async def sr_limited_2(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Versioned]:
        match await ctx.wait(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case perennial.SignalReceived():
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        return perennial.Ok(Versioned(label=value.label, version=2))

    @perennial.durable_function(
        'sr_move_signal',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(Go, Extra),
    )
    async def sr_move_signal_1(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Versioned]:
        match await ctx.wait(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case perennial.SignalReceived():
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        return perennial.Ok(Versioned(label=value.label, version=1))

    @perennial.durable_function(
        'sr_move_signal',
        version=2,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(Go,),
    )
    async def sr_move_signal_2(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Versioned]:
        match await ctx.wait(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case perennial.SignalReceived():
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        return perennial.Ok(Versioned(label=value.label, version=2))

    @perennial.durable_function(
        'sr_keyed',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(Go,),
        other_targets=(sr_gated,),
    )
    async def sr_keyed(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_step(sr_gated, Label(label=f'{value.label}:step')):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function('sr_child', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def sr_child(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'sr_parent', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(sr_child,)
    )
    async def sr_parent(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_child(sr_child, Label(label=f'{value.label}:child')):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function('sr_return_declared', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def sr_return_declared(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        # SAFETY: the value is no `WorkflowResult` on purpose: the live test checks how Perennial ends a body that returns one.
        return cast('perennial.WorkflowResult[Done]', Declined(label=value.label))

    @perennial.durable_function(
        'sr_return_failed',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        other_targets=(sr_raise_task,),
    )
    async def sr_return_failed(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_step(sr_raise_task, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function(
        'sr_return_nested',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        other_targets=(sr_return_failed,),
    )
    async def sr_return_nested(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_child(sr_return_failed, Label(label=f'{value.label}:inner')):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.graph(
        'sr_graph',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
    )
    def sr_graph(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Done]:
        node = g.task('echo', sr_echo, value)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    @perennial.durable_function('sr_always_raise', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def sr_always_raise(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        raise RuntimeError(f'sr_always_raise {value.label}: deliberate fault')

    @perennial.durable_function(
        'sr_pause_poison', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(sr_pause_kill,)
    )
    async def sr_pause_poison(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_inline_step(sr_pause_kill, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    code_schedule = perennial.Schedule(
        'sr_code_sched',
        sr_echo,
        Label(label='scheduled'),
        pattern=perennial.SchedulePattern.interval(timedelta(hours=1)),
        timezone=UTC,
        catch_up=1,
    )

    workflows = (
        sr_send_missing,
        sr_end_hook_missing,
        sr_step_deploy,
        sr_segmenter_1,
        sr_wait_go,
        sr_wait_rank,
        sr_wait_timeout,
        sr_wait_end,
        sr_limited_1,
        sr_limited_2,
        sr_move_signal_1,
        sr_move_signal_2,
        sr_keyed,
        sr_child,
        sr_parent,
        sr_return_declared,
        sr_return_failed,
        sr_return_nested,
        sr_always_raise,
        sr_pause_poison,
    )
    tasks = (
        sr_echo, sr_decline, sr_gated, sr_raise_task, sr_cooperate, sr_thread_stuck, sr_thread_neighbour,
        sr_own_command,
        sr_other_task, sr_pause_kill,
    )
    definitions = perennial.Definitions(
        tasks=tasks, workflows=(sr_graph, *workflows), schedules=perennial.ScheduleSet('test', (code_schedule,))
    )
    subset_definitions = perennial.Definitions(tasks=(sr_echo,))
    return Program(
        definitions=definitions,
        subset_definitions=subset_definitions,
        sr_echo=sr_echo,
        sr_decline=sr_decline,
        sr_gated=sr_gated,
        sr_raise_task=sr_raise_task,
        sr_cooperate=sr_cooperate,
        sr_thread_stuck=sr_thread_stuck,
        sr_thread_neighbour=sr_thread_neighbour,
        sr_own_command=sr_own_command,
        sr_other_task=sr_other_task,
        sr_pause_kill=sr_pause_kill,
        sr_ghost_task=sr_ghost_task,
        sr_ghost_hook=sr_ghost_hook,
        sr_send_missing=sr_send_missing,
        sr_end_hook_missing=sr_end_hook_missing,
        sr_step_deploy=sr_step_deploy,
        sr_segmenter_1=sr_segmenter_1,
        sr_segmenter_2=sr_segmenter_2,
        sr_wait_go=sr_wait_go,
        sr_wait_rank=sr_wait_rank,
        sr_wait_timeout=sr_wait_timeout,
        sr_wait_end=sr_wait_end,
        sr_limited_1=sr_limited_1,
        sr_limited_2=sr_limited_2,
        sr_move_signal_1=sr_move_signal_1,
        sr_move_signal_2=sr_move_signal_2,
        sr_keyed=sr_keyed,
        sr_child=sr_child,
        sr_parent=sr_parent,
        sr_return_declared=sr_return_declared,
        sr_return_failed=sr_return_failed,
        sr_return_nested=sr_return_nested,
        sr_graph=sr_graph,
        sr_always_raise=sr_always_raise,
        sr_pause_poison=sr_pause_poison,
        code_schedule=code_schedule,
    )


def _worker() -> perennial.Worker:
    return mixed_worker('surface-reasons', isolated=ISO_PROCESSES, shared_seats=SHARED_SEATS)


def _app() -> perennial.AsyncPerennial:
    return worker_app_with_scheduler(program().definitions, _worker())


def _worker_crash_one() -> perennial.Worker:
    return perennial.Worker(
        'surface-reasons-crash-one',
        isolated=perennial.IsolatedProcesses(count=ISO_PROCESSES),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=1),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app_crash_one() -> perennial.AsyncPerennial:
    return worker_app(program().definitions, _worker_crash_one())


def _worker_drain_clock() -> perennial.Worker:
    return perennial.Worker(
        'surface-reasons-drain-clock',
        isolated=perennial.IsolatedProcesses(count=ISO_PROCESSES),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=perennial.SharedThreadProcesses(
            count=1, seats_per_process=SHARED_SEATS, max_drain_time=timedelta(seconds=DRAIN_DEADLINE_SECONDS)
        ),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app_drain_clock() -> perennial.AsyncPerennial:
    return worker_app(program().definitions, _worker_drain_clock())


def outbox_app_databases() -> tuple[perennial.AppDatabase, ...]:
    url = environment.optional_variable(OUTBOX_URL_VARIABLE)
    if not url:
        return ()
    return (
        perennial.AppDatabase(
            OUTBOX_NAME, url=url, relay_wake=perennial.RelayWake.poll(timedelta(milliseconds=100))
        ),
    )


def _app_outbox() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        program().subset_definitions,
        database=perennial.Database(url=environment.app_database_url()),
        worker=_worker(),
        app_databases=outbox_app_databases(),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app':
            return _app()
        case 'app_crash_one':
            return _app_crash_one()
        case 'app_drain_clock':
            return _app_drain_clock()
        case 'app_subset':
            return worker_app(program().subset_definitions, _worker())
        case 'app_outbox':
            return _app_outbox()
        case _:
            raise AttributeError(name)
