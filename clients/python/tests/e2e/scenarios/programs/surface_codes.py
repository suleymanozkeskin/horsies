"""Live feature codes program: context refusals, oversized values, pause timers, deploy refusals, options and quarantine.

The worker locators of the module run the program with different worker profiles:

- `app`: cluster stored value limit 64 KiB and the default worker policy.
- `app_inline`: wake-up time limit 3 s, slice 1 s and linger 1 s for the inline step limit probe.
- `app_cluster`: cluster `batches_at_once` 7 and `lock_entries_for_other_apps` 1,000,000.
- `app_isolated_one`: one isolated child process so a second isolated task runs on a reused child.
- `app_outbox`: the worker app of the separate app database whose URL, name and schema come from the environment.
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never
from zoneinfo import ZoneInfo

import perennial

import perennial.sets
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
)

UTC: Final = ZoneInfo('UTC')
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
STORED_VALUE_LIMIT_BYTES: Final = 64 * 1024
OVERSIZE_BYTES: Final = STORED_VALUE_LIMIT_BYTES + 1024
GATE: Final = 'surface_codes_gate'
SERIALIZE_QUEUE: Final = perennial.Queue('surface_codes_serialize', priority=40)
PAUSED_QUEUE: Final = perennial.Queue('surface_codes_paused', priority=41)
PAUSED_DEADLINE_QUEUE: Final = perennial.Queue('surface_codes_deadline_paused', priority=42)
SHARED_QUEUE: Final = perennial.Queue('surface_codes_shared', priority=43)
ISOLATED_QUEUE: Final = perennial.Queue('surface_codes_isolated', priority=44)
LIMIT_WAIT: Final = perennial.RunLimit('surface_codes_place', initial_max_open=1, when_full=perennial.WhenFull.WAIT)
LIMIT_A: Final = perennial.RunLimit('surface_codes_limit_a', initial_max_open=3, when_full=perennial.WhenFull.REFUSE)
LIMIT_B: Final = perennial.RunLimit('surface_codes_limit_b', initial_max_open=3, when_full=perennial.WhenFull.REFUSE)
GRAPH_LIMIT: Final = perennial.RunLimit('surface_codes_graph_place', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
SCHEDULE_EVERY: Final = timedelta(seconds=60)
SCHEDULE_RETENTION: Final = perennial.Retention.days(2)
ABSENT_RETENTION: Final = perennial.Retention.days(9)
SCHEDULE_PRIORITY: Final = 7
SCHEDULE_DEADLINE_AFTER: Final = timedelta(seconds=30)
HOOK_DEADLINE: Final = timedelta(seconds=7)
RETRY_TIMEOUT: Final = timedelta(seconds=1)
INLINE_WAKE_UP_LIMIT: Final = timedelta(seconds=3)
INLINE_WAKE_UP_SLICE: Final = timedelta(seconds=1)
INLINE_WAKE_UP_LINGER: Final = timedelta(seconds=1)
INLINE_TIMEOUT: Final = timedelta(milliseconds=2500)
INLINE_WARM_SECONDS: Final = 1.0
INLINE_WATCH_SECONDS: Final = 10.0
BULK: Final = perennial.PublishedValue('surface_codes_bulk', str)
REUSED_GATE: Final = 'surface_codes_reused_gate'
REUSED_QUEUE: Final = perennial.Queue('surface_codes_reused', priority=45)
APP_DATABASE_NAME: Final = 'surface_ledger'
APP_DATABASE_URL_VARIABLE: Final = 'SURFACE_APP_DATABASE_URL'
APP_DATABASE_NAME_VARIABLE: Final = 'SURFACE_APP_DATABASE_NAME'
APP_DATABASE_SCHEMA_VARIABLE: Final = 'SURFACE_APP_DATABASE_SCHEMA'
OUTBOX_SCHEMA: Final = 'surface_outbox'
OUTBOX_POLL_EVERY: Final = timedelta(milliseconds=100)


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


@dataclass(frozen=True)
class InlineIn:
    label: str
    seconds: float
    watch: bool


@perennial.signal('surface_codes_go', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(perennial.Signal):
    note: str


async def _send_unlisted(
    ctx_like: perennial.AsyncWorkflowContext, task: perennial.Task[Label, Done, Never], value: Label
) -> perennial.sets.RecordedSendOutcome[perennial.TaskRunRef[Label, Done, Never]]:
    return await ctx_like.send(task, value)


async def _run_step_with_unlisted_hook(
    ctx_like: perennial.AsyncWorkflowContext,
    task: perennial.Task[Label, Done, Never],
    value: Label,
    hook_task: perennial.Task[Label, Done, Never],
) -> perennial.sets.StepOutcome[Done, Never]:
    return await ctx_like.run_step(task, value, end_hooks=(perennial.EndHook.task(hook_task),))


async def _new_unlisted_segment(
    ctx_like: perennial.AsyncWorkflowContext, workflow: perennial.DurableFunction[Label, Done, Never], value: Label
) -> perennial.Ok[perennial.NewSegment] | perennial.Err[perennial.NewSegmentWithOpenSteps] | perennial.Err[perennial.InvalidCall[perennial.sets.RecordedValueInvalid]]:
    return ctx_like.new_segment(workflow, value)


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    echo: perennial.Task[Label, Done, Never]
    serialize: perennial.Task[Label, Done, Never]
    shared_task: perennial.Task[Label, Done, Never]
    isolated_task: perennial.Task[Label, Done, Never]
    limited_task: perennial.Task[Label, Done, Never]
    retry_task: perennial.Task[Label, Done, Never]
    schedule_task: perennial.Task[Label, Done, Never]
    hook_task: perennial.Task[perennial.RunEndHookInput[Label, Done, Never], Done, Never]
    gate_task: perennial.Task[Label, Done, Never]
    drain_task: perennial.Task[Label, Done, Never]
    inline_probe: perennial.Task[InlineIn, Done, Never]
    database_step: perennial.DatabaseStepTask[Label, Done, Never]
    refused_send: perennial.DurableFunction[Label, Done, Never]
    record_big: perennial.DurableFunction[Label, Done, Never]
    publish_big: perennial.DurableFunction[Label, Done, Never]
    paused_sleep: perennial.DurableFunction[Label, Done, Never]
    paused_deadline: perennial.DurableFunction[Label, Done, Never]
    limited_flow: perennial.DurableFunction[Label, Done, Never]
    limited_holder: perennial.DurableFunction[Label, Done, Never]
    limited_waiter: perennial.DurableFunction[Label, Done, Never]
    limited_graph: perennial.Graph[Label, Done]
    published_graph: perennial.Graph[Label, str]
    graph_text: perennial.Task[Label, str, Never]
    reused_isolated: perennial.Task[Label, Done, Never]
    reused_warm: perennial.Task[Label, Done, Never]
    end_hook_flow: perennial.DurableFunction[Label, Done, Never]
    inline_flow: perennial.DurableFunction[Label, Done, Never]
    missing_send_flow: perennial.DurableFunction[Label, Done, Never]
    missing_hook_flow: perennial.DurableFunction[Label, Done, Never]
    missing_retention_flow: perennial.DurableFunction[Label, Done, Never]
    missing_segment_flow: perennial.DurableFunction[Label, Done, Never]
    cancel_task_by_run_flow: perennial.DurableFunction[Label, Done, Never]
    ending_step_flow: perennial.DurableFunction[Label, Done, Never]


@dataclass(frozen=True)
class AlternateLimitProgram:
    definitions: perennial.Definitions
    limited_task: perennial.Task[Label, Done, Never]
    limited_flow: perennial.DurableFunction[Label, Done, Never]


@functools.cache
def program() -> Program:
    execution = perennial.Execution.SHARED

    @perennial.task('surface_codes_echo', execution=execution, timeout=BODY_TIMEOUT)
    async def echo(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('echo', value.label, facts_of(attempt))
        await ledger.apply_effect_async('echo', value.label, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    @perennial.task('surface_codes_serialize', execution=execution, timeout=BODY_TIMEOUT, queue=SERIALIZE_QUEUE)
    async def serialize(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.task('surface_codes_shared_task', execution=execution, timeout=BODY_TIMEOUT, queue=SHARED_QUEUE)
    async def shared_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.task(
        'surface_codes_isolated_task', execution=perennial.Execution.ISOLATED, timeout=BODY_TIMEOUT, queue=ISOLATED_QUEUE
    )
    async def isolated_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.task('surface_codes_limited_task', execution=execution, timeout=BODY_TIMEOUT, run_limit=LIMIT_A)
    async def limited_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(perennial.BuiltInCode.TASK_TIMEOUT,))

    @perennial.task(
        'surface_codes_retry_task', execution=perennial.Execution.ISOLATED, timeout=RETRY_TIMEOUT, retry=retry
    )
    async def retry_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        if attempt.number == 1:
            await asyncio.sleep(30)
        return perennial.Ok(Done(label=value.label))

    @perennial.task(
        'surface_codes_schedule_task',
        execution=execution,
        timeout=BODY_TIMEOUT,
        retention=SCHEDULE_RETENTION,
        published=(BULK,),
    )
    async def schedule_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        await ledger.apply_effect_async('schedule_task', value.label, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    @perennial.task('surface_codes_hook_task', execution=execution, timeout=BODY_TIMEOUT)
    async def hook_task(
        attempt: perennial.AsyncAttempt, value: perennial.RunEndHookInput[Label, Done, Never]
    ) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.input.label))

    @perennial.task('surface_codes_gate_task', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def gate_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        facts = facts_of(attempt)
        await ledger.record_start_async('gate', value.label, facts)
        closed = await ledger.wait_gate_async(GATE)
        if closed is not None:
            raise RuntimeError(f'gate {value.label}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('gate', value.label, facts)
        return perennial.Ok(Done(label=value.label))

    @perennial.task('surface_codes_drain_task', execution=execution, timeout=timedelta(seconds=30))
    async def drain_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        facts = facts_of(attempt)
        await ledger.record_start_async('drain', value.label, facts)
        end = time.monotonic() + 25
        while time.monotonic() < end:
            request = attempt.stop_request()
            if isinstance(request, perennial.StopRequested):
                await ledger.apply_effect_async('stop_cause', f'{value.label}:{request.cause.value}', facts)
                return request
            await asyncio.sleep(0.05)
        raise RuntimeError(f'drain {value.label}: no stop request reached the body')

    @perennial.task('surface_codes_inline_probe', execution=execution, timeout=INLINE_TIMEOUT)
    async def inline_probe(attempt: perennial.AsyncAttempt, value: InlineIn) -> perennial.TaskResult[Done]:
        facts = facts_of(attempt)
        if not value.watch:
            await asyncio.sleep(value.seconds)
            return perennial.Ok(Done(label=value.label))
        end = time.monotonic() + value.seconds
        while time.monotonic() < end:
            request = attempt.stop_request()
            if isinstance(request, perennial.StopRequested):
                await ledger.apply_effect_async('stop_cause', f'{value.label}:{request.cause.value}', facts)
                return request
            await asyncio.sleep(0.05)
        raise RuntimeError(f'inline probe {value.label}: no stop request reached the body')

    @perennial.database_step_task('surface_codes_database_step', timeout=BODY_TIMEOUT)
    async def database_step(
        tx: perennial.AsyncCallerTransaction, value: Label
    ) -> perennial.DatabaseStepResult[Done]:
        _ = tx
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function('surface_codes_refused_send', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def refused_send(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        refused = await ctx.send(
            echo,
            value,
            delay=timedelta(seconds=5),
            start_by=perennial.FirstAttempt(timedelta(0)),
        )
        match refused:
            case perennial.NotSent():
                pass
            case perennial.Sent():
                raise AssertionError(f'refused_send {value.label}: the send with a deadline before its due time succeeded')
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function('surface_codes_record_big', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def record_big(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        perennial.ignore(await ctx.record(lambda: 'x' * OVERSIZE_BYTES))
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_publish_big', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), published=(BULK,)
    )
    async def publish_big(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        await ctx.publish(BULK, 'x' * OVERSIZE_BYTES)
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_paused_sleep', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), queue=PAUSED_QUEUE
    )
    async def paused_sleep(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        await ctx.sleep(timedelta(seconds=30))
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_paused_deadline',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(timedelta(seconds=2)),
        queue=PAUSED_DEADLINE_QUEUE,
    )
    async def paused_deadline(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_limited_flow',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        run_limit=LIMIT_A,
    )
    async def limited_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_limited_holder',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        run_limit=LIMIT_WAIT,
    )
    async def limited_holder(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        await ctx.sleep(timedelta(seconds=30))
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_limited_waiter',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        run_limit=LIMIT_WAIT,
    )
    async def limited_waiter(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        return perennial.Ok(Done(label=value.label))

    @perennial.task('surface_codes_graph_text', execution=execution, timeout=BODY_TIMEOUT)
    async def graph_text(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[str]:
        _ = attempt
        return perennial.Ok(f'graph:{value.label}')

    @perennial.task(
        'surface_codes_reused_warm',
        execution=perennial.Execution.ISOLATED,
        timeout=BODY_TIMEOUT,
        queue=REUSED_QUEUE,
    )
    async def reused_warm(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('reused_warm', value.label, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    @perennial.task(
        'surface_codes_reused_isolated',
        execution=perennial.Execution.ISOLATED,
        timeout=GATED_BODY_TIMEOUT,
        queue=REUSED_QUEUE,
    )
    async def reused_isolated(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        facts = facts_of(attempt)
        await ledger.record_start_async('reused_isolated', value.label, facts)
        closed = await ledger.wait_gate_async(REUSED_GATE)
        if closed is not None:
            raise RuntimeError(f'reused gate {value.label}: the gate {closed.gate} was never opened')
        return perennial.Ok(Done(label=value.label))

    @perennial.graph(
        'surface_codes_limited_graph',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
        run_limit=GRAPH_LIMIT,
    )
    def limited_graph(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Done]:
        node = g.task('gate', gate_task, value)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    @perennial.graph(
        'surface_codes_published_graph',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
        published=(BULK,),
    )
    def published_graph(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[str]:
        node = g.task('pub', graph_text, value, publish_as=BULK)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    @perennial.durable_function(
        'surface_codes_end_hook_flow',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        end_hooks=(perennial.EndHook.task(hook_task, start_within=HOOK_DEADLINE),),
    )
    async def end_hook_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_inline_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE)
    )
    async def inline_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_inline_step(
            inline_probe, InlineIn(label=f'{value.label}:warm', seconds=INLINE_WARM_SECONDS, watch=False)
        ):
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
        match await ctx.run_inline_step(
            inline_probe, InlineIn(label=f'{value.label}:watch', seconds=INLINE_WATCH_SECONDS, watch=True)
        ):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted(perennial.BuiltInFailure() as stopped):
                return perennial.Ok(Done(label=stopped.code.value))
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.task('surface_codes_missing_task', execution=execution, timeout=BODY_TIMEOUT)
    async def missing_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.task('surface_codes_missing_hook_task', execution=execution, timeout=BODY_TIMEOUT)
    async def missing_hook_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_segment_flow', version=2, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE)
    )
    async def segment_target(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_missing_send', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(echo,)
    )
    async def missing_send_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        ctx_alias = ctx
        match await _send_unlisted(ctx_alias, missing_task, value):
            case perennial.Sent():
                return perennial.Ok(Done(label=value.label))
            case perennial.NotSent():
                return perennial.Ok(Done(label='refused'))
        raise AssertionError('unreachable')

    @perennial.durable_function(
        'surface_codes_missing_hook',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        other_targets=(echo,),
    )
    async def missing_hook_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        ctx_alias = ctx
        match await _run_step_with_unlisted_hook(ctx_alias, echo, value, missing_hook_task):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function(
        'surface_codes_missing_retention', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE)
    )
    async def missing_retention_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.send(echo, value, retention=ABSENT_RETENTION):
            case perennial.Sent():
                return perennial.Ok(Done(label=value.label))
            case perennial.NotSent():
                return perennial.Ok(Done(label='refused'))
        raise AssertionError('unreachable')

    @perennial.durable_function(
        'surface_codes_segment_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(echo,)
    )
    async def missing_segment_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        ctx_alias = ctx
        match await _new_unlisted_segment(ctx_alias, segment_target, value):
            case perennial.Ok(segment):
                return segment
            case perennial.Err() as refused:
                raise AssertionError(f'missing_segment {value.label}: new_segment refused: {refused}')

    @perennial.durable_function(
        'surface_codes_cancel_task_by_run',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(Go,),
        other_targets=(drain_task,),
    )
    async def cancel_task_by_run_flow(
        ctx: perennial.AsyncWorkflowContext, value: Label
    ) -> perennial.WorkflowResult[Done]:
        sent = await ctx.send(drain_task, value)
        match sent:
            case perennial.NotSent() as refused:
                raise AssertionError(f'cancel_task_by_run {value.label}: send refused: {refused}')
            case perennial.Sent(run=target):
                match await ctx.wait(Go.arrival(match_key=value.label), until=timedelta(seconds=30)):
                    case perennial.TimeReached():
                        raise AssertionError(f'cancel_task_by_run {value.label}: signal did not arrive')
                    case perennial.SignalReceived():
                        pass
                cancelled = await ctx.cancel(
                    target, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='stop by run'
                )
                assert isinstance(cancelled, perennial.Applied), cancelled
                ended = await ctx.wait_all(perennial.ChangeOf.end(target), until=timedelta(seconds=30))
                match ended:
                    case (perennial.NotCompleted(reason=perennial.Cancelled(code=code)),):
                        return perennial.Ok(Done(label=code.value))
                    case (other,):
                        raise AssertionError(
                            f'cancel_task_by_run {value.label}: unexpected task end {other}'
                        )
                    case perennial.TimeReached():
                        raise AssertionError(f'cancel_task_by_run {value.label}: task end did not arrive')

    @perennial.durable_function(
        'surface_codes_ending_step',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        other_targets=(drain_task,),
    )
    async def ending_step_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_step(drain_task, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(
        tasks=(
            echo,
            serialize,
            shared_task,
            isolated_task,
            limited_task,
            retry_task,
            schedule_task,
            hook_task,
            gate_task,
            drain_task,
            inline_probe,
            database_step,
            graph_text,
            reused_warm,
            reused_isolated,
        ),
        workflows=(
            refused_send,
            record_big,
            publish_big,
            paused_sleep,
            paused_deadline,
            limited_flow,
            limited_holder,
            limited_waiter,
            limited_graph,
            published_graph,
            end_hook_flow,
            inline_flow,
            missing_send_flow,
            missing_hook_flow,
            missing_retention_flow,
            missing_segment_flow,
            cancel_task_by_run_flow,
            ending_step_flow,
        ),
        cluster=perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(STORED_VALUE_LIMIT_BYTES)),
    )
    return Program(
        definitions=definitions,
        echo=echo,
        serialize=serialize,
        shared_task=shared_task,
        isolated_task=isolated_task,
        limited_task=limited_task,
        retry_task=retry_task,
        schedule_task=schedule_task,
        hook_task=hook_task,
        gate_task=gate_task,
        drain_task=drain_task,
        inline_probe=inline_probe,
        database_step=database_step,
        refused_send=refused_send,
        record_big=record_big,
        publish_big=publish_big,
        paused_sleep=paused_sleep,
        paused_deadline=paused_deadline,
        limited_flow=limited_flow,
        limited_holder=limited_holder,
        limited_waiter=limited_waiter,
        limited_graph=limited_graph,
        published_graph=published_graph,
        graph_text=graph_text,
        reused_warm=reused_warm,
        reused_isolated=reused_isolated,
        end_hook_flow=end_hook_flow,
        inline_flow=inline_flow,
        missing_send_flow=missing_send_flow,
        missing_hook_flow=missing_hook_flow,
        missing_retention_flow=missing_retention_flow,
        missing_segment_flow=missing_segment_flow,
        cancel_task_by_run_flow=cancel_task_by_run_flow,
        ending_step_flow=ending_step_flow,
    )


@functools.cache
def alternate_limit_program() -> AlternateLimitProgram:
    execution = perennial.Execution.SHARED

    @perennial.task('surface_codes_limited_task', execution=execution, timeout=BODY_TIMEOUT, run_limit=LIMIT_B)
    async def limited_task(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        _ = attempt
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function(
        'surface_codes_limited_flow',
        version=1,
        execution=execution,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        run_limit=LIMIT_B,
    )
    async def limited_flow(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        return perennial.Ok(Done(label=value.label))

    definitions = perennial.Definitions(
        tasks=(limited_task,),
        workflows=(limited_flow,),
        cluster=perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(STORED_VALUE_LIMIT_BYTES)),
    )
    return AlternateLimitProgram(
        definitions=definitions,
        limited_task=limited_task,
        limited_flow=limited_flow,
    )


def worker(
    name: str,
    *,
    isolated_count: int = 2,
    workflows: perennial.WorkflowPolicy | None = None,
) -> perennial.Worker:
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=isolated_count),
        shared_async=perennial.SharedAsyncProcesses(
            count=1, seats_per_process=6, max_drain_time=MAX_DRAIN_TIME
        ),
        shared_thread=perennial.SharedThreadProcesses(
            count=1, seats_per_process=6, max_drain_time=MAX_DRAIN_TIME
        ),
        workflows=workflows or perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _worker_app(
    definitions: perennial.Definitions,
    worker: perennial.Worker,
    *,
    app_databases: tuple[perennial.AppDatabase, ...] = (),
) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=worker,
        app_databases=app_databases,
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def cluster_settings() -> perennial.Cluster:
    return perennial.Cluster(
        stored_value_limit=perennial.StoredValueLimit.at_most_bytes(STORED_VALUE_LIMIT_BYTES),
        batches_at_once=7,
        lock_entries_for_other_apps=1_000_000,
    )


def with_other_cluster_settings(definitions: perennial.Definitions) -> perennial.Definitions:
    """The tasks and the workflows of `definitions` with `cluster_settings()`."""
    return perennial.Definitions(
        tasks=definitions._tasks,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
        workflows=definitions._workflows,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
        cluster=cluster_settings(),
    )


def app_database() -> perennial.AppDatabase:
    return perennial.AppDatabase(
        environment.variable_or(APP_DATABASE_NAME_VARIABLE, APP_DATABASE_NAME),
        url=environment.required_variable(APP_DATABASE_URL_VARIABLE),
        relay_wake=perennial.RelayWake.poll(OUTBOX_POLL_EVERY),
        schema=environment.variable_or(APP_DATABASE_SCHEMA_VARIABLE, 'public'),
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    prog = program()
    match name:
        case 'app':
            return _worker_app(prog.definitions, worker('surface-codes'))
        case 'app_inline':
            policy = perennial.WorkflowPolicy(
                wake_up_crash_limit=WAKE_UP_CRASH_LIMIT,
                wake_up_time_limit=INLINE_WAKE_UP_LIMIT,
                wake_up_time_slice=INLINE_WAKE_UP_SLICE,
                linger=INLINE_WAKE_UP_LINGER,
            )
            return _worker_app(prog.definitions, worker('surface-codes-inline', workflows=policy))
        case 'app_cluster':
            return _worker_app(with_other_cluster_settings(prog.definitions), worker('surface-codes-cluster'))
        case 'app_isolated_one':
            return _worker_app(prog.definitions, worker('surface-codes-iso-one', isolated_count=1))
        case 'app_outbox':
            return _worker_app(
                prog.definitions,
                worker('surface-codes-outbox'),
                app_databases=(app_database(),),
            )
        case _:
            raise AttributeError(name)
