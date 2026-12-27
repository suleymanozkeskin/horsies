# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-06: campaign launch.

Durable `launch_campaign` starts four child workflow runs and returns. Each child holds in its first step or node at the
gate `wave:<label>`:
- `send_wave` (durable) and `wave_report` (graph) start with `KEEP_RUNNING` and a step end hook `record_child_end`;
- `audit_wave` (durable) and `audit_report` (graph) start with `CANCEL`.
The step `announce` of the parent waits at the gate `announce:<campaign>`, so the harness sees every child stand at its
gate before the parent returns. The gated bodies end at the first stop request.

`program(mode)` builds the definitions (async bodies: isolated and shared_async); `app_<mode>` is the worker app.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_e import sync_task
from tests.e2e.scenarios.programs.common import Mode, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 8
"""Isolated seats: five bodies stand at gates at once (announce and four waves), and the wake-ups need seats too."""
CAMPAIGN_ID: Final = 'c1'
WAVE_LABELS: Final = ('send', 'report', 'audit', 'audit_report')
"""The labels of the four children, in the order that the parent starts them (steps 1 to 4)."""


@dataclass(frozen=True)
class Campaign:
    campaign_id: str


@dataclass(frozen=True)
class Launched:
    campaign_id: str


@dataclass(frozen=True)
class HookDone:
    hook: str


@dataclass(frozen=True)
class Recorded:
    key: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    launch_campaign: horsies.DurableFunction[Campaign, Launched, Any]
    race_return: horsies.DurableFunction[Campaign, Launched, Any]
    send_wave: horsies.DurableFunction[Label, Done, Any]
    audit_wave: horsies.DurableFunction[Label, Done, Any]
    wave_report: horsies.Graph[Label, Done]
    audit_report: horsies.Graph[Label, Done]
    wave_step: Any
    wave_node: Any
    announce_step: Any
    side_step: Any
    race_a: Any
    race_b: Any
    record_child_end: Any


def hook_key(step: int, child: str) -> str:
    """The business key of one step end hook run: the step of the parent and the child that it released."""
    return f'{step}|CHILD_KEPT_RUNNING|{child}'


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'CMP-06 runs on async bodies (isolated and shared_async)'
    execution = mode.execution
    wave_step = gated_task('cmp06_wave_step', 'wave', mode)
    wave_node = gated_task('cmp06_wave_node', 'wave', mode)
    announce_step = gated_task('cmp06_announce', 'announce', mode)
    side_step = gated_task('cmp06_side', 'side', mode)
    race_a = gated_task('cmp06_race_a', 'race_a', mode)
    race_b = gated_task('cmp06_race_b', 'race_b', mode)

    def record_core(
        facts: ledger.AttemptFacts, value: horsies.StepEndHookInput[Label, Done, Any]
    ) -> horsies.TaskResult[HookDone]:
        end = value.end
        assert isinstance(end, horsies.NotCompleted) and isinstance(end.reason, horsies.ChildStepKeptRunning), end
        key = hook_key(value.step, end.reason.child.to_text())
        ledger.record_start('hook_record', key, facts)
        ledger.apply_effect('hook_record', key, facts)
        return horsies.Ok(HookDone(hook=key))

    record_child_end = sync_task(
        'cmp06_record_child_end', mode, record_core,
        input_type=horsies.StepEndHookInput[Label, Done, Any], ok_type=HookDone,
    )

    @horsies.durable_function('cmp06_send_wave', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def send_wave(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        match await ctx.run_step(wave_step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.durable_function('cmp06_audit_wave', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def audit_wave(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        match await ctx.run_step(wave_step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.graph(
        'cmp06_wave_report', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, check_inputs=(Label(label='check'),)
    )
    def wave_report(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Done]:
        wave = g.task('wave', wave_node, value)
        return g.end(output=wave, completes_when=horsies.AllOf(wave))

    @horsies.graph(
        'cmp06_audit_report', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, check_inputs=(Label(label='check'),)
    )
    def audit_report(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Done]:
        wave = g.task('wave', wave_node, value)
        return g.end(output=wave, completes_when=horsies.AllOf(wave))

    @horsies.durable_function('cmp06_launch_campaign', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def launch_campaign(ctx: horsies.AsyncWorkflowContext, value: Campaign) -> horsies.WorkflowResult[Launched]:
        keep = horsies.ChildAtParentEnd.KEEP_RUNNING
        cancel = horsies.ChildAtParentEnd.CANCEL
        hook = (horsies.EndHook.task(record_child_end),)
        await ctx.start_child(send_wave, Label(label='send'), when_parent_ends=keep, end_hooks=hook)
        await ctx.start_child(wave_report, Label(label='report'), when_parent_ends=keep, end_hooks=hook)
        await ctx.start_child(audit_wave, Label(label='audit'), when_parent_ends=cancel)
        await ctx.start_child(audit_report, Label(label='audit_report'), when_parent_ends=cancel)
        await ctx.start_step(side_step, Label(label=value.campaign_id))
        match await ctx.run_step(announce_step, Label(label=value.campaign_id)):
            case horsies.Completed():
                return horsies.Ok(Launched(campaign_id=value.campaign_id))
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.durable_function('cmp06_race_return', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def race_return(ctx: horsies.AsyncWorkflowContext, value: Campaign) -> horsies.WorkflowResult[Launched]:
        first = await ctx.start_step(race_a, Label(label=value.campaign_id))
        second = await ctx.start_step(race_b, Label(label=value.campaign_id))
        await ctx.wait_first(horsies.Named('a', first), horsies.Named('b', second), until=WORKFLOW_DEADLINE)
        return horsies.Ok(Launched(campaign_id=value.campaign_id))

    definitions = horsies.Definitions(
        tasks=(wave_step, wave_node, announce_step, side_step, race_a, race_b, record_child_end),
        workflows=(launch_campaign, race_return, send_wave, audit_wave, wave_report, audit_report),
    )
    return Program(
        mode=mode, definitions=definitions, launch_campaign=launch_campaign, race_return=race_return,
        send_wave=send_wave, audit_wave=audit_wave, wave_report=wave_report, audit_report=audit_report,
        wave_step=wave_step, wave_node=wave_node, announce_step=announce_step, side_step=side_step,
        race_a=race_a, race_b=race_b, record_child_end=record_child_end,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'cmp06-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async)."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
