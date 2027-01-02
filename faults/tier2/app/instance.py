"""Tier 2 worker applications on the redesigned API.

The Tier 2 workers run the Tier 1 fault tasks plus the L19 code schedules. Every worker
of the app declares the same code schedules, so a worker of the same app never removes
the schedules that another worker of the app registered. Only ``scheduler_app`` enables
the in-process scheduler.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Final
from zoneinfo import ZoneInfo

import perennial
from perennial.core.logging import configure_logging

from faults.tier1.app import instance as tier1_instance
from faults.tier1.app.config import build_app_config
from faults.tier1.harness.public_api import db_uuid_of
from faults.tier2.harness.faketime import L19_SCHEDULE_INTERVAL_S

L19_SCHEDULE_LATEST_NAME: Final = 'l19_clock_latest'
L19_SCHEDULE_CATCHUP_NAME: Final = 'l19_clock_catchup'
L19_SCHEDULE_LATEST_TASK: Final = 'fault_l9_echo_9a'
L19_SCHEDULE_CATCHUP_TASK: Final = 'fault_l9_echo_9b'
L19_SCHEDULE_CHECK_INTERVAL_S: Final = 1
L19_SCHEDULE_MAX_CATCHUP_RUNS: Final = 20
L8_HOLD_TIMEOUT_S: Final = 30


def build_l19_schedules() -> tuple[perennial.Schedule, ...]:
    """The two L19 interval schedules, targeting the Tier 1 echo tasks."""
    task_latest = tier1_instance.fault_l9_echo_9a
    task_catchup = tier1_instance.fault_l9_echo_9b
    return (
        perennial.Schedule(
            L19_SCHEDULE_LATEST_NAME,
            task_latest,
            {'label': L19_SCHEDULE_LATEST_NAME},
            pattern=perennial.SchedulePattern.interval(timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
        ),
        perennial.Schedule(
            L19_SCHEDULE_CATCHUP_NAME,
            task_catchup,
            {'label': L19_SCHEDULE_CATCHUP_NAME},
            pattern=perennial.SchedulePattern.interval(timedelta(seconds=L19_SCHEDULE_INTERVAL_S)),
            timezone=ZoneInfo('UTC'),
            catch_up=L19_SCHEDULE_MAX_CATCHUP_RUNS,
        ),
    )


@perennial.task(
    'l46_marker',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=30),
)
async def l46_marker(attempt: perennial.AsyncAttempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    _ = attempt
    """Append one body-run line to the shared fault directory, then return the label."""
    from pathlib import Path

    shared = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
    run_dir = shared / str(payload['run_id'])
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / 'l46_body_runs.log'
    with path.open('a', encoding='utf-8') as fh:
        fh.write(f"{os.getpid()} {payload['label']}\n")
    return perennial.Ok(str(payload['label']))


L55_CAPPED_QUEUE: Final = perennial.Queue('fault-l55-capped', priority=50, cap=perennial.Cap.at_most(1))
L55_BODY_LOG: Final = 'l55_body_runs.log'
L55_GATE_WAIT_S: Final = 240.0


async def _l55_body(payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """Write one line for this run of the body, wait for the gate file ``payload['gate']``, and return the label."""
    run_dir = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared')) / str(payload['run_id'])
    with (run_dir / L55_BODY_LOG).open('a', encoding='utf-8') as log:
        log.write(f"{payload['label']}\n")
    gate = run_dir / str(payload['gate'])
    give_up_at = time.monotonic() + L55_GATE_WAIT_S
    while not gate.exists():
        if time.monotonic() > give_up_at:
            raise TimeoutError(f'gate {gate} did not open within {L55_GATE_WAIT_S} s')
        await asyncio.sleep(0.05)
    return perennial.Ok(str(payload['label']))


@perennial.task(
    'l55_retry_on_process_loss',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(minutes=10),
    retry=perennial.Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=perennial.PROCESS_LOSS_CODES),
)
async def l55_retry_on_process_loss(attempt: perennial.AsyncAttempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """A gated body whose task runs again after a process loss. A lost end is none, so it does not run again."""
    _ = attempt
    return await _l55_body(payload)


@perennial.task(
    'l55_inline',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=50),
    retry=perennial.Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=perennial.PROCESS_LOSS_CODES),
)
async def l55_inline(attempt: perennial.AsyncAttempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """The gated body of the inline step. Its timeout is below the wake-up time limit of the worker (60 s)."""
    _ = attempt
    return await _l55_body(payload)


@perennial.task(
    'l55_retry_on_lost_end',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(minutes=10),
    retry=perennial.Retry.fixed(
        max_attempts=2,
        delay=timedelta(seconds=1),
        on=(perennial.BuiltInCode.ATTEMPT_LOST_NOT_HELD_BY_WORKER,),
    ),
)
async def l55_retry_on_lost_end(attempt: perennial.AsyncAttempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """A gated body whose task names the code of a lost end, so it runs again."""
    _ = attempt
    return await _l55_body(payload)


@perennial.task(
    'l55_capped',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(minutes=10),
    queue=L55_CAPPED_QUEUE,
)
async def l55_capped(attempt: perennial.AsyncAttempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """A gated body on a queue that runs one task at a time."""
    _ = attempt
    return await _l55_body(payload)


@perennial.task(
    'l8_retryable_echo',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=30),
    retry=perennial.Retry.fixed(
        max_attempts=2,
        delay=timedelta(seconds=1),
        on=(
            perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
            perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
            perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
            perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
            perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
            perennial.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
            perennial.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
            perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_TIMED_OUT,
            perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_FAILED,
            perennial.BuiltInCode.ATTEMPT_LOST_BEFORE_BODY_START,
            perennial.BuiltInCode.ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED,
            perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
            perennial.BuiltInCode.NEIGHBOUR_STUCK,
        ),
    ),
)
def l8_retryable_echo(attempt: perennial.Attempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """Fail attempt 1 with a child-process crash; attempt 2 returns the label."""
    if attempt.number == 1:
        os._exit(1)
    return perennial.Ok(str(payload['label']))


@perennial.task(
    'l8_hold_echo',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=L8_HOLD_TIMEOUT_S),
)
def l8_hold_echo(attempt: perennial.Attempt, payload: dict[str, Any]) -> perennial.TaskResult[str]:
    """Hold an isolated seat across the claim lease; use a monotonic wait because libfaketime breaks sleep."""
    _ = attempt
    end = time.monotonic() + float(payload.get('seconds', 7.0))
    while time.monotonic() < end:
        pass
    return perennial.Ok(str(payload['label']))


@dataclass(frozen=True, slots=True)
class L26PairInput:
    """Input of the two-node L26 workflow (step_a -> step_b)."""

    run_id: str
    wf_label: str
    step_b_gate: str
    hold_timeout_s: float = 120.0


_L26_CHECK_INPUT = L26PairInput(run_id='check', wf_label='check', step_b_gate='')


@perennial.graph(
    'fault_l26_pair',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=15)),
    check_inputs=(_L26_CHECK_INPUT,),
)
def fault_l26_pair(g: perennial.GraphBuilder, value: L26PairInput) -> perennial.GraphEnd[str]:
    node_a = g.task(
        'step_a',
        tier1_instance.fault_l36_wf_step_shared_async,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'A',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': value.hold_timeout_s,
        },
    )
    node_b = g.task(
        'step_b',
        tier1_instance.fault_l36_wf_step_shared_async,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'B',
            'gate_name': value.step_b_gate,
            'sleep_ms': 0,
            'hold_timeout_s': value.hold_timeout_s,
        },
        waits_for=perennial.AllOf(node_a),
    )
    return g.end(output=node_b, completes_when=perennial.AllOf(node_b))


@dataclass(frozen=True, slots=True)
class L24DiamondInput:
    """Input of the four-node isolated L24/L25 diamond workflow."""

    run_id: str
    wf_label: str
    step_a_gate: str
    hold_timeout_s: float = 120.0


_L24_CHECK_INPUT = L24DiamondInput(run_id='check', wf_label='check', step_a_gate='')


@perennial.graph(
    'fault_l24_diamond',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=15)),
    check_inputs=(_L24_CHECK_INPUT,),
)
def fault_l24_diamond(g: perennial.GraphBuilder, value: L24DiamondInput) -> perennial.GraphEnd[str]:
    node_a = g.task(
        'step_a',
        tier1_instance.fault_l36_wf_step_isolated,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'A',
            'gate_name': value.step_a_gate,
            'sleep_ms': 0,
            'hold_timeout_s': value.hold_timeout_s,
        },
    )
    node_b = g.task(
        'step_b',
        tier1_instance.fault_l36_wf_step_isolated,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'B',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': value.hold_timeout_s,
        },
        waits_for=perennial.AllOf(node_a),
    )
    node_c = g.task(
        'step_c',
        tier1_instance.fault_l36_wf_step_isolated,
        {
            'run_id': value.run_id,
            'wf_label': value.wf_label,
            'step': 'C',
            'gate_name': '',
            'sleep_ms': 0,
            'hold_timeout_s': value.hold_timeout_s,
        },
        waits_for=perennial.AllOf(node_a),
    )
    node_d = g.task(
        'step_d',
        tier1_instance.fault_l36_wf_join,
        {'wf_label': value.wf_label, 'left': node_b.outcome(), 'right': node_c.outcome()},
        waits_for=perennial.AllOf(node_b, node_c),
    )
    return g.end(output=node_d, completes_when=perennial.AllOf(node_d))


@dataclass(frozen=True, slots=True)
class L55StepInput:
    """Input of an L55 workflow: one step with a gated body."""

    run_id: str
    label: str
    gate: str


@perennial.graph(
    'fault_l55_one_step',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=15)),
    check_inputs=(L55StepInput(run_id='check', label='check', gate='check'),),
)
def fault_l55_one_step(g: perennial.GraphBuilder, value: L55StepInput) -> perennial.GraphEnd[str]:
    """A workflow that waits for the end of one queued step."""
    step = g.task('step', l55_retry_on_process_loss, {'run_id': value.run_id, 'label': value.label, 'gate': value.gate})
    return g.end(output=step, completes_when=perennial.AllOf(step))


@perennial.durable_function(
    'fault_l55_inline_step',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    other_targets=(l55_inline,),
)
async def fault_l55_inline_step(ctx: perennial.AsyncWorkflowContext, value: L55StepInput) -> perennial.WorkflowResult[str]:
    """Run one inline step, and return its label, or the code of its failure."""
    payload = {'run_id': value.run_id, 'label': value.label, 'gate': value.gate}
    match await ctx.run_inline_step(l55_inline, payload):
        case perennial.Completed(value=label):
            return perennial.Ok(label)
        case perennial.NotCompleted(perennial.BuiltInFailure(code=code)):
            return perennial.Ok(code.value)
        case perennial.NotCompleted() as failure:
            return failure


@perennial.signal('fault_release', buffer_limit=2)
@dataclass(frozen=True)
class FaultRelease(perennial.Signal):
    """The signal that ends one run of `fault_waits_for_release`."""

    text: str


@dataclass(frozen=True, slots=True)
class WaitForReleaseInput:
    label: str


RELEASE_WINDOW: Final = timedelta(hours=1)
"""Far above the length of a row, so the time bound of the wait ends no run."""


@perennial.durable_function(
    'fault_waits_for_release', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(FaultRelease,),
)
async def fault_waits_for_release(
    ctx: perennial.AsyncWorkflowContext, value: WaitForReleaseInput,
) -> perennial.WorkflowResult[str]:
    match await ctx.wait(FaultRelease.arrival(), until=RELEASE_WINDOW):
        case perennial.SignalReceived(payload=release):
            return perennial.Ok(f'{value.label}:{release.text}')
        case perennial.TimeReached():
            raise RuntimeError(f'{value.label}: no release within {RELEASE_WINDOW}')


def build_definitions() -> perennial.Definitions:
    """Tier 1 fault definitions with the L19 schedules and L24/L26 graphs added. Every worker lists the schedules, and only
    the worker of `scheduler_app` fires them."""
    base = tier1_instance.definitions
    return perennial.Definitions(
        tasks=(  # pyright: ignore[reportPrivateUsage]
            *base._tasks, l46_marker, l55_retry_on_process_loss, l55_inline, l55_retry_on_lost_end, l55_capped, l8_retryable_echo, l8_hold_echo,
        ),
        workflows=(*base._workflows, fault_l26_pair, fault_l24_diamond, fault_waits_for_release, fault_l55_one_step, fault_l55_inline_step),  # pyright: ignore[reportPrivateUsage]
        schedules=perennial.ScheduleSet('fault-l19', build_l19_schedules()),
        default_retention=base._default_retention,  # pyright: ignore[reportPrivateUsage]
    )


def _create(
    *,
    worker: perennial.Worker | None = None,
    with_scheduler: bool = False,
) -> perennial.AsyncPerennial:
    cfg = build_app_config()
    scheduler = (
        perennial.Scheduler(check_interval=timedelta(seconds=L19_SCHEDULE_CHECK_INTERVAL_S))
        if with_scheduler
        else None
    )
    created = perennial.AsyncPerennial.create(
        build_definitions(),
        database=cfg.database,
        worker=worker,
        telemetry=cfg.telemetry,
        scheduler=scheduler,
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'tier2 app create refused: {created.error}')
    return created.value


def _attach_attempt_completed_notice(target: perennial.AsyncPerennial) -> perennial.AsyncPerennial:
    """Persist committed ``TaskRunEndedEvent`` notices to ``attempt_completed.jsonl`` for Tier 2 rows."""

    def _on_notice(event: perennial.FeedEvent) -> None:
        if not isinstance(event, perennial.TaskRunEndedEvent):
            return
        shared = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
        events_dir = shared / tier1_instance.EVENTS_DIR_NAME
        events_dir.mkdir(parents=True, exist_ok=True)
        path = events_dir / tier1_instance.ATTEMPT_COMPLETED_EVENTS_FILE
        line = json.dumps({'task_id': db_uuid_of(event.run_id), 'end': event.end.value}, sort_keys=True) + '\n'
        with path.open('a', encoding='utf-8') as fh:
            fh.write(line)
            fh.flush()

    target.ops.on_notice(_on_notice)
    return target


# A worker prints its INFO lines, such as the one that says its children serve, only with logging configured. A row
# that waits for such a line sets the level in the environment of the worker that it starts.
if _LOG_LEVEL := os.environ.get('FAULT_LOG_LEVEL'):
    configure_logging(_LOG_LEVEL)


app = _create()
worker_app = _attach_attempt_completed_notice(_create(worker=build_app_config().worker))
reaper_app = _attach_attempt_completed_notice(_create(worker=build_app_config().reaper))
scheduler_app = _create(worker=build_app_config().worker, with_scheduler=True)
