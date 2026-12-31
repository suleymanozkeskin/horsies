# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MOD-06: child boot faults while runs wait for their first seat.

The program is one task and one durable function (`boot_durable` runs the task as its step). The worker has exactly one
child process slot of the mode under test. The environment of the worker process picks the boot fault (`E2E_BOOT_FAULT`)
and a budget file (`E2E_BOOT_BUDGET`) that holds how many boots still fail; every boot of a child takes one from the
budget while it is above 0:
- `raise`: the child start hook raises;
- `hang`: the child start hook sleeps far past its `max_duration`;
- `loop`: `asyncio.new_event_loop` raises `OSError(EMFILE)` in the child (the app module patches it when it loads in a
  child process: `argv[0]` of a child is `child_main`).
A hook that fails writes the pid of its process to `HOOK_PID_FILE` beside the budget file first.
`none` is a worker with no fault.
"""

from __future__ import annotations

import asyncio
import errno
import functools
import os
import pathlib
import sys
import time
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, worker_app
from tests.e2e.scenarios.programs.seats import SharedSeats, build_worker
from tests import environment

FAULT_VARIABLE: Final = 'E2E_BOOT_FAULT'
BUDGET_VARIABLE: Final = 'E2E_BOOT_BUDGET'
HOOK_BOUND: Final = timedelta(seconds=3)
"""The `max_duration` of the start hook."""
HOOK_PID_FILE: Final = 'hook_pid'
HANG_SECONDS: Final = 60.0
"""How long a hanging hook sleeps: far past `HOOK_BOUND`, so only the bound ends the boot."""
WAKE_UP_CRASH_LIMIT: Final = 3
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
CHILD_PROGRAM: Final = 'child_main'
"""The module name (file stem) of the program that every child process of a worker runs (`argv[0]`)."""


class BootFault(Enum):
    NONE = 'none'
    RAISE = 'raise'
    HANG = 'hang'
    LOOP = 'loop'


@dataclass(frozen=True)
class Job:
    key: str


@dataclass(frozen=True)
class Done:
    key: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    boot_durable: perennial.DurableFunction[Job, Done, None]
    boot_task: perennial.Task[Job, Done, None]


def take_one_failure(budget_path: str) -> bool:
    """Lower the budget in the file by one when it is above 0; True when it was."""
    with open(budget_path, 'r+', encoding='ascii') as budget:
        left = int(budget.read() or '0')
        if left <= 0:
            return False
        budget.seek(0)
        budget.truncate()
        budget.write(str(left - 1))
        return True


@functools.cache
def program(mode: Mode) -> Program:
    match mode:
        case Mode.ISOLATED | Mode.SHARED_ASYNC:
            pass
        case Mode.SHARED_THREAD:
            raise ValueError('MOD-06 runs on isolated and shared async seats')

    @perennial.task('mod06_boot_task', execution=mode.execution, timeout=BODY_TIMEOUT)
    async def boot_task(attempt: perennial.AsyncAttempt, value: Job) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('boot', value.key, facts_of(attempt))
        await ledger.apply_effect_async('boot', value.key, facts_of(attempt))
        return perennial.Ok(Done(key=value.key))

    @perennial.durable_function('mod06_boot_durable', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def boot_durable(ctx: perennial.AsyncWorkflowContext, value: Job) -> perennial.WorkflowResult[Done]:
        match await ctx.run_step(boot_task, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(tasks=(boot_task,), workflows=(boot_durable,))
    return Program(mode=mode, definitions=definitions, boot_durable=boot_durable, boot_task=boot_task)


def record_hook_process(budget_path: str) -> None:
    pathlib.Path(budget_path).with_name(HOOK_PID_FILE).write_text(str(os.getpid()), encoding='ascii')


def _start_hook(fault: BootFault) -> perennial.ChildProcessStart | None:
    """The child start hook of a fault that the hook injects; None for the faults that it does not."""
    budget_path = environment.variable_or(BUDGET_VARIABLE, '')
    match fault:
        case BootFault.RAISE:

            def raising() -> None:
                if take_one_failure(budget_path):
                    record_hook_process(budget_path)
                    raise RuntimeError('boot fault: the start hook failed on purpose')

            return perennial.ChildProcessStart(raising, max_duration=HOOK_BOUND)
        case BootFault.HANG:

            def hanging() -> None:
                if take_one_failure(budget_path):
                    record_hook_process(budget_path)
                    time.sleep(HANG_SECONDS)

            return perennial.ChildProcessStart(hanging, max_duration=HOOK_BOUND)
        case BootFault.NONE | BootFault.LOOP:
            return None


def _patch_loop_creation(budget_path: str) -> None:
    """In a child process, make `asyncio.new_event_loop` raise EMFILE while the budget lasts (as a process at its
    descriptor limit does). The parent worker is not changed: its `argv[0]` is another program."""
    real_new_event_loop = asyncio.new_event_loop

    def new_event_loop() -> asyncio.AbstractEventLoop:
        if take_one_failure(budget_path):
            raise OSError(errno.EMFILE, 'Too many open files')
        return real_new_event_loop()

    asyncio.new_event_loop = new_event_loop


def _app(mode: Mode) -> perennial.AsyncPerennial:
    fault = BootFault(environment.variable_or(FAULT_VARIABLE, BootFault.NONE.value))
    if fault is BootFault.LOOP and pathlib.Path(sys.argv[0]).stem == CHILD_PROGRAM:
        _patch_loop_creation(environment.required_variable(BUDGET_VARIABLE))
    policy = perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT)
    start_hook = _start_hook(fault)
    match mode:
        case Mode.ISOLATED:
            worker = build_worker(
                'mod06-isolated', isolated=1, shared_async=None, shared_thread=None, workflows=policy,
                child_process_start=start_hook,
            )
        case Mode.SHARED_ASYNC:
            worker = build_worker(
                'mod06-shared-async', isolated=None, shared_async=SharedSeats(processes=1, seats=4),
                shared_thread=None, workflows=policy, child_process_start=start_hook,
            )
        case Mode.SHARED_THREAD:
            raise ValueError('MOD-06 runs on isolated and shared async seats')
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the worker app of `isolated` or `shared_async` (locator `...programs.boot_faults:app_isolated`)."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
