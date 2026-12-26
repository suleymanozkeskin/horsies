"""horsies public API, Python client: in-process deterministic test runtime backed by PostgreSQL."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from types import TracebackType
from typing import TYPE_CHECKING, Any, Final, Self, cast, final, overload

import horsies._core as _core
from horsies._app import AsyncCallerTransaction, AsyncHorsies, InvalidConfig
from horsies._blocking import Attempt, CallerTransaction
from horsies._catalog import defaults as _defaults
from horsies._catalog import wire_test_runtime as wt
from horsies._catalog.catalog import CrashPoint as CrashPoint
from horsies._context import AsyncAttempt
from horsies._definitions import DatabaseStepTask, Definitions, Error, Task
from horsies._outcomes import Err, Ok, TaskResult
from horsies._reasons import (
    CallName,
    DeployError,
    HorsiesDefect,
    InvalidCall,
    InvalidCallCode,
    ReasonSubject,
    ItemLimitReached,
    TransientError,
)
from horsies.core.compile import (
    compile_test_runtime_inputs,
    client_refusal,
    decode_invalid_config,
    wrap_database_step_body,
    wrap_task_body,
)
from horsies.core.outcome_map import reason_of
from horsies.core.refusals import decode_refusal
from horsies.core.retry_wire import td_us
from horsies.core.wire_fields import required_field
from horsies.core.wire_sends import _duration_out_of_range
from horsies.core.worker.child_loop import HeldStepsTaskFactory, TaskFactory

if TYPE_CHECKING:
    from horsies._codes import (
        TestClockAdvanceDeploy,
        TestClockAdvanceInvalid,
        TestClockAdvanceTransient,
        TestClockNowDeploy,
        TestClockNowTransient,
        TestCreateDeploy,
        TestCreateInvalid,
        TestCreateTransient,
        TestRunDeploy,
        TestRunTransient,
        TestRunUntilIdleDeploy,
        TestRunUntilIdleInvalid,
        TestRunUntilIdleTransient,
    )


_LARGEST_BRIDGE_COUNT: Final[int] = 2**32 - 1
"""The largest count that the bridge carries: an unsigned number of 32 bits. The core judges every smaller one."""


def _argument_refusal[Code: InvalidCallCode](code: Code, field: str, detail: str) -> InvalidCall[Code]:
    """The refusal `code` of the argument `field` of a test runtime call. The core reads such an argument as a malformed
    call, so the client answers it."""
    return InvalidCall(code=code, field=field, subject=ReasonSubject(call=CallName.TEST_RUNTIME, target=None), detail=detail)


def _count_refusal(count: int, field: str, minimum: int, maximum: int) -> InvalidCall[TestRunUntilIdleInvalid] | None:
    """`COUNT_OUT_OF_RANGE` for a `count` outside `minimum` to `maximum`, else `None`."""
    if minimum <= count <= maximum:
        return None
    return _argument_refusal(InvalidCallCode.COUNT_OUT_OF_RANGE, field, f'{field} {count} is outside {minimum} to {maximum}')


def _advance_refusal(by: timedelta) -> InvalidCall[TestClockAdvanceInvalid] | None:
    """`DURATION_OUT_OF_RANGE` for a clock step below zero or one that does not fit the wire, else `None`. The core
    refuses zero and a step above its maximum."""
    if by < timedelta(0):
        return _argument_refusal(InvalidCallCode.DURATION_OUT_OF_RANGE, 'by', f'by is {by}; the test clock moves forward only')
    # SAFETY: the helper gives the code `DURATION_OUT_OF_RANGE` only, a member of `TestClockAdvanceInvalid`.
    return cast('InvalidCall[TestClockAdvanceInvalid] | None', _duration_out_of_range(CallName.TEST_RUNTIME, 'by', by))


@final
class TestClock:
    """The database clock (`horsies_now()`) of the test runtime."""

    __slots__ = ('_core',)
    _core: _core.CoreTestRuntime

    def __init__(self, core_runtime: _core.CoreTestRuntime) -> None:
        self._core = core_runtime

    async def advance(
        self, by: timedelta
    ) -> Ok[datetime] | Err[
        InvalidCall[TestClockAdvanceInvalid]
        | DeployError[TestClockAdvanceDeploy]
        | TransientError[TestClockAdvanceTransient]
    ]:
        """Moves the clock by `by` (> 0) and gives the new UTC time; due timers fire at the next `run_next`."""
        refused = _advance_refusal(by)
        if refused is not None:
            return Err(refused)
        meta, values = wt.encode_test_clock_advance(by)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        if not answered:
            return Err(
                # SAFETY: the core refuses this call only with the reasons that the catalog lists for it; the cast names them.
                cast(
                    'InvalidCall[TestClockAdvanceInvalid] | DeployError[TestClockAdvanceDeploy] | TransientError[TestClockAdvanceTransient]',
                    reason_of(decode_refusal(ans_meta), CallName.TEST_RUNTIME),
                )
            )
        return Ok(wt.decode_test_clock_advance_answer(ans_meta, ans_values))

    async def now(self) -> Ok[datetime] | Err[DeployError[TestClockNowDeploy] | TransientError[TestClockNowTransient]]:
        meta, values = wt.encode_test_clock_now()
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        if not answered:
            return Err(
                # SAFETY: the core refuses this call only with the reasons that the catalog lists for it; the cast names them.
                cast(
                    'DeployError[TestClockNowDeploy] | TransientError[TestClockNowTransient]',
                    reason_of(decode_refusal(ans_meta), CallName.TEST_RUNTIME),
                )
            )
        return Ok(wt.decode_test_clock_now_answer(ans_meta, ans_values))


@final
class TestRuntime:
    """The test runtime in the process, on a real PostgreSQL test database. `async with runtime:` drops its schema.
    It starts no child process: a real crash, a kill at a timeout and a thread seat need a running worker."""

    __slots__ = ('_core', '_app', '_clock', '_installed_task_factory', '_prev_task_factory')
    _core: _core.CoreTestRuntime
    _app: AsyncHorsies
    _clock: TestClock
    _installed_task_factory: HeldStepsTaskFactory | None
    _prev_task_factory: Any

    def __init__(
        self,
        core_runtime: _core.CoreTestRuntime,
        definitions: Definitions,
        url: str,
        *,
        installed_task_factory: HeldStepsTaskFactory | None = None,
        prev_task_factory: Any = None,
    ) -> None:
        self._core = core_runtime
        self._app = AsyncHorsies._from_test_runtime(core_runtime.app(), definitions, url)
        self._clock = TestClock(core_runtime)
        self._installed_task_factory = installed_task_factory
        self._prev_task_factory = prev_task_factory

    @staticmethod
    async def create(
        definitions: Definitions,
        *,
        url: str,
        wake_up_crash_limit: int = _defaults.DEFAULT_WAKE_UP_CRASH_LIMIT,
        give_up_after: timedelta | None = None,
    ) -> Ok[TestRuntime] | Err[
        InvalidConfig | InvalidCall[TestCreateInvalid] | DeployError[TestCreateDeploy] | TransientError[TestCreateTransient]
    ]:
        """Makes a fresh schema in the test database at `url` and registers `definitions` with no worker profile
        (`wake_up_crash_limit` 1 to 1,000; `give_up_after` 0 or more, default 5 s: the bound of the app's calls; zero is one
        try). Refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`) and a test
        database that another live runtime holds (`TEST_DATABASE_IN_USE`).
        """
        refusal = client_refusal(definitions, CallName.CREATE, give_up_after=give_up_after) or _count_refusal(
            wake_up_crash_limit, 'wake_up_crash_limit', 0, _LARGEST_BRIDGE_COUNT
        )
        if refusal is not None:
            return Err(refusal)
        inputs = compile_test_runtime_inputs(definitions)
        give_up_after_micros = None if give_up_after is None else td_us(give_up_after)
        raw = await _core.CoreTestRuntime.create_async(inputs, url, wake_up_crash_limit, give_up_after_micros)
        if raw.get('ok'):
            # SAFETY: when `ok` is true the core puts the `CoreTestRuntime` it made under `runtime`.
            core_rt = cast('_core.CoreTestRuntime', raw['runtime'])
            loop = asyncio.get_running_loop()
            prev_factory = loop.get_task_factory()
            installed_factory: HeldStepsTaskFactory | None = None
            if not isinstance(prev_factory, HeldStepsTaskFactory):
                installed_factory = (
                    HeldStepsTaskFactory()
                    if prev_factory is None
                    else HeldStepsTaskFactory(cast('TaskFactory', prev_factory))
                )
                loop.set_task_factory(installed_factory)
            return Ok(
                TestRuntime(
                    core_rt,
                    definitions,
                    url,
                    installed_task_factory=installed_factory,
                    prev_task_factory=prev_factory,
                )
            )
        if raw.get('kind') == 'invalid_config':
            return Err(decode_invalid_config(required_field(raw, 'problems', 'test_runtime.create'), CallName.CREATE))
        # SAFETY: when `ok` is false and the kind is not `invalid_config`, the core puts the refusal bytes under `refusal_meta`.
        meta = cast('bytes', raw['refusal_meta'])
        return Err(
            # SAFETY: the core refuses this call only with the reasons that the catalog lists for it; the cast names them.
            cast(
                'InvalidCall[TestCreateInvalid] | DeployError[TestCreateDeploy] | TransientError[TestCreateTransient]',
                reason_of(decode_refusal(meta), CallName.TEST_RUNTIME),
            )
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        _ = (kind, trace)
        await self._end(failure=error)

    async def close(self) -> None:
        """Drops the test schema of the runtime and closes its database connections. `async with runtime:` closes it
        at the end of the block.

        Raises `HorsiesDefect` when a fault that the test armed never happened, or when another armed fault replaced it
        before it happened. A test that already failed keeps its own exception.
        """
        await self._end(failure=sys.exception())

    async def _end(self, *, failure: BaseException | None) -> None:
        """Closes the runtime, then reports the armed faults that never happened. `failure`: what ended the test."""
        faults = self._core.faults_not_met()
        try:
            await self._core.close_async()
        finally:
            if self._installed_task_factory is not None:
                loop = asyncio.get_running_loop()
                if loop.get_task_factory() is self._installed_task_factory:
                    loop.set_task_factory(self._prev_task_factory)
                self._installed_task_factory = None
                self._prev_task_factory = None
        if faults is None:
            return
        if failure is None:
            raise HorsiesDefect('TestRuntime', faults)
        sys.stderr.write(f'horsies test runtime: {faults}\n')

    @property
    def app(self) -> AsyncHorsies:
        return self._app

    @property
    def clock(self) -> TestClock:
        return self._clock

    def crash_at(self, point: CrashPoint) -> None:
        """The next pass of the engine that reaches `point` dies; a fresh worker recovers."""
        self._core.crash_at(point.value)

    def lose_next_reply(self, call: CallName) -> None:
        """Commits the next call of `call` and loses its reply. The library repeats it inside the call with the same run id,
        so the caller sees the committed answer. `SERVE`, `PARSE` and `TEST_RUNTIME` have no reply to lose: naming one
        is a test-setup defect."""
        self._core.lose_next_reply(call.value)

    def lose_reply_until_give_up(self, call: CallName) -> None:
        """Commits the next call of `call` and loses the reply of every try until the bound of `give_up_after` passes:
        the app sees the Maybe outcome of the call (with `LostReply`). `lose_next_reply` loses one reply, which the
        in-call repair repairs, so the app sees the success. Naming `SERVE`, `PARSE` or `TEST_RUNTIME` is a test-setup
        defect."""
        self._core.lose_reply_until_give_up(call.value)

    async def run_next(self) -> Ok[bool] | Err[DeployError[TestRunDeploy] | TransientError[TestRunTransient]]:
        """Runs one due item (an attempt, a wake-up, a timer, a schedule fire); `Ok(False)`: nothing was due."""
        meta, values = wt.encode_test_step()
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        if not answered:
            return Err(
                # SAFETY: the core refuses this call only with the reasons that the catalog lists for it; the cast names them.
                cast(
                    'DeployError[TestRunDeploy] | TransientError[TestRunTransient]',
                    reason_of(decode_refusal(ans_meta), CallName.TEST_RUNTIME),
                )
            )
        return Ok(wt.decode_test_step_answer(ans_meta, ans_values))

    async def lose_worker(self) -> Ok[None] | Err[DeployError[TestRunDeploy] | TransientError[TestRunTransient]]:
        """Loses the worker with its claims; the next `run_next` recovers as a new worker."""
        meta, values = wt.encode_test_lose_worker()
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        if not answered:
            return Err(
                # SAFETY: the core refuses this call only with the reasons that the catalog lists for it; the cast names them.
                cast(
                    'DeployError[TestRunDeploy] | TransientError[TestRunTransient]',
                    reason_of(decode_refusal(ans_meta), CallName.TEST_RUNTIME),
                )
            )
        wt.decode_test_lose_worker_answer(ans_meta, ans_values)
        return Ok(None)

    @overload
    def with_body[In, T, E: Error](
        self,
        task: Task[In, T, E],
        stand_in: Callable[[AsyncAttempt, In], Awaitable[TaskResult[T, E]]] | Callable[[Attempt, In], TaskResult[T, E]],
    ) -> None:
        """Replaces the body of a task in this runtime."""
    @overload
    def with_body[In, T, E: Error](
        self,
        task: DatabaseStepTask[In, T, E],
        stand_in: Callable[[AsyncCallerTransaction, In], Awaitable[TaskResult[T, E]]]
        | Callable[[CallerTransaction, In], TaskResult[T, E]],
    ) -> None:
        """Replaces the body of a database step task in this runtime."""
    def with_body(
        self,
        task: Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any],
        # SAFETY: the stand-in has the signature of the body of the task; the typed overloads above check it.
        stand_in: Callable[..., Any],
    ) -> None:
        """Replaces the body of a task in this runtime.

        Replaces the body of a database step task in this runtime.
        """
        if isinstance(task, DatabaseStepTask):
            runner, is_blocking = wrap_database_step_body(task, stand_in=stand_in)
            self._core.with_database_step_body(task.name, runner, is_blocking)
            return
        runner, is_blocking = wrap_task_body(task, stand_in=stand_in)
        if is_blocking:
            self._core.with_blocking_body(task.name, runner)
        else:
            self._core.with_body(task.name, runner)

    async def run_until_idle(
        self, *, max_items: int
    ) -> Ok[int] | Err[
        ItemLimitReached
        | InvalidCall[TestRunUntilIdleInvalid]
        | DeployError[TestRunUntilIdleDeploy]
        | TransientError[TestRunUntilIdleTransient]
    ]:
        """Runs every due item until idle (`max_items` 1 to 1,000,000) and gives the number of items that ran."""
        refused = _count_refusal(
            max_items, 'max_items', _defaults.RUN_UNTIL_IDLE_ITEMS_MINIMUM, _defaults.RUN_UNTIL_IDLE_ITEMS_MAXIMUM
        )
        if refused is not None:
            return Err(refused)
        meta, values = wt.encode_test_run_until_idle(max_items)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        if not answered:
            return Err(
                # SAFETY: the core refuses this call only with the reasons that the catalog lists for it; the cast names them.
                cast(
                    'ItemLimitReached | InvalidCall[TestRunUntilIdleInvalid] | DeployError[TestRunUntilIdleDeploy] | TransientError[TestRunUntilIdleTransient]',
                    reason_of(decode_refusal(ans_meta), CallName.TEST_RUNTIME),
                )
            )
        return Ok(wt.decode_test_run_until_idle_answer(ans_meta, ans_values))


__all__ = ['CrashPoint', 'TestClock', 'TestRuntime']
