# Perennial API v10, Python projection: the test runtime, in the process, on a real PostgreSQL test database.

from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from enum import Enum
from types import TracebackType
from typing import Self, final, overload

from ._app import AsyncCallerTransaction, AsyncPerennial, InvalidConfig
from ._blocking import Attempt, CallerTransaction
from ._codes import (
    TestClockAdvanceDeploy, TestClockAdvanceInvalid, TestClockAdvanceTransient, TestClockNowDeploy,
    TestClockNowTransient, TestCreateDeploy, TestCreateInvalid, TestCreateTransient, TestRunDeploy, TestRunTransient,
    TestRunUntilIdleDeploy, TestRunUntilIdleInvalid, TestRunUntilIdleTransient,
)
from ._context import AsyncAttempt
from ._definitions import DatabaseStepTask, Definitions, Error, Task
from ._outcomes import Err, Ok, TaskResult
from ._reasons import CallName, DeployError, InvalidCall, ItemLimitReached, TransientError

class CrashPoint(Enum):
    """The point of the engine where the next pass dies, as a process crash would."""
    AFTER_SEND_COMMIT = "AFTER_SEND_COMMIT"
    """Just after a call that makes a run commits (`send`, `start`, a batch, `signal_or_start`, `rerun`)."""
    AFTER_CLAIM_COMMIT = "AFTER_CLAIM_COMMIT"
    AFTER_BEGIN_COMMIT = "AFTER_BEGIN_COMMIT"
    CHILD_PROCESS_DIES_IN_BODY = "CHILD_PROCESS_DIES_IN_BODY"
    """The body of an attempt runs to its end, then its child process dies: the attempt is lost, and its effects stay."""
    BEFORE_END_COMMIT = "BEFORE_END_COMMIT"
    AFTER_END_COMMIT = "AFTER_END_COMMIT"
    AFTER_WAKE_UP_CLAIM_COMMIT = "AFTER_WAKE_UP_CLAIM_COMMIT"
    AFTER_WAKE_UP_BEGIN_COMMIT = "AFTER_WAKE_UP_BEGIN_COMMIT"
    CHILD_PROCESS_DIES_IN_WAKE_UP = "CHILD_PROCESS_DIES_IN_WAKE_UP"
    """The child process of a wake-up dies before the wake-up commits its end: it counts as a crash of the run, up to the
    crash limit, and the worker lives on."""
    BEFORE_WAKE_UP_SLICE_COMMIT = "BEFORE_WAKE_UP_SLICE_COMMIT"
    AFTER_WAKE_UP_SLICE_COMMIT = "AFTER_WAKE_UP_SLICE_COMMIT"
    AFTER_FRONTIER_COMMIT = "AFTER_FRONTIER_COMMIT"
    """Just after the commit of newly ready graph nodes."""
    AFTER_RECORDED_CALL_COMMIT = "AFTER_RECORDED_CALL_COMMIT"
    """Just after a call of a durable body on another run (a send, a start, a signal, a command, a read) commits with its record."""
    BEFORE_DATABASE_STEP_COMMIT = "BEFORE_DATABASE_STEP_COMMIT"
    AFTER_SEGMENT_COMMIT = "AFTER_SEGMENT_COMMIT"
    """Just after a durable run moved to its next segment."""
    AFTER_QUARANTINE_COMMIT = "AFTER_QUARANTINE_COMMIT"
    AFTER_RUN_END_BEFORE_NOTICE = "AFTER_RUN_END_BEFORE_NOTICE"
    """After the commit of the end of a run, before the local telemetry notice."""

@final
class TestClock:
    """The database clock (`perennial_now()`) of the test runtime."""
    async def advance(
        self, by: timedelta
    ) -> Ok[datetime] | Err[
        InvalidCall[TestClockAdvanceInvalid] | DeployError[TestClockAdvanceDeploy] | TransientError[TestClockAdvanceTransient]
    ]:
        """Moves the clock by `by` (> 0) and gives the new UTC time; due timers fire at the next `run_next`."""
    async def now(self) -> Ok[datetime] | Err[DeployError[TestClockNowDeploy] | TransientError[TestClockNowTransient]]: ...

@final
class TestRuntime:
    """The test runtime in the process, on a real PostgreSQL test database. `async with runtime:` drops its schema.
    It starts no child process: a real crash, a kill at a timeout and a thread seat need a running worker."""
    @staticmethod
    async def create(
        definitions: Definitions, *, url: str, wake_up_crash_limit: int = 3, give_up_after: timedelta = ...
    ) -> Ok[TestRuntime] | Err[
        InvalidConfig | InvalidCall[TestCreateInvalid] | DeployError[TestCreateDeploy] | TransientError[TestCreateTransient]
    ]:
        """Makes a fresh schema in the test database at `url` and registers `definitions` with no worker profile
        (`wake_up_crash_limit` 1 to 1,000; `give_up_after` 0 or more, default 5 s: how long the app's calls repeat a lost
        or failed database call; zero is one try). Refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`) and a test
        database that another live runtime holds (`TEST_DATABASE_IN_USE`)."""
    async def __aenter__(self) -> Self: ...
    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None: ...
    async def close(self) -> None:
        """Drops the test schema of the runtime and closes its database connections. `async with runtime:` closes it
        at the end of the block.

        Raises `PerennialDefect` when a fault that the test armed never happened. An armed crash point that another armed
        crash point replaced did not happen. A test that already failed keeps its own exception."""
        # The test runtime's close is a model call where a test runtime is a value (Python, TypeScript).
    @property
    def app(self) -> AsyncPerennial: ...
    @property
    def clock(self) -> TestClock: ...
    def crash_at(self, point: CrashPoint) -> None:
        """The next pass of the engine that reaches `point` dies; a fresh worker recovers."""
    def lose_next_reply(self, call: CallName) -> None:
        """Commits the next call of `call` and loses its reply. The library repeats it inside the call with the same
        run id, so the caller sees the committed answer. Each arm stands for one call: armed twice, the next two calls of `call`
        lose a reply. `SERVE`, `PARSE` and `TEST_RUNTIME` have no reply to lose:
        naming one is a test-setup defect."""
    def lose_reply_until_give_up(self, call: CallName) -> None:
        """Commits the next call of `call` and loses the reply of every try until the bound of `give_up_after` passes:
        the app sees the Maybe outcome of the call (with `LostReply`). `lose_next_reply` loses one reply, which the
        in-call repair repairs, so the app sees the success. Naming `SERVE`, `PARSE` or `TEST_RUNTIME` is a test-setup
        defect."""
    async def run_next(self) -> Ok[bool] | Err[DeployError[TestRunDeploy] | TransientError[TestRunTransient]]:
        """Runs one due item (an attempt, a wake-up, a timer, a schedule fire); `Ok(False)`: nothing was due."""
    async def lose_worker(self) -> Ok[None] | Err[DeployError[TestRunDeploy] | TransientError[TestRunTransient]]:
        """Loses the worker with its claims; the next `run_next` recovers as a new worker."""
    @overload
    def with_body[In, T, E: Error](
        self, task: Task[In, T, E],
        stand_in: Callable[[AsyncAttempt, In], Awaitable[TaskResult[T, E]]] | Callable[[Attempt, In], TaskResult[T, E]],
    ) -> None:
        """Replaces the body of a task in this runtime."""
    @overload
    def with_body[In, T, E: Error](
        self, task: DatabaseStepTask[In, T, E],
        stand_in: Callable[[AsyncCallerTransaction, In], Awaitable[TaskResult[T, E]]]
        | Callable[[CallerTransaction, In], TaskResult[T, E]],
    ) -> None:
        """Replaces the body of a database step task in this runtime."""
    async def run_until_idle(
        self, *, max_items: int
    ) -> Ok[int] | Err[
        ItemLimitReached | InvalidCall[TestRunUntilIdleInvalid] | DeployError[TestRunUntilIdleDeploy]
        | TransientError[TestRunUntilIdleTransient]
    ]:
        """Runs every due item until idle (`max_items` 1 to 1,000,000) and gives the number of items that ran."""
