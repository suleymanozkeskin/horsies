# Perennial API v10, Python projection: task attempts, the durable context, wait members, graphs and end-hook inputs.
# A failed outcome that a body never looks at ends the attempt or the run as failed (`UNHANDLED_FAILED_OUTCOME`; a Maybe
# outcome that it never looks at: `UNHANDLED_MAYBE_OUTCOME`); a body may return a failed outcome of its calls that the
# next attempt can safely repeat (`FAILED_OUTCOME_RETURNED`): a `Not...` outcome, or the `Maybe...` of a keyed call,
# never the `Maybe...` of an unkeyed call (a type error). `ignore(outcome)` is the one
# deliberate discard. Progress writes (`publish`, `output.write`) and `ctx.reply` give no outcome: Perennial records a
# failure there, and the run goes on.

from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from enum import Enum
from typing import LiteralString, Never, final, overload
from uuid import UUID

from ._app import AsyncNoWaitApp
from ._codes import RecordedValueInvalid
from ._definitions import (
    DatabaseStepTask, StartBy, DurableFunction, EndHook, Graph, Once, Patch, PublishedValue, Queue, Retention, Signal,
    Task,
)
from ._outcomes import (
    AttemptPublishedReadOutcome, ChildOutcome, DurableEndChange, Err, First, FirstOfList, GraphChildNodeOutcome,
    GraphChildOutcome,
    GraphEndChange, NoStopRequest, NodeOutcome, NotCompleted, Ok, PublishedChange, RecordedKeyedSendOutcome,
    RecordedKeyedStartOutcome, RecordedVersionMoveOutcome, RecordedPublishedReadOutcome, RecordedRequestEndOutcome,
    RecordedSendOutcome, RecordedSignalOrStartOutcome, RecordedSignalOutcome, RecordedStartOutcome,
    RecordedStateReadOutcome, RecordedTaskCancelOutcome, RecordedUnblockOutcome, RecordedWorkflowCommandOutcome,
    ReplyChange, StateChange, StepOutcome, StopRequested, TaskEndChange,
)
from ._reasons import ChildStepKeptRunning, EndJoinNotMet, InvalidCall, NewSegmentWithOpenSteps
from ._runs import (
    AnyDurableRunRef, AnyRunRef, AnyTaskRunRef, AnyWorkflowRunRef, CancelScope, ChangeToken, DurableRunRef,
    GraphRunRef, Origin, QuarantineId, RunEndKind, RunningSteps, SignalAwaitingReply, SignalSent, StepEndKind,
    RanOnTestRuntime, TaskRunId, TaskRunRef, TaskRunFacts, WorkerId, WorkflowRunId, WorkflowRunFacts,
)

# --- Task attempts

@final
class AsyncOutputWriter:
    """Live output of one attempt: ordered byte chunks (1 to 65,536 bytes each), read with `app.wait_output`. Chunk
    numbers start at 1 in every attempt."""
    async def write(self, chunk: bytes) -> None:
        """No outcome: Perennial records a failure (a lost claim, a full output, an inline step), and the attempt goes
        on. A chunk over 65,536 bytes is a defect."""

@final
class AsyncAttempt:
    """One attempt of a task run, as an `async def` task body sees it."""
    @property
    def output(self) -> AsyncOutputWriter: ...
    @property
    def operation_key(self) -> str:
        """The same in every attempt of this task run and in every rerun of it; pass it alone to an outside system as
        its equality key."""
    @property
    def fencing_token(self) -> int:
        """Strictly grows per attempt; pass it only to a store that refuses a write with a lower token."""
    @property
    def app(self) -> AsyncNoWaitApp:
        """The calls that a task body may make (no waits)."""
    @property
    def run_id(self) -> TaskRunId: ...
    @property
    def number(self) -> int:
        """The 1-based attempt number (1 to 32,767)."""
    @property
    def worker(self) -> WorkerId | RanOnTestRuntime: ...
    @property
    def origin(self) -> Origin:
        """What made this task run."""
    @property
    def root_origin(self) -> Origin:
        """The origin of the root run of this run's tree (a rerun starts a new tree)."""
    def stop_request(self) -> StopRequested | NoStopRequest:
        """A stop request that reached this attempt; a `LEAVE_TO_BODY` task checks it."""
    async def wait_stop_request(self) -> StopRequested:
        """Waits until a stop request reaches this attempt, and gives it; at once when one reached it before. Run it as
        an asyncio task beside the work. With no stop request the wait ends with the body: Perennial cancels a wait that is
        open when the body returns."""
    async def publish[V](self, published: PublishedValue[V], value: V) -> None:
        """No outcome: Perennial records a failure, and the attempt goes on. Fenced by the claim of the attempt."""
    async def read_published[V](self, published: PublishedValue[V]) -> AttemptPublishedReadOutcome[V]:
        """The latest value that this task run published under this name (an earlier attempt, or this one)."""

# --- Wait members, signals and the end request

class WaitMember[A]:
    """One member of a durable wait (`wait_first`). `A` is the answer when this member comes first."""
    def _answer(self) -> A: ...

class WaitAllMember[A](WaitMember[A]):
    """A member that `wait_all` also takes (`Pending` or a `ChangeOf` member)."""

@final
class SignalArrival[A](WaitMember[A]):
    """The arrival of a signal, or of the end request."""

@final
class SignalReceived[S]:
    """A signal that a wait took. Reply with `ctx.reply(it, value)` when the signal has a reply type."""
    __match_args__ = ("payload", "match_key", "sent_at")
    @property
    def payload(self) -> S: ...
    @property
    def match_key(self) -> str | None: ...
    @property
    def sent_at(self) -> datetime: ...

@final
class EndRunCancelled:
    """What a durable body returns to end cancelled after an end request (`END_REQUEST_ACCEPTED_BY_CODE`). Made only
    by `EndRequested.end_run_cancelled()`."""

@final
class EndRequested:
    """A wait took the end request of the run. Still open at `window_ends_at`, the run ends cancelled."""
    @property
    def requested_at(self) -> datetime: ...
    @property
    def window_ends_at(self) -> datetime: ...
    @property
    def reason(self) -> str: ...
    def end_run_cancelled(self) -> EndRunCancelled: ...

@final
class TimeReached:
    """The `until` bound of a durable wait came first."""
    @property
    def reached_at(self) -> datetime: ...

@final
class NewSegment:
    """What a durable body returns to go on in a fresh segment with the same run id (`ctx.new_segment`)."""

class Pending[A](WaitAllMember[A]):
    """A started step that is not waited for yet; pass it to `wait`, `wait_first`, `wait_all`, their list forms or `stop_steps`."""

@final
class StepItem[In]:
    """One item of `ctx.start_steps`: an input with the options of `ctx.start_step` (`end_hooks` 0 to 8)."""
    def __init__(
        self, input: In, *, start_by: StartBy | None = None, priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> None: ...
    def _input(self) -> In: ...

@final
class ChildPending[A, R](Pending[A]):
    """A started child workflow run that is not waited for yet; `run` is the child's typed run ref. Pass it to
    `wait_first`, `wait_all`, `wait_all_list` or `stop_steps`."""
    @property
    def run(self) -> R: ...

class ChildAtParentEnd(Enum):
    """What a started child run does when its parent ends."""
    CANCEL = "CANCEL"
    KEEP_RUNNING = "KEEP_RUNNING"

class Unfinished(Enum):
    """What `wait`, `wait_first` and `wait_first_list` do with the members that have not finished when the answer comes."""
    LET_RUN = "LET_RUN"
    """They go on: a step or a child that the body does not stop runs to its end."""
    STOP = "STOP"
    """The open steps and children among them are stopped, as `stop_steps` does. The answer comes when they have ended, so
    the body never goes on beside one."""

@final
class Named[K: LiteralString, A]:
    """One member of `wait_first` with its name: `Named("primary", step)`. The name is a fixed text that is an
    identifier: an ASCII letter or `_` first, then ASCII letters, digits or `_`, and not `_`
    alone."""
    def __init__(self, name: K, member: WaitMember[A], /) -> None: ...

@final
class ChangeOf:
    """Wait members that observe another run inside `wait_first` and `wait_all`."""
    @overload
    @staticmethod
    def end[In, T, E](run: TaskRunRef[In, T, E]) -> WaitAllMember[TaskEndChange[T, E]]: ...
    @overload
    @staticmethod
    def end[In, T, E](run: DurableRunRef[In, T, E]) -> WaitAllMember[DurableEndChange[T, E]]: ...
    @overload
    @staticmethod
    def end[In, T](run: GraphRunRef[In, T]) -> WaitAllMember[GraphEndChange[T]]: ...
    @staticmethod
    def state(run: AnyWorkflowRunRef, after: ChangeToken | None = None) -> WaitAllMember[StateChange]:
        """The state of a workflow run (no `after`: the current state at once; a token: a newer state). A task run has
        no state wait: wait for its end or a published value."""
    @staticmethod
    def published[V](
        run: AnyRunRef, published: PublishedValue[V], after: ChangeToken | None = None
    ) -> WaitAllMember[PublishedChange[V]]: ...
    @staticmethod
    def reply[R](sent: SignalAwaitingReply[R]) -> WaitAllMember[ReplyChange[R]]: ...

# --- The durable context

@final
class AsyncWorkflowContext:
    """The context of an `async def` durable body. Every call is recorded and replayed; the replay handles transient
    and deployment faults, so a call lists only what the body must decide. Read no clock, randomness, file, network or
    database directly (`perennial check` scans for them)."""
    async def run_step[In, T, E](
        self, task: Task[In, T, E], input: In, *, start_by: StartBy | None = None, priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
        among: Sequence[Task[In, T, E]] | None = None,
    ) -> StepOutcome[T, E]:
        """Runs a queued task step and waits for its end. The declared errors `E` come as themselves.

        `among`: the tasks that this call can start, for a `task` that the code picks at run time. A pick outside
        the list quarantines the run with `STEP_NOT_IN_DEFINITIONS`."""
    async def start_step[In, T, E](
        self, task: Task[In, T, E], input: In, *, start_by: StartBy | None = None, priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
        among: Sequence[Task[In, T, E]] | None = None,
    ) -> Pending[StepOutcome[T, E]]:
        """Starts a queued task step with no wait (`end_hooks` 0 to 8).

        `among`: the tasks that this call can start, for a `task` that the code picks at run time. A pick outside
        the list quarantines the run with `STEP_NOT_IN_DEFINITIONS`."""
    async def start_steps[In, T, E](
        self, task: Task[In, T, E], items: Sequence[StepItem[In]], *, among: Sequence[Task[In, T, E]] | None = None
    ) -> tuple[Pending[StepOutcome[T, E]], ...]:
        """Starts one queued step of `task` for each item (1 to 10,000) with no wait, and gives their `Pending` in item
        order: pass them to `wait_all_list`. An item that a full run limit or a passed start bound refuses is a step that
        failed; the other items start.

        `among`: the tasks that this call can start, for a `task` that the code picks at run time. A pick outside
        the list quarantines the run with `STEP_NOT_IN_DEFINITIONS`."""
    async def run_inline_step[In, T, E](
        self, task: Task[In, T, E], input: In, *, end_hooks: Sequence[EndHook] = (),
        among: Sequence[Task[In, T, E]] | None = None,
    ) -> StepOutcome[T, E]:
        """Runs a short task in the seat of the wake-up, with no queue (so no deadline and no priority).

        `among`: the tasks that this call can run, for a `task` that the code picks at run time. A pick outside
        the list quarantines the run with `STEP_NOT_IN_DEFINITIONS`."""
    async def run_database_step[In, T, E](
        self, task: DatabaseStepTask[In, T, E], input: In, *, end_hooks: Sequence[EndHook] = (),
        among: Sequence[DatabaseStepTask[In, T, E]] | None = None,
    ) -> StepOutcome[T, E]:
        """Runs a database step task inside the step transaction of the wake-up: once, with the record of the step.

        `among`: the tasks that this call can run, for a `task` that the code picks at run time. A pick outside
        the list quarantines the run with `STEP_NOT_IN_DEFINITIONS`."""
    @overload
    async def run_child[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, deadline: timedelta | None = None,
        priority: int | None = None, end_hooks: Sequence[EndHook] = (),
        among: Sequence[DurableFunction[In, T, E]] | None = None,
    ) -> ChildOutcome[T, E]:
        """Starts a child run and waits for its end (nesting depth at most 32).

        `among`: the workflows that this call can start, for a `workflow` that the code picks at run time. A pick outside
        the list quarantines the run with `STEP_NOT_IN_DEFINITIONS`."""
    @overload
    async def run_child[In, T](
        self, workflow: Graph[In, T], input: In, *, deadline: timedelta | None = None, priority: int | None = None,
        end_hooks: Sequence[EndHook] = (), among: Sequence[Graph[In, T]] | None = None,
    ) -> GraphChildOutcome[T]: ...
    @overload
    async def start_child[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, when_parent_ends: ChildAtParentEnd,
        deadline: timedelta | None = None, priority: int | None = None, end_hooks: Sequence[EndHook] = (),
        among: Sequence[DurableFunction[In, T, E]] | None = None,
    ) -> ChildPending[ChildOutcome[T, E], DurableRunRef[In, T, E]]: ...
    @overload
    async def start_child[In, T](
        self, workflow: Graph[In, T], input: In, *, when_parent_ends: ChildAtParentEnd,
        deadline: timedelta | None = None, priority: int | None = None, end_hooks: Sequence[EndHook] = (),
        among: Sequence[Graph[In, T]] | None = None,
    ) -> ChildPending[GraphChildOutcome[T], GraphRunRef[In, T]]: ...
    async def send[In, T, E](
        self, task: Task[In, T, E], input: In, *, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> RecordedSendOutcome[TaskRunRef[In, T, E]]:
        """Sends a task run that this run does not wait for."""
    async def send_keyed[In, T, E](
        self, task: Task[In, T, E], input: In, *, key: Once, start_by: StartBy | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> RecordedKeyedSendOutcome[TaskRunRef[In, T, E]]: ...
    @overload
    async def start[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> RecordedStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start[In, T](
        self, workflow: Graph[In, T], input: In, *, deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> RecordedStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def start_keyed[In, T, E](
        self, workflow: DurableFunction[In, T, E], input: In, *, key: Once, deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> RecordedKeyedStartOutcome[DurableRunRef[In, T, E]]: ...
    @overload
    async def start_keyed[In, T](
        self, workflow: Graph[In, T], input: In, *, key: Once, deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None, priority: int | None = None, retention: Retention | None = None,
    ) -> RecordedKeyedStartOutcome[GraphRunRef[In, T]]: ...
    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, run: AnyWorkflowRunRef, payload: Signal[Never], *, match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> RecordedSignalOutcome[SignalSent]: ...
    @overload
    async def signal[R](
        self, run: AnyDurableRunRef, payload: Signal[R], *, match_key: str | None = None, dedup_key: str | None = None,
    ) -> RecordedSignalOutcome[SignalAwaitingReply[R]]: ...
    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]  # SAFETY: a `Signal[Never]` fits the overload of `Signal[R]` too, with `R = Never`; the first overload wins.
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[Never], *, key: Once,
        match_key: str | None = None, dedup_key: str | None = None,
    ) -> RecordedSignalOrStartOutcome[DurableRunRef[In, T, E], SignalSent]:
        """Signals the open run of `key`, or starts a new run with `key` and the signal when `key` names no run, in one
        step. Recorded. `dedup_key` is optional here: the record of this run holds the call, so a replay sends no second
        signal."""
    @overload
    async def signal_or_start[In, T](
        self, workflow: Graph[In, T], input: In, payload: Signal[Never], *, key: Once, match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> RecordedSignalOrStartOutcome[GraphRunRef[In, T], SignalSent]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self, workflow: DurableFunction[In, T, E], input: In, payload: Signal[R], *, key: Once,
        match_key: str | None = None, dedup_key: str | None = None,
    ) -> RecordedSignalOrStartOutcome[DurableRunRef[In, T, E], SignalAwaitingReply[R]]: ...
    @overload
    async def state(self, run: AnyTaskRunRef) -> RecordedStateReadOutcome[TaskRunFacts]: ...
    @overload
    async def state(self, run: AnyWorkflowRunRef) -> RecordedStateReadOutcome[WorkflowRunFacts]: ...
    async def published[V](self, run: AnyRunRef, published: PublishedValue[V]) -> RecordedPublishedReadOutcome[V]: ...
    async def publish[V](self, published: PublishedValue[V], value: V) -> None:
        """No outcome: Perennial records a failure, and the run goes on. A value over the protocol maximum is a defect;
        over the registered limit it quarantines the run."""
    async def reply[R](self, received: SignalReceived[Signal[R]], value: R) -> None:
        """Replies to a received signal. A second reply to one signal is a defect (`PerennialDefect`)."""
    async def wait[A](
        self, member: WaitMember[A], /, *, until: timedelta | datetime, unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> A | TimeReached:
        """Waits for one member, or `until` (> 0, no maximum), and gives the answer of the member itself. `unfinished` says
        what happens to a step or a child that has not ended at `until`. For more than one member: `wait_first` or
        `wait_all`."""
    # `wait_first` takes 2 to 8 members (one overload for each count).
    @overload
    async def wait_first[KA: LiteralString, A, KB: LiteralString, B](
        self, a: Named[KA, A], b: Named[KB, B], /, *, until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> First[KA, A] | First[KB, B] | TimeReached:
        """Waits for the first of 2 to 8 members, or `until` (> 0, no maximum). Each member has a name, a fixed text that no
        other member of the call has. The answer is `First(member, answer)` with the name of the member that came first.
        `unfinished` says what happens to the members that have not finished: they go on, or they are stopped before the
        answer."""
    @overload
    async def wait_first[KA: LiteralString, A, KB: LiteralString, B, KC: LiteralString, C](
        self, a: Named[KA, A], b: Named[KB, B], c: Named[KC, C], /, *, until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> First[KA, A] | First[KB, B] | First[KC, C] | TimeReached: ...
    @overload
    async def wait_first[KA: LiteralString, A, KB: LiteralString, B, KC: LiteralString, C, KD: LiteralString, D](
        self, a: Named[KA, A], b: Named[KB, B], c: Named[KC, C], d: Named[KD, D], /, *, until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> First[KA, A] | First[KB, B] | First[KC, C] | First[KD, D] | TimeReached: ...
    @overload
    async def wait_first[
        KA: LiteralString, A, KB: LiteralString, B, KC: LiteralString, C, KD: LiteralString, D, KE: LiteralString, E
    ](
        self, a: Named[KA, A], b: Named[KB, B], c: Named[KC, C], d: Named[KD, D], e: Named[KE, E], /, *,
        until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> First[KA, A] | First[KB, B] | First[KC, C] | First[KD, D] | First[KE, E] | TimeReached: ...
    @overload
    async def wait_first[
        KA: LiteralString, A, KB: LiteralString, B, KC: LiteralString, C, KD: LiteralString, D, KE: LiteralString, E,
        KF: LiteralString, F
    ](
        self, a: Named[KA, A], b: Named[KB, B], c: Named[KC, C], d: Named[KD, D], e: Named[KE, E], f: Named[KF, F],
        /, *, until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> First[KA, A] | First[KB, B] | First[KC, C] | First[KD, D] | First[KE, E] | First[KF, F] | TimeReached: ...
    @overload
    async def wait_first[
        KA: LiteralString, A, KB: LiteralString, B, KC: LiteralString, C, KD: LiteralString, D, KE: LiteralString, E,
        KF: LiteralString, F, KG: LiteralString, G
    ](
        self, a: Named[KA, A], b: Named[KB, B], c: Named[KC, C], d: Named[KD, D], e: Named[KE, E], f: Named[KF, F],
        g: Named[KG, G], /, *, until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> (
        First[KA, A] | First[KB, B] | First[KC, C] | First[KD, D] | First[KE, E] | First[KF, F] | First[KG, G] |
        TimeReached
    ): ...
    @overload
    async def wait_first[
        KA: LiteralString, A, KB: LiteralString, B, KC: LiteralString, C, KD: LiteralString, D, KE: LiteralString, E,
        KF: LiteralString, F, KG: LiteralString, G, KH: LiteralString, H
    ](
        self, a: Named[KA, A], b: Named[KB, B], c: Named[KC, C], d: Named[KD, D], e: Named[KE, E], f: Named[KF, F],
        g: Named[KG, G], h: Named[KH, H], /, *, until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> (
        First[KA, A] | First[KB, B] | First[KC, C] | First[KD, D] | First[KE, E] | First[KF, F] | First[KG, G] |
        First[KH, H] | TimeReached
    ): ...
    async def wait_first_list[A](
        self, members: Sequence[WaitMember[A]], *, until: timedelta | datetime,
        unfinished: Unfinished = Unfinished.LET_RUN,
    ) -> FirstOfList[A] | TimeReached:
        """Waits for the first member of one list (1 to 10,000), or `until` (> 0, no maximum): the list form of
        `wait_first`, for members that the run makes. The answer is `FirstOfList(index, answer)` with the index in
        `members`. `unfinished`: as in `wait_first`."""
    @overload
    async def wait_all[A](
        self, a: Pending[A], /,
    ) -> tuple[A]:
        """Waits for 1 to 8 `Pending` or `ChangeOf` members. A call with only `Pending` members and no
        `until` gives the tuple of the results. `on_signal` and a `ChangeOf` member need `until`. Only a call
        with `until` can give `TimeReached` or a signal."""
    @overload
    async def wait_all[A, S = Never](
        self, a: WaitAllMember[A], /, *, on_signal: Sequence[SignalArrival[S]] | None = None,
        until: timedelta | datetime,
    ) -> tuple[A] | S | TimeReached: ...
    @overload
    async def wait_all[A, B](
        self, a: Pending[A], b: Pending[B], /,
    ) -> tuple[A, B]: ...
    @overload
    async def wait_all[A, B, S = Never](
        self, a: WaitAllMember[A], b: WaitAllMember[B], /, *, on_signal: Sequence[SignalArrival[S]] | None = None,
        until: timedelta | datetime,
    ) -> tuple[A, B] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C](
        self, a: Pending[A], b: Pending[B], c: Pending[C], /,
    ) -> tuple[A, B, C]: ...
    @overload
    async def wait_all[A, B, C, S = Never](
        self, a: WaitAllMember[A], b: WaitAllMember[B], c: WaitAllMember[C], /, *,
        on_signal: Sequence[SignalArrival[S]] | None = None, until: timedelta | datetime,
    ) -> tuple[A, B, C] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D](
        self, a: Pending[A], b: Pending[B], c: Pending[C], d: Pending[D], /,
    ) -> tuple[A, B, C, D]: ...
    @overload
    async def wait_all[A, B, C, D, S = Never](
        self, a: WaitAllMember[A], b: WaitAllMember[B], c: WaitAllMember[C], d: WaitAllMember[D], /, *,
        on_signal: Sequence[SignalArrival[S]] | None = None, until: timedelta | datetime,
    ) -> tuple[A, B, C, D] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E](
        self, a: Pending[A], b: Pending[B], c: Pending[C], d: Pending[D], e: Pending[E], /,
    ) -> tuple[A, B, C, D, E]: ...
    @overload
    async def wait_all[A, B, C, D, E, S = Never](
        self, a: WaitAllMember[A], b: WaitAllMember[B], c: WaitAllMember[C], d: WaitAllMember[D],
        e: WaitAllMember[E], /, *, on_signal: Sequence[SignalArrival[S]] | None = None,
        until: timedelta | datetime,
    ) -> tuple[A, B, C, D, E] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E, F](
        self, a: Pending[A], b: Pending[B], c: Pending[C], d: Pending[D], e: Pending[E], f: Pending[F], /,
    ) -> tuple[A, B, C, D, E, F]: ...
    @overload
    async def wait_all[A, B, C, D, E, F, S = Never](
        self, a: WaitAllMember[A], b: WaitAllMember[B], c: WaitAllMember[C], d: WaitAllMember[D],
        e: WaitAllMember[E], f: WaitAllMember[F], /, *, on_signal: Sequence[SignalArrival[S]] | None = None,
        until: timedelta | datetime,
    ) -> tuple[A, B, C, D, E, F] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E, F, G](
        self, a: Pending[A], b: Pending[B], c: Pending[C], d: Pending[D], e: Pending[E], f: Pending[F], g: Pending[G], /,
    ) -> tuple[A, B, C, D, E, F, G]: ...
    @overload
    async def wait_all[A, B, C, D, E, F, G, S = Never](
        self, a: WaitAllMember[A], b: WaitAllMember[B], c: WaitAllMember[C], d: WaitAllMember[D],
        e: WaitAllMember[E], f: WaitAllMember[F], g: WaitAllMember[G], /, *,
        on_signal: Sequence[SignalArrival[S]] | None = None, until: timedelta | datetime,
    ) -> tuple[A, B, C, D, E, F, G] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E, F, G, H](
        self, a: Pending[A], b: Pending[B], c: Pending[C], d: Pending[D], e: Pending[E], f: Pending[F], g: Pending[G], h: Pending[H], /,
    ) -> tuple[A, B, C, D, E, F, G, H]: ...
    @overload
    async def wait_all[A, B, C, D, E, F, G, H, S = Never](
        self, a: WaitAllMember[A], b: WaitAllMember[B], c: WaitAllMember[C], d: WaitAllMember[D],
        e: WaitAllMember[E], f: WaitAllMember[F], g: WaitAllMember[G], h: WaitAllMember[H], /, *,
        on_signal: Sequence[SignalArrival[S]] | None = None, until: timedelta | datetime,
    ) -> tuple[A, B, C, D, E, F, G, H] | S | TimeReached: ...
    @overload
    async def wait_all_list[A](self, pending: Sequence[Pending[A]], *, until: None = None) -> tuple[A, ...]:
        """Waits for every member of one list (1 to 10,000). `on_signal`, which wakes the wait early, and a `ChangeOf`
        member need `until`."""
    @overload
    async def wait_all_list[A, S = Never](
        self, pending: Sequence[WaitAllMember[A]], *, on_signal: Sequence[SignalArrival[S]] | None = None,
        until: timedelta | datetime,
    ) -> tuple[A, ...] | S | TimeReached: ...
    async def stop_steps(self, *pending: Pending[object]) -> None:
        """Asks 1 to 1,000 open steps (`STOPPED_BY_WORKFLOW_CODE`) and children (`CANCELLED_BY_PARENT`) to stop; an
        ended one keeps its outcome."""
    async def sleep(self, until: timedelta | datetime) -> None:
        """Suspends with no worker seat until `until` (> 0, no maximum; `SLEEP_LONGER_THAN_DEADLINE`)."""
    async def record[V](self, compute: Callable[[], V]) -> Ok[V] | Err[InvalidCall[RecordedValueInvalid]]:
        """Runs `compute` once and records its value; a replay gives the recorded value. `compute` does no I/O and
        calls no Perennial (`RECORD_FUNCTION_*`)."""
    async def now(self) -> datetime:
        """The recorded UTC time of this point of the run."""
    async def new_id(self) -> UUID:
        """A recorded UUID."""
    async def patch_applies(self, patch: Patch) -> bool:
        """Recorded: true in a run that first asks for `patch` after the deploy that adds it, false in a run that passed that
        first call before the deploy. The first call decides: each later call gives the same answer, until a new segment."""
    def segment_steps_left(self) -> int:
        """The steps left in this segment before `SEGMENT_FULL`."""
    def new_segment[In](
        self, workflow: DurableFunction[In, object, object], input: In
    ) -> Ok[NewSegment] | Err[NewSegmentWithOpenSteps] | Err[InvalidCall[RecordedValueInvalid]]:
        """A `NewSegment` to return: the run goes on with a fresh record and the same run id (`workflow` of the same
        name, this or another registered version). An input over the stored value limit gives `VALUE_TOO_LARGE`; return the
        segment right after this call: with another `ctx` call between them, such an input holds the run
        (`WORKFLOW_CODE_RAISED`)."""
    def origin(self) -> Origin:
        """What made this workflow run."""
    def root_origin(self) -> Origin:
        """The origin of the root run of this run's tree (a rerun starts a new tree)."""
    @overload
    async def cancel(self, run: AnyTaskRunRef, *, scope: CancelScope, reason: str) -> RecordedTaskCancelOutcome: ...
    @overload
    async def cancel(
        self, run: AnyWorkflowRunRef, *, running_steps: RunningSteps, reason: str
    ) -> RecordedWorkflowCommandOutcome: ...
    async def pause(self, run: AnyWorkflowRunRef, *, reason: str) -> RecordedWorkflowCommandOutcome: ...
    async def resume(self, run: AnyWorkflowRunRef, *, reason: str) -> RecordedWorkflowCommandOutcome: ...
    async def unblock(
        self, run: AnyWorkflowRunRef, *, quarantine: QuarantineId, reason: str
    ) -> RecordedUnblockOutcome: ...
    async def fail(
        self, run: AnyWorkflowRunRef, *, running_steps: RunningSteps, reason: str
    ) -> RecordedWorkflowCommandOutcome:
        """Ends the target run as failed (`FAILED_BY_RUN`)."""
    async def request_end(
        self, run: AnyDurableRunRef, *, window: timedelta, reason: str
    ) -> RecordedRequestEndOutcome: ...
    async def move_to_version(
        self, run: AnyDurableRunRef, *, version: int, reason: str
    ) -> RecordedVersionMoveOutcome: ...

# --- Graphs

class Node:
    """A graph node; as a join member it needs this node to complete."""
    @property
    def id(self) -> str: ...
    def ended(self) -> Ended:
        """A join member that holds when this node ends with any outcome."""

@final
class Ended:
    """A join member that holds when a node ends with any outcome (`node.ended()`)."""

class Join:
    """A rule for `waits_for` and `completes_when`."""

type JoinMember = Node | Ended | Join

@final
class WorkNode[T, E](Node):
    """A graph node that runs a task or a durable function."""
    def value(self) -> T:
        """Stands for the output of the node inside the input of a later node (it must complete; elsewhere a defect)."""
    def outcome(self) -> NodeOutcome[T, E]:
        """Stands for the outcome of the node inside the input of a later node."""

@final
class GraphChildNode[T](Node):
    """A graph node that runs a child graph: its outcome adds `NotCompleted(EndJoinNotMet)`."""
    def value(self) -> T:
        """Stands for the output of the node inside the input of a later node (the node must complete; elsewhere a defect).
        """
    def outcome(self) -> GraphChildNodeOutcome[T]:
        """Stands for the outcome of the node inside the input of a later node."""

@final
class SignalWaitNode[S](Node):
    """A graph node that waits for a signal with no reply. If `until` passes first, the node fails
    (`SIGNAL_WAIT_TIMED_OUT`), the nodes that read its value are skipped, and `.ended()` joins go on."""
    def value(self) -> S:
        """Stands for the signal inside the input of a later node (the node must complete; elsewhere a defect)."""
    def outcome(self) -> NodeOutcome[S, Never]:
        """Stands for the outcome of the node inside the input of a later node."""

@final
class SleepNode(Node):
    """A graph node that waits for a length (from the time it is ready) or a time."""
    def outcome(self) -> NodeOutcome[None, Never]:
        """Stands for the outcome of the node inside the input of a later node."""

@final
class JoinNode(Node):
    """A graph node that holds a join."""
    def outcome(self) -> NodeOutcome[None, Never]:
        """Stands for the outcome of the node inside the input of a later node."""

@final
class AllOf(Join):
    """At least one member: the type refuses an empty join (`GRAPH_JOIN_WITHOUT_MEMBERS` when one is built anyway)."""
    def __init__(self, *members: *tuple[JoinMember, *tuple[JoinMember, ...]]) -> None: ...

@final
class AnyOf(Join):
    """At least one member: the type refuses an empty join (`GRAPH_JOIN_WITHOUT_MEMBERS` when one is built anyway)."""
    def __init__(self, *members: *tuple[JoinMember, *tuple[JoinMember, ...]]) -> None: ...

@final
class QuorumOf(Join):
    """Holds when at least `min_completed` members hold (`QUORUM_ABOVE_DEPENDENCY_COUNT`). At least one member, as
    `AllOf`."""
    def __init__(self, min_completed: int, *members: *tuple[JoinMember, *tuple[JoinMember, ...]]) -> None: ...

@overload
def outcomes_of[T, E](nodes: Sequence[WorkNode[T, E]]) -> tuple[NodeOutcome[T, E], ...]:
    """Stands for the outcomes of `nodes`, in order, inside the input of a later node. The nodes are all task or durable function nodes, or all child graph nodes.
    """
@overload
def outcomes_of[T](nodes: Sequence[GraphChildNode[T]]) -> tuple[GraphChildNodeOutcome[T], ...]: ...

@overload
def values_of[T](nodes: Sequence[WorkNode[T, object]]) -> tuple[T, ...]:
    """Stands for the values of `nodes`, in order, inside the input of a later node. The nodes are all task or durable function nodes, or all child graph nodes.
    """
@overload
def values_of[T](nodes: Sequence[GraphChildNode[T]]) -> tuple[T, ...]: ...

@final
class GraphEnd[T]:
    """The end rule of a graph: its output node and its completion join."""
    def _value(self) -> T: ...

@final
class GraphBuilder:
    """Builds the nodes of one graph run from its input (up to 10,000 nodes; unique ids of 1 to 255 bytes)."""
    def task[In, T, E](
        self, node_id: str, task: Task[In, T, E], input: In, *, waits_for: Join | None = None,
        start_by: StartBy | None = None, queue: Queue | None = None, priority: int | None = None,
        publish_as: PublishedValue[T] | None = None,
        end_hooks: Sequence[EndHook] = (), among: Sequence[Task[In, T, E]] | None = None,
    ) -> WorkNode[T, E]:
        """A task node (no `waits_for`: it runs at once; a join that can no longer hold skips it).

        `among`: the tasks that this call can start, for a `task` that the builder picks at run time. The build refuses a pick
        outside the list (`NODE_DEFINITION_NOT_IN_CANDIDATES`)."""
    @overload
    def child[In, T, E](
        self, node_id: str, workflow: DurableFunction[In, T, E], input: In, *, waits_for: Join | None = None,
        deadline: timedelta | None = None, priority: int | None = None, end_hooks: Sequence[EndHook] = (),
        among: Sequence[DurableFunction[In, T, E]] | None = None,
    ) -> WorkNode[T, E]:
        """A child workflow node. `among`: as in `task`, for a `workflow` that the builder picks at run time."""
    @overload
    def child[In, T](
        self, node_id: str, workflow: Graph[In, T], input: In, *, waits_for: Join | None = None,
        deadline: timedelta | None = None, priority: int | None = None, end_hooks: Sequence[EndHook] = (),
        among: Sequence[Graph[In, T]] | None = None,
    ) -> GraphChildNode[T]: ...
    def signal_wait[S: Signal[Never]](
        self, node_id: str, signal: type[S], *, until: timedelta | datetime, match_key: str | None = None,
        waits_for: Join | None = None,
    ) -> SignalWaitNode[S]: ...
    def sleep(self, node_id: str, until: timedelta | datetime, *, waits_for: Join | None = None) -> SleepNode: ...
    def join(self, node_id: str, join: Join) -> JoinNode:
        """Names a join as a node, so several later nodes can wait for it."""
    def end[T](
        self, *, output: WorkNode[T, object] | GraphChildNode[T] | SignalWaitNode[T], completes_when: Join
    ) -> GraphEnd[T]:
        """Completes with the value of `output` when `completes_when` holds; else the run ends `NotCompleted
        (EndJoinNotMet)`. Every sink node is in `completes_when`. A sleep and a join have no value, so neither is an `output`."""
    def origin(self) -> Origin: ...
    def root_origin(self) -> Origin: ...

# --- End-hook inputs

@final
class RunEndHookInput[In, T, E]:
    """The input of a workflow-run end hook: the run, its input, and how it ended."""
    @classmethod
    def for_check(cls, *, input: In, end: ChildOutcome[T, E] | NotCompleted[EndJoinNotMet]) -> RunEndHookInput[In, T, E]:
        """A sample for the `check_inputs` of a graph that a run end hook starts, for example
        `RunEndHookInput[Order, int, Never].for_check(input=order, end=Completed(2))`. `run` is a ref with an id of zeros and no
        workflow name. A sample is no input of a call."""
    @property
    def run(self) -> DurableRunRef[In, T, E] | GraphRunRef[In, T]: ...
    @property
    def input(self) -> In: ...
    @property
    def end(self) -> ChildOutcome[T, E] | NotCompleted[EndJoinNotMet]: ...
    @property
    def end_kind(self) -> RunEndKind: ...

@final
class StepEndHookInput[In, T, E]:
    """The input of a step end hook: the workflow run, the 1-based `step`, its input, and how it ended
    (`NotCompleted(ChildStepKeptRunning)` when the parent ended and left the child run of the step)."""
    @classmethod
    def for_check(
        cls, *, input: In, end: StepOutcome[T, E] | NotCompleted[EndJoinNotMet] | NotCompleted[ChildStepKeptRunning]
    ) -> StepEndHookInput[In, T, E]:
        """A sample for the `check_inputs` of a graph that a step end hook starts, for example
        `StepEndHookInput[Order, int, Never].for_check(input=order, end=Completed(2))`: step 1 of a run with an id of zeros.
        A sample is no input of a call."""
    @property
    def run_id(self) -> WorkflowRunId: ...
    @property
    def step(self) -> int: ...
    @property
    def input(self) -> In: ...
    @property
    def end(self) -> StepOutcome[T, E] | NotCompleted[EndJoinNotMet] | NotCompleted[ChildStepKeptRunning]: ...
    @property
    def end_kind(self) -> StepEndKind: ...
