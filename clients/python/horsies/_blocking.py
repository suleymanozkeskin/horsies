"""horsies public API, Python client: blocking client mirroring `_app.py` with no coroutines."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import signal as _signal_mod
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from types import FrameType, TracebackType
from typing import Any, Final, Literal, Never, Protocol, Self, cast, final, overload
from zoneinfo import ZoneInfo

import horsies._core as _core
from horsies._app import (
    _DEFAULT_TELEMETRY,
    _MAX_NOTICE_HANDLERS,
    AppDatabase,
    AsgiApp,
    CheckPassed,
    Database,
    DeferredCall,
    InvalidConfig,
    LiveCheckProblems,
    ReplayReport,
    RerunRefusal,
    RunFilter,
    ScheduleCreated,
    Scheduler,
    SendItem,
    StartItem,
    TaskWaitResult,
    Telemetry,
    ValueCodec,
    Worker,
    WorkerStopped,
    WorkflowWaitResult,
    _BatchApplyRefusal,
    _CallerTransactionRefusal,
    _FeedRefusal,
    _KeyedSendApplyRefusal,
    _KeyedStartApplyRefusal,
    _KeyedTaskRerunRepeatRefusal,
    _KeyedWorkflowRerunRepeatRefusal,
    _ScheduleRefusal,
    _SignalApplyRefusal,
    _SignalOrStartApplyRefusal,
    _StartApplyRefusal,
    _StepReadRefusal,
    _TaskRerunApplyRefusal,
    _TaskRerunRepeatRefusal,
    _TxBatchRefusal,
    _UnkeyedSendApplyRefusal,
    _UnkeyedTaskRerunApplyRefusal,
    _UnkeyedWorkflowRerunApplyRefusal,
    _WorkflowRerunApplyRefusal,
    _WorkflowRerunRepeatRefusal,
    decode_serve_outcome,
)
from horsies._catalog import wire_ops as wo
from horsies._context import (
    CommandResult,
    KeyedSendResult,
    KeyedStartResult,
    ReadRefusal,
    RecordedRefusal,
    SendResult,
    SignaledOrStarted,
    SignalResult,
    StartResult,
    UnblockRefusal,
    VersionMoveRefusal,
    _SignalOrStartResult,
)
from horsies._definitions import (
    DatabaseStepTask,
    Deadline,
    Definitions,
    Once,
    PublishedValue,
    Queue,
    Retention,
    SchedulePattern,
    Signal,
    Task,
    Workflow,
)
from horsies._results import (
    ApplyRefused,
    BatchItemRefused,
    BatchItemRunLimitFull,
    CancelRefusedTaskRunning,
    CommandNotAllowedInState,
    DeployError,
    FeedGap,
    FeedPositionAheadOfReader,
    FeedReaderNotRegistered,
    FireTimeTakenByAnotherRun,
    GraphNotBuiltYet,
    GraphRunRefusesEndRequest,
    HorsiesDefect,
    IdRangeClosed,
    InvalidCall,
    Ok,
    OutcomeUnknowable,
    OutcomeUnknown,
    RepeatRefusedFirstCallNotCommitted,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RunDroppedByRetention,
    RunLimitFull,
    ScheduleNameTaken,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    StepNotInGraph,
    StepNotRecordedYet,
    TaskRunIsStepOfWorkflowRun,
    TokenOfAnotherRun,
    TransientError,
    ValueErased,
    WorkerAlreadyDeclaredDead,
    WorkerNotFound,
)
from horsies._runs import (
    AttemptFacts,
    BatchSent,
    CallNotCommitted,
    CallNotCommittedYet,
    CallNotYetApplied,
    CancelScope,
    ChangeToken,
    ChildStepReleased,
    CommandApplied,
    CreatedByNoRun,
    EndHooksStarted,
    EndJoinNotMet,
    EndRequestRecorded,
    FeedEmpty,
    FeedEvent,
    FeedPosition,
    FeedReaderRegistered,
    FeedReaderRemoved,
    FeedStart,
    FeedWindow,
    Fire,
    FiredRun,
    HealthReport,
    KeyedRun,
    LimitPlace,
    MaxOpenChanged,
    NoKeyRow,
    NotPublishedYet,
    OutputDone,
    OutputPosition,
    OutputRead,
    Page,
    PageCursor,
    QuarantineId,
    QueueState,
    RegisteredWorkflow,
    Repaired,
    ReplyNotComing,
    RunLimitState,
    RunningSteps,
    RunPage,
    ScheduleState,
    Seen,
    Sent,
    SignalAwaitingReply,
    SignalSent,
    Started,
    StepFacts,
    StepState,
    SubjectNotEnded,
    TaskRunId,
    TaskRunRef,
    TaskRunState,
    TaskRunStateCode,
    VersionMoveRecorded,
    WaitTimedOut,
    WorkerId,
    WorkflowRunEvent,
    WorkflowRunId,
    WorkflowRunRef,
    WorkflowRunState,
    WorkflowRunStateCode,
)
from horsies.core.caller_tx import BlockingStepConnection, make_blocking_driver_runner
from horsies.core.compile import compile_client_inputs, decode_invalid_config
from horsies.core.events_conv import decode_feed_event_raw
from horsies.core.telemetry import ProducerMetrics
from horsies.core.web import AsgiWebUi
from horsies.core.wire_reads import (
    build_end_hooks_call,
    build_input_call,
    build_list_limit_runs_call,
    build_list_runs_call,
    build_published_call,
    build_register_feed_call,
    build_schedule_create_or_change_call,
    build_state_call,
    build_step_call,
    build_wait_call,
    build_wait_change_call,
    build_wait_output_call,
    build_wait_published_call,
    build_wait_signal_reply_call,
    decode_attempts_reply,
    decode_check_live_reply,
    decode_command_applied_reply,
    decode_create_schedule_reply,
    decode_database_time_reply,
    decode_end_hooks_reply,
    decode_feed_position_reply,
    decode_fire_schedule_reply,
    decode_health_reply,
    decode_history_reply,
    decode_input_reply,
    decode_limit_state_reply,
    decode_list_limit_runs_reply,
    decode_list_runs_reply,
    decode_move_to_version_reply,
    decode_published_reply,
    decode_queue_state_reply,
    decode_read_feed_reply,
    decode_register_feed_reply,
    decode_registered_workflow_reply,
    decode_replay_test_reply,
    decode_request_end_reply,
    decode_schedule_fires_reply,
    decode_schedule_state_reply,
    decode_set_max_open_reply,
    decode_state_reply,
    decode_step_reply,
    decode_steps_reply,
    decode_unregister_feed_reply,
    decode_wait_change_reply,
    decode_wait_output_reply,
    decode_wait_published_reply,
    decode_wait_reply_run,
    decode_wait_signal_reply,
)
from horsies.core.wire_sends import (
    build_rerun_call,
    build_rerun_in_caller_call,
    build_run_for_key_call,
    build_send_batch_call,
    build_send_batch_in_caller_call,
    build_send_in_caller_call,
    build_send_task_call,
    build_signal_call,
    build_signal_in_caller_call,
    build_signal_or_start_call,
    build_signal_or_start_in_caller_call,
    build_start_batch_call,
    build_start_batch_in_caller_call,
    build_start_in_caller_call,
    build_start_workflow_call,
    decode_call_answer_reply,
    decode_repeat_reply,
    decode_rerun_in_caller_reply,
    decode_rerun_reply,
    decode_run_for_key_reply,
    decode_send_batch_in_caller_reply,
    decode_send_batch_reply,
    decode_send_in_caller_reply,
    decode_send_task_reply,
    decode_signal_in_caller_reply,
    decode_signal_or_start_in_caller_reply,
    decode_signal_or_start_reply,
    decode_signal_reply,
    decode_start_batch_in_caller_reply,
    decode_start_batch_reply,
    decode_start_in_caller_reply,
    decode_start_workflow_reply,
)


def _has_running_loop() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


class DbConnection(Protocol):
    """A blocking driver connection in an open transaction."""

    def execute(self, query: str, *params: object) -> object: ...


@final
class CallerTransaction[C: DbConnection = DbConnection]:
    """Blocking form of `AsyncCallerTransaction`."""

    __slots__ = ('_core', '_conn', '_runner', '_database')
    _core: _core.CoreClient | None
    _conn: C
    _runner: Callable[[dict[str, object]], dict[str, object]]
    _database: str | None

    def __init__(self, core_client: _core.CoreClient | None, connection: C, *, database: str | None = None) -> None:
        self._core = core_client
        self._conn = connection
        self._runner = make_blocking_driver_runner(connection)
        self._database = database

    @staticmethod
    def _for_database_step(conn: BlockingStepConnection) -> CallerTransaction[Any]:
        return CallerTransaction(None, conn, database=None)

    def _require_core(self) -> _core.CoreClient:
        if self._core is None:
            raise HorsiesDefect(
                'DatabaseStepTask.tx',
                'caller transaction horsies writes inside a DatabaseStepTask require core step wire support',
            )
        return self._core

    @property
    def connection(self) -> C:
        return self._conn

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        _ = (kind, error, trace)

    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | _CallerTransactionRefusal: ...
    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _KeyedSendApplyRefusal]] | _CallerTransactionRefusal: ...
    def send(
        self,
        task: Task[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Any:
        built = build_send_in_caller_call(
            self._database,
            task,
            input,
            key=key,
            deadline=deadline,
            delay=delay,
            priority=priority,
            retention=retention,
            queue=queue,
        )
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._require_core().run_caller_wire_blocking(
            built[0], built[1], self._runner, _has_running_loop()
        )
        return decode_send_in_caller_reply(answered, meta, values, task)

    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _StartApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _KeyedStartApplyRefusal]] | _CallerTransactionRefusal: ...
    def start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Any:
        built = build_start_in_caller_call(
            self._database,
            workflow,
            input,
            key=key,
            deadline=deadline,
            delay=delay,
            priority=priority,
            retention=retention,
        )
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._require_core().run_caller_wire_blocking(
            built[0], built[1], self._runner, _has_running_loop()
        )
        return decode_start_in_caller_reply(answered, meta, values, workflow)

    @overload
    def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalSent, _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalAwaitingReply[R], _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_in_caller_call(
            self._database, run, payload, match_key=match_key, dedup_key=dedup_key
        )
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._require_core().run_caller_wire_blocking(
            built[0], built[1], self._runner, _has_running_loop()
        )
        return decode_signal_in_caller_reply(answered, meta, values, run, payload)

    @overload
    def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[Never],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalSent], _SignalOrStartApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]], _SignalOrStartApplyRefusal]] | _CallerTransactionRefusal: ...
    def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_or_start_in_caller_call(
            self._database, workflow, input, payload, key=key, match_key=match_key, dedup_key=dedup_key
        )
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._require_core().run_caller_wire_blocking(
            built[0], built[1], self._runner, _has_running_loop()
        )
        return decode_signal_or_start_in_caller_reply(answered, meta, values, workflow, payload)

    @overload
    def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RecordedRefusal | _CallerTransactionRefusal: ...
    @overload
    def rerun[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RerunSourceIsChild | RecordedRefusal | _CallerTransactionRefusal: ...
    def rerun(self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str) -> Any:
        meta, values = build_rerun_in_caller_call(self._database, source, reason=reason, key=None)
        answered, ans_meta, ans_values = self._require_core().run_caller_wire_blocking(
            meta, values, self._runner, _has_running_loop()
        )
        return decode_rerun_in_caller_reply(answered, ans_meta, ans_values, source)

    @overload
    def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _TaskRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def rerun_keyed[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _WorkflowRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    def rerun_keyed(
        self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str, key: Once
    ) -> Any:
        meta, values = build_rerun_in_caller_call(self._database, source, reason=reason, key=key)
        answered, ans_meta, ans_values = self._require_core().run_caller_wire_blocking(
            meta, values, self._runner, _has_running_loop()
        )
        return decode_rerun_in_caller_reply(answered, ans_meta, ans_values, source)

    def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> Ok[BatchSent[Sent[TaskRunRef[In, T, E]]]] | Ok[DeferredCall[BatchSent[Sent[TaskRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        built = build_send_batch_in_caller_call(self._database, task, items)
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._require_core().run_caller_wire_blocking(
            built[0], built[1], self._runner, _has_running_loop()
        )
        return decode_send_batch_in_caller_reply(answered, meta, values, task)

    def start_batch[In, T, E](
        self, workflow: Workflow[In, T, E], items: Sequence[StartItem[In]]
    ) -> Ok[DeferredCall[BatchSent[Started[WorkflowRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        built = build_start_batch_in_caller_call(self._database, workflow, items)
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._require_core().run_caller_wire_blocking(
            built[0], built[1], self._runner, _has_running_loop()
        )
        return decode_start_batch_in_caller_reply(answered, meta, values, workflow)


@final
class OutboxTransaction[C: DbConnection = DbConnection]:
    """Blocking form of `AsyncOutboxTransaction`."""

    __slots__ = ('_inner',)
    _inner: CallerTransaction[C]

    def __init__(self, core_client: _core.CoreClient, connection: C, *, database: str) -> None:
        self._inner = CallerTransaction(core_client, connection, database=database)

    @property
    def connection(self) -> C:
        return self._inner.connection

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        _ = (kind, error, trace)

    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _UnkeyedSendApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _KeyedSendApplyRefusal]] | _CallerTransactionRefusal: ...
    def send(
        self,
        task: Task[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Any:
        return self._inner.send(
            task, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention, queue=queue
        )

    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _StartApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _KeyedStartApplyRefusal]] | _CallerTransactionRefusal: ...
    def start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Any:
        return self._inner.start(
            workflow, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention
        )

    @overload
    def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalSent, _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalAwaitingReply[R], _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        return self._inner.signal(run, payload, match_key=match_key, dedup_key=dedup_key)

    @overload
    def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[Never],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalSent], _SignalOrStartApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]], _SignalOrStartApplyRefusal]] | _CallerTransactionRefusal: ...
    def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        return self._inner.signal_or_start(
            workflow, input, payload, key=key, match_key=match_key, dedup_key=dedup_key
        )

    @overload
    def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _UnkeyedTaskRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def rerun[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _UnkeyedWorkflowRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    def rerun(self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str) -> Any:
        return self._inner.rerun(source, reason=reason)

    @overload
    def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _TaskRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    def rerun_keyed[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _WorkflowRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    def rerun_keyed(
        self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str, key: Once
    ) -> Any:
        return self._inner.rerun_keyed(source, reason=reason, key=key)

    def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> Ok[DeferredCall[BatchSent[Sent[TaskRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        return cast('Any', self._inner.send_batch(task, items))

    def start_batch[In, T, E](
        self, workflow: Workflow[In, T, E], items: Sequence[StartItem[In]]
    ) -> Ok[DeferredCall[BatchSent[Started[WorkflowRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        return self._inner.start_batch(workflow, items)


@final
class Schedules:
    """Blocking form of `AsyncSchedules`."""

    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    @overload
    def create[In, T, E](
        self,
        name: str,
        target: Task[In, T, E],
        input: In,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        reason: str,
        retention: Retention | None = None,
        priority: int | None = None,
        deadline_after: timedelta | None = None,
    ) -> Ok[ScheduleCreated] | ScheduleNameTaken | OutcomeUnknown[ScheduleCreated, ScheduleNameTaken] | InvalidCall | DeployError | TransientError: ...
    @overload
    def create[In, T, E](
        self,
        name: str,
        target: Workflow[In, T, E],
        input: In,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        reason: str,
        retention: Retention | None = None,
    ) -> Ok[ScheduleCreated] | ScheduleNameTaken | OutcomeUnknown[ScheduleCreated, ScheduleNameTaken] | InvalidCall | DeployError | TransientError: ...
    def create(
        self,
        name: str,
        target: Task[Any, Any, Any] | Workflow[Any, Any, Any],
        input: Any,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        reason: str,
        retention: Retention | None = None,
        priority: int | None = None,
        deadline_after: timedelta | None = None,
    ) -> Any:
        built = build_schedule_create_or_change_call(
            is_change=False,
            name=name,
            target=target,
            input_val=input,
            pattern=pattern,
            timezone_val=timezone,
            catch_up=catch_up,
            reason=reason,
            retention=retention,
            priority=priority,
            deadline_after=deadline_after,
        )
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        return decode_create_schedule_reply(answered, meta, values)

    @overload
    def change[In, T, E](
        self,
        name: str,
        target: Task[In, T, E],
        input: In,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        reason: str,
        retention: Retention | None = None,
        priority: int | None = None,
        deadline_after: timedelta | None = None,
    ) -> Ok[CommandApplied] | ScheduleOwnedByCode | OutcomeUnknown[CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved] | _ScheduleRefusal: ...
    @overload
    def change[In, T, E](
        self,
        name: str,
        target: Workflow[In, T, E],
        input: In,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        reason: str,
        retention: Retention | None = None,
    ) -> Ok[CommandApplied] | ScheduleOwnedByCode | OutcomeUnknown[CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved] | _ScheduleRefusal: ...
    def change(
        self,
        name: str,
        target: Task[Any, Any, Any] | Workflow[Any, Any, Any],
        input: Any,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        reason: str,
        retention: Retention | None = None,
        priority: int | None = None,
        deadline_after: timedelta | None = None,
    ) -> Any:
        built = build_schedule_create_or_change_call(
            is_change=True,
            name=name,
            target=target,
            input_val=input,
            pattern=pattern,
            timezone_val=timezone,
            catch_up=catch_up,
            reason=reason,
            retention=retention,
            priority=priority,
            deadline_after=deadline_after,
        )
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        return decode_command_applied_reply(answered, meta, values, wo.decode_change_schedule_answer)

    def remove(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | ScheduleOwnedByCode | OutcomeUnknown[CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_remove_schedule(wo.RemoveScheduleReq(name=name, reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_remove_schedule_answer)

    def pause(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_pause_schedule(wo.PauseScheduleReq(name=name, reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_schedule_answer)

    def resume(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_resume_schedule(wo.ResumeScheduleReq(name=name, reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_schedule_answer)

    def fire(
        self, name: str, *, fire_time: datetime, reason: str
    ) -> Ok[FiredRun] | FireTimeTakenByAnotherRun | IdRangeClosed | RunLimitFull | OutcomeUnknown[FiredRun, FireTimeTakenByAnotherRun | IdRangeClosed | RunLimitFull | ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_fire_schedule(wo.FireScheduleReq(name=name, fire_time=fire_time, reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_fire_schedule_reply(answered, ans_meta, ans_values)

    def state(self, name: str) -> Ok[ScheduleState] | _ScheduleRefusal:
        meta, values = wo.encode_read_schedule_state(wo.ReadScheduleStateReq(name=name))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_schedule_state_reply(answered, ans_meta, ans_values)

    def fires(
        self,
        name: str,
        *,
        page_size: int,
        after: PageCursor | None = None,
        from_at: datetime | None = None,
        to_at: datetime | None = None,
    ) -> Ok[Page[Fire]] | _ScheduleRefusal:
        meta, values = wo.encode_list_schedule_fires(
            wo.ListScheduleFiresReq(
                name=name,
                page_size=page_size,
                after=None if after is None else after.to_text(),
                from_at=from_at,
                to_at=to_at,
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_schedule_fires_reply(answered, ans_meta, ans_values)


@final
class Queues:
    """Blocking form of `AsyncQueues`."""

    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    def state(self, name: str) -> Ok[QueueState] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_read_queue_state(wo.ReadQueueStateReq(name=name))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_queue_state_reply(answered, ans_meta, ans_values)

    def pause(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, Never] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_pause_queue(wo.PauseQueueReq(name=name, reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_queue_answer)

    def resume(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, Never] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_resume_queue(wo.ResumeQueueReq(name=name, reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_queue_answer)


@final
class Limits:
    """Blocking form of `AsyncLimits`."""

    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    def set_max_open(
        self, name: str, *, max_open: int, reason: str
    ) -> Ok[MaxOpenChanged] | OutcomeUnknown[MaxOpenChanged, Never] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_set_max_open(wo.SetMaxOpenReq(name=name, max_open=max_open, reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_set_max_open_reply(answered, ans_meta, ans_values)

    def state(self, name: str) -> Ok[RunLimitState] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_read_limit_state(wo.ReadLimitStateReq(name=name))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_limit_state_reply(answered, ans_meta, ans_values)

    def list_runs(
        self,
        name: str,
        *,
        role: Literal[LimitPlace.HOLDS_PLACE, LimitPlace.WAITS_FOR_PLACE] | None = None,
        key: str | int | TaskRunId | WorkflowRunId | CreatedByNoRun | None = None,
        page_size: int,
        after: PageCursor | None = None,
    ) -> Ok[RunPage] | InvalidCall | DeployError | TransientError:
        meta, values = build_list_limit_runs_call(name, role=role, key=key, page_size=page_size, after=after)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_list_limit_runs_reply(answered, ans_meta, ans_values)


@final
class Feed:
    """Blocking form of `AsyncFeed`."""

    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    def register(
        self, name: str, *, start: FeedStart | FeedPosition, max_lag: timedelta
    ) -> Ok[FeedReaderRegistered] | _FeedRefusal:
        meta, values = build_register_feed_call(name, start=start, max_lag=max_lag)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_register_feed_reply(answered, ans_meta, ans_values)

    def unregister(self, name: str) -> Ok[FeedReaderRemoved] | _FeedRefusal:
        meta, values = wo.encode_unregister_feed_reader(wo.UnregisterFeedReaderReq(name=name))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_unregister_feed_reply(answered, ans_meta, ans_values)

    def read(
        self, name: str, *, after: FeedPosition, max_wait: timedelta
    ) -> Ok[FeedWindow] | FeedEmpty | FeedGap | FeedReaderNotRegistered | FeedPositionAheadOfReader | _FeedRefusal:
        meta, values = wo.encode_read_feed(wo.ReadFeedReq(name=name, after=after.to_text(), max_wait=max_wait))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_read_feed_reply(answered, ans_meta, ans_values)

    def current_position(self) -> Ok[FeedPosition] | DeployError | TransientError:
        meta, values = wo.encode_read_feed_position(wo.ReadFeedPositionReq())
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_feed_position_reply(answered, ans_meta, ans_values)


@final
class Ops:
    """Blocking form of `AsyncOps`."""

    __slots__ = ('_core', '_worker', '_notice_handlers')
    _core: _core.CoreClient
    _worker: Worker | None
    _notice_handlers: list[tuple[str, Callable[[object], None]]]

    def __init__(
        self,
        core_client: _core.CoreClient,
        worker: Worker | None,
        notice_handlers: list[tuple[str, Callable[[object], None]]],
    ) -> None:
        self._core = core_client
        self._worker = worker
        self._notice_handlers = notice_handlers

    def list_runs(
        self, filter: RunFilter, *, page_size: int, after: PageCursor | None = None
    ) -> Ok[RunPage] | InvalidCall | DeployError | TransientError:
        meta, values = build_list_runs_call(filter, page_size=page_size, after=after)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_list_runs_reply(answered, ans_meta, ans_values)

    def health(self) -> Ok[HealthReport] | DeployError | TransientError:
        meta, values = wo.encode_read_health(wo.ReadHealthReq())
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_health_reply(answered, ans_meta, ans_values)

    def drain_worker(
        self, worker: WorkerId, *, reason: str
    ) -> Ok[CommandApplied] | WorkerNotFound | WorkerAlreadyDeclaredDead | OutcomeUnknown[CommandApplied, WorkerNotFound | WorkerAlreadyDeclaredDead] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_drain_worker(wo.DrainWorkerReq(worker=worker.to_text(), reason=reason))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_drain_worker_answer)

    def registered_workflow(
        self, name: str, *, version: int | None = None
    ) -> Ok[RegisteredWorkflow] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_read_registered_workflow(wo.ReadRegisteredWorkflowReq(name=name, version=version))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_registered_workflow_reply(answered, ans_meta, ans_values)

    def database_time(self) -> Ok[datetime] | DeployError | TransientError:
        meta, values = wo.encode_read_database_time(wo.ReadDatabaseTimeReq())
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_database_time_reply(answered, ans_meta, ans_values)

    def check_live(self) -> Ok[CheckPassed] | LiveCheckProblems | DeployError | TransientError:
        meta, values = wo.encode_check_live(wo.CheckLiveReq())
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_check_live_reply(answered, ans_meta, ans_values)

    def replay_test(self, *, max_runs: int) -> Ok[ReplayReport] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_replay_test(wo.ReplayTestReq(max_runs=max_runs))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_replay_test_reply(answered, ans_meta, ans_values)

    def on_notice(self, handler: Callable[[FeedEvent], None]) -> None:
        if self._worker is None:
            raise HorsiesDefect('ops.on_notice', 'on_notice requires a Worker configuration')
        if len(self._notice_handlers) >= _MAX_NOTICE_HANDLERS:
            raise HorsiesDefect('ops.on_notice', f'at most {_MAX_NOTICE_HANDLERS} notice handlers allowed')
        idx = len(self._notice_handlers) + 1
        name = f'py_notice_{idx}'

        def _wrapped(raw: object) -> None:
            handler(decode_feed_event_raw(raw))

        self._core.register_notice_handler(name, _wrapped)
        self._notice_handlers.append((name, _wrapped))

    def web_ui(self, *, allow_commands: bool) -> AsgiApp:
        return AsgiWebUi(self._core, allow_commands=allow_commands)


@final
class Horsies:
    """Blocking form of `AsyncHorsies`."""

    __slots__ = (
        '_core',
        '_definitions',
        '_database',
        '_worker',
        '_value_codec',
        '_notice_handlers',
        '_metrics',
        '_schedules',
        '_queues',
        '_limits',
        '_feed',
        '_ops',
    )
    _core: _core.CoreClient
    _definitions: Definitions
    _database: Database
    _worker: Worker | None
    _value_codec: ValueCodec | None
    _notice_handlers: list[tuple[str, Callable[[object], None]]]
    _metrics: ProducerMetrics
    _schedules: Schedules
    _queues: Queues
    _limits: Limits
    _feed: Feed
    _ops: Ops

    def __init__(
        self,
        core_client: _core.CoreClient,
        definitions: Definitions,
        database: Database,
        worker: Worker | None,
        value_codec: ValueCodec | None,
    ) -> None:
        self._core = core_client
        self._definitions = definitions
        self._database = database
        self._worker = worker
        self._value_codec = value_codec
        self._notice_handlers = []
        self._metrics = ProducerMetrics()
        self._schedules = Schedules(core_client)
        self._queues = Queues(core_client)
        self._limits = Limits(core_client)
        self._feed = Feed(core_client)
        self._ops = Ops(core_client, worker, self._notice_handlers)

    @staticmethod
    def create(
        definitions: Definitions,
        *,
        database: Database,
        worker: Worker | None = None,
        scheduler: Scheduler | None = None,
        app_databases: tuple[AppDatabase, ...] = (),
        telemetry: Telemetry = _DEFAULT_TELEMETRY,
        value_codec: ValueCodec | None = None,
        refuse_sends_and_starts: bool = False,
    ) -> Ok[Horsies] | InvalidConfig:
        inputs = compile_client_inputs(
            definitions,
            database=database,
            worker=worker,
            scheduler=scheduler,
            app_databases=app_databases,
            telemetry=telemetry,
            value_codec=value_codec,
            refuse_sends_and_starts=refuse_sends_and_starts,
        )
        core_client, err_dict = _core.CoreClient.create(inputs)
        if core_client is None:
            problems: object = err_dict.get('problems', []) if err_dict is not None else []
            return decode_invalid_config(problems)
        return Ok(Horsies(core_client, definitions, database, worker, value_codec))

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        _ = (kind, error, trace)
        self._core.close_blocking(_has_running_loop())

    @property
    def schedules(self) -> Schedules:
        return self._schedules

    @property
    def queues(self) -> Queues:
        return self._queues

    @property
    def limits(self) -> Limits:
        return self._limits

    @property
    def feed(self) -> Feed:
        return self._feed

    @property
    def ops(self) -> Ops:
        return self._ops

    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> SendResult[TaskRunRef[In, T, E]]: ...
    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> KeyedSendResult[TaskRunRef[In, T, E]]: ...
    def send(
        self,
        task: Task[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Any:
        t0 = self._metrics.start_timer()
        q_name = queue.name if queue is not None else task._execution.queue.name
        built = build_send_task_call(
            task, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention, queue=queue
        )
        if isinstance(built, InvalidCall):
            self._metrics.record_task_send(task.name, q_name, built, t0)
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        out = decode_send_task_reply(answered, meta, values, task)
        self._metrics.record_task_send(task.name, q_name, out, t0)
        return out

    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> StartResult[WorkflowRunRef[In, T, E]]: ...
    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> KeyedStartResult[WorkflowRunRef[In, T, E]]: ...
    def start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Any:
        t0 = self._metrics.start_timer()
        built = build_start_workflow_call(
            workflow, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention
        )
        if isinstance(built, InvalidCall):
            self._metrics.record_workflow_start(workflow.name, built, t0)
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        out = decode_start_workflow_reply(answered, meta, values, workflow)
        self._metrics.record_workflow_start(workflow.name, out, t0)
        return out

    def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> (
        Ok[BatchSent[Sent[TaskRunRef[In, T, E]]]]
        | BatchItemRefused
        | BatchItemRunLimitFull
        | OutcomeUnknown[BatchSent[Sent[TaskRunRef[In, T, E]]], BatchItemRefused | BatchItemRunLimitFull]
        | InvalidCall
        | DeployError
        | TransientError
    ):
        built = build_send_batch_call(task, items)
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        return decode_send_batch_reply(answered, meta, values, task)

    def start_batch[In, T, E](
        self, workflow: Workflow[In, T, E], items: Sequence[StartItem[In]]
    ) -> (
        Ok[BatchSent[Started[WorkflowRunRef[In, T, E]]]]
        | BatchItemRefused
        | BatchItemRunLimitFull
        | OutcomeUnknown[BatchSent[Started[WorkflowRunRef[In, T, E]]], BatchItemRefused | BatchItemRunLimitFull]
        | InvalidCall
        | DeployError
        | TransientError
    ):
        built = build_start_batch_call(workflow, items)
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        return decode_start_batch_reply(answered, meta, values, workflow)

    @overload
    def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalSent]: ...
    @overload
    def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalAwaitingReply[R]]: ...
    def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_call(run, payload, match_key=match_key, dedup_key=dedup_key)
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        return decode_signal_reply(answered, meta, values, run, payload)

    @overload
    def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[Never],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> _SignalOrStartResult[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalSent]]: ...
    @overload
    def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> _SignalOrStartResult[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]]]: ...
    def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_or_start_call(
            workflow, input, payload, key=key, match_key=match_key, dedup_key=dedup_key
        )
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = self._core.run_wire_blocking(built[0], built[1], _has_running_loop())
        return decode_signal_or_start_reply(answered, meta, values, workflow, payload)

    @overload
    def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | _TaskRerunRepeatRefusal | OutcomeUnknown[Sent[TaskRunRef[In, T, E]], _TaskRerunRepeatRefusal] | InvalidCall | DeployError | TransientError: ...
    @overload
    def rerun[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | _WorkflowRerunRepeatRefusal | OutcomeUnknown[Started[WorkflowRunRef[In, T, E]], _WorkflowRerunRepeatRefusal] | InvalidCall | DeployError | TransientError: ...
    def rerun(self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str) -> Any:
        meta, values = build_rerun_call(source, reason=reason, key=None)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_rerun_reply(answered, ans_meta, ans_values, source)

    @overload
    def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | RerunRefusal | OutcomeUnknown[Sent[TaskRunRef[In, T, E]], _KeyedTaskRerunRepeatRefusal]: ...
    @overload
    def rerun_keyed[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | RerunRefusal | RerunSourceIsChild | OutcomeUnknown[Started[WorkflowRunRef[In, T, E]], _KeyedWorkflowRerunRepeatRefusal]: ...
    def rerun_keyed(
        self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str, key: Once
    ) -> Any:
        meta, values = build_rerun_call(source, reason=reason, key=key)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_rerun_reply(answered, ans_meta, ans_values, source)

    def repeat[S, R](
        self, lost: OutcomeUnknown[S, R]
    ) -> (
        Ok[Repaired[S]]
        | R
        | RepeatRefusedFirstCallNotCommitted
        | OutcomeUnknowable
        | OutcomeUnknown[S, R]
        | DeployError
        | TransientError
    ):
        meta, values = wo.encode_repeat(wo.RepeatReq(lost=lost.to_text().encode('utf-8')))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_repeat_reply(answered, ans_meta, ans_values, lost)

    @overload
    def run_for_key[In, T, E](
        self, definition: Task[In, T, E], key: str
    ) -> Ok[KeyedRun[TaskRunRef[In, T, E]]] | NoKeyRow | InvalidCall | DeployError | TransientError: ...
    @overload
    def run_for_key[In, T, E](
        self, definition: Workflow[In, T, E], key: str
    ) -> Ok[KeyedRun[WorkflowRunRef[In, T, E]]] | NoKeyRow | InvalidCall | DeployError | TransientError: ...
    def run_for_key(self, definition: Task[Any, Any, Any] | Workflow[Any, Any, Any], key: str) -> Any:
        meta, values = build_run_for_key_call(definition, key)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_run_for_key_reply(answered, ans_meta, ans_values, definition)

    @overload
    def transaction[C: DbConnection](self, connection: C, *, database: None = None) -> CallerTransaction[C]: ...
    @overload
    def transaction[C: DbConnection](self, connection: C, *, database: str) -> OutboxTransaction[C]: ...
    def transaction(self, connection: Any, *, database: str | None = None) -> Any:
        if database is None:
            return CallerTransaction(self._core, connection, database=None)
        return OutboxTransaction(self._core, connection, database=database)

    def call_answer[S, R](
        self, call: DeferredCall[S, R]
    ) -> (
        Ok[S]
        | R
        | CallNotCommittedYet
        | CallNotYetApplied
        | CallNotCommitted
        | ApplyRefused
        | OutcomeUnknowable
        | InvalidCall
        | DeployError
        | TransientError
    ):
        meta, values = wo.encode_call_answer(wo.CallAnswerReq(call=call.to_text()))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_call_answer_reply(answered, ans_meta, ans_values, call)

    @overload
    def wait[In, T, E](self, run: TaskRunRef[In, T, E], *, max_wait: timedelta) -> TaskWaitResult[T, E]: ...
    @overload
    def wait[In, T, E](self, run: WorkflowRunRef[In, T, E], *, max_wait: timedelta) -> WorkflowWaitResult[T, E]: ...
    def wait(self, run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, max_wait: timedelta) -> Any:
        meta, values = build_wait_call(run, max_wait)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_wait_reply_run(answered, ans_meta, ans_values, run)

    @overload
    def wait_change(
        self, run: WorkflowRunRef[object, object, object], *, after: None = None, max_wait: timedelta
    ) -> Ok[Seen[WorkflowRunState]] | WaitTimedOut[WorkflowRunStateCode] | ReadRefusal: ...
    @overload
    def wait_change(
        self, run: WorkflowRunRef[object, object, object], *, after: ChangeToken, max_wait: timedelta
    ) -> Ok[Seen[WorkflowRunState]] | WaitTimedOut[WorkflowRunStateCode] | TokenOfAnotherRun | ReadRefusal: ...
    def wait_change(
        self,
        run: WorkflowRunRef[object, object, object],
        *,
        after: ChangeToken | None = None,
        max_wait: timedelta,
    ) -> Any:
        meta, values = build_wait_change_call(run, after=after, max_wait=max_wait)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_wait_change_reply(answered, ans_meta, ans_values, after is not None)

    @overload
    def wait_published[V](
        self,
        run: TaskRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: None = None,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[TaskRunStateCode] | ValueErased | ReadRefusal: ...
    @overload
    def wait_published[V](
        self,
        run: TaskRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: ChangeToken,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[TaskRunStateCode] | TokenOfAnotherRun | ValueErased | ReadRefusal: ...
    @overload
    def wait_published[V](
        self,
        run: WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: None = None,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[WorkflowRunStateCode] | ValueErased | ReadRefusal: ...
    @overload
    def wait_published[V](
        self,
        run: WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: ChangeToken,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[WorkflowRunStateCode] | TokenOfAnotherRun | ValueErased | ReadRefusal: ...
    def wait_published(
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[Any],
        *,
        after: ChangeToken | None = None,
        max_wait: timedelta,
    ) -> Any:
        meta, values = build_wait_published_call(run, published, after=after, max_wait=max_wait)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_wait_published_reply(answered, ans_meta, ans_values, run, published, after is not None)

    def wait_reply[R](
        self, sent: SignalAwaitingReply[R], *, max_wait: timedelta
    ) -> (
        Ok[R]
        | ReplyNotComing
        | WaitTimedOut[WorkflowRunStateCode]
        | RunDroppedByRetention
        | ValueErased
        | InvalidCall
        | DeployError
        | TransientError
    ):
        meta, values = build_wait_signal_reply_call(sent, max_wait)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_wait_signal_reply(answered, ans_meta, ans_values, sent)

    def wait_output(
        self, run: TaskRunRef[object, object, object], *, after: OutputPosition | None = None, max_wait: timedelta
    ) -> Ok[OutputRead] | OutputDone | WaitTimedOut[TaskRunStateCode] | ValueErased | ReadRefusal:
        meta, values = build_wait_output_call(run, after=after, max_wait=max_wait)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_wait_output_reply(answered, ans_meta, ans_values)

    @overload
    def state(self, run: TaskRunRef[object, object, object]) -> Ok[TaskRunState] | ReadRefusal: ...
    @overload
    def state(self, run: WorkflowRunRef[object, object, object]) -> Ok[WorkflowRunState] | ReadRefusal: ...
    def state(self, run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> Any:
        meta, values = build_state_call(run)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_state_reply(answered, ans_meta, ans_values, run)

    def input[In](
        self, run: TaskRunRef[In, object, object] | WorkflowRunRef[In, object, object]
    ) -> Ok[In] | ValueErased | ReadRefusal:
        meta, values = build_input_call(run)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_input_reply(answered, ans_meta, ans_values, run)

    def published[V](
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
    ) -> Ok[V] | NotPublishedYet | ValueErased | ReadRefusal:
        meta, values = build_published_call(run, published)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_published_reply(answered, ans_meta, ans_values, run, published)

    def attempts(self, run: TaskRunRef[object, object, object]) -> Ok[tuple[AttemptFacts, ...]] | ReadRefusal:
        meta, values = wo.encode_read_attempts(
            wo.ReadAttemptsReq(run=run.id._uuid, expected=run.task_name or None)
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_attempts_reply(answered, ans_meta, ans_values)

    def steps(
        self, run: WorkflowRunRef[object, object, object], *, page_size: int, after: PageCursor | None = None
    ) -> Ok[Page[StepFacts]] | GraphNotBuiltYet | ReadRefusal:
        meta, values = wo.encode_read_steps(
            wo.ReadStepsReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                page=wo.ReadStepsReqPage(size=page_size, after=None if after is None else after.to_text()),
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_steps_reply(answered, ans_meta, ans_values)

    @overload
    def step[In, T, E](
        self,
        run: WorkflowRunRef[object, object, object],
        step: str | int,
        definition: Task[In, T, E] | DatabaseStepTask[In, T, E],
    ) -> Ok[StepState[T, E]] | _StepReadRefusal: ...
    @overload
    def step[In, T, E](
        self,
        run: WorkflowRunRef[object, object, object],
        step: str | int,
        definition: Workflow[In, T, E],
    ) -> Ok[StepState[T, E, EndJoinNotMet | ChildStepReleased]] | _StepReadRefusal: ...
    def step(
        self,
        run: WorkflowRunRef[object, object, object],
        step: str | int,
        definition: Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any] | Workflow[Any, Any, Any],
    ) -> Any:
        meta, values = build_step_call(run, step, definition)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_step_reply(answered, ans_meta, ans_values, definition)

    @overload
    def end_hooks(
        self, run: WorkflowRunRef[object, object, object], *, step: None = None
    ) -> Ok[EndHooksStarted] | SubjectNotEnded | ReadRefusal: ...
    @overload
    def end_hooks(
        self, run: WorkflowRunRef[object, object, object], *, step: str | int
    ) -> Ok[EndHooksStarted] | SubjectNotEnded | StepNotRecordedYet | StepNotInGraph | GraphNotBuiltYet | ReadRefusal: ...
    def end_hooks(
        self, run: WorkflowRunRef[object, object, object], *, step: str | int | None = None
    ) -> Any:
        meta, values = build_end_hooks_call(run, step)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_end_hooks_reply(answered, ans_meta, ans_values, step is not None)

    def history(
        self, run: WorkflowRunRef[object, object, object], *, page_size: int, after: PageCursor | None = None
    ) -> Ok[Page[tuple[datetime, WorkflowRunEvent]]] | ReadRefusal:
        meta, values = wo.encode_read_history(
            wo.ReadHistoryReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                page=wo.ReadHistoryReqPage(size=page_size, after=None if after is None else after.to_text()),
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_history_reply(answered, ans_meta, ans_values)

    @overload
    def cancel(
        self, run: TaskRunRef[object, object, object], *, scope: CancelScope, reason: str
    ) -> CommandResult[CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun]: ...
    @overload
    def cancel(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState]: ...
    def cancel(
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        *,
        scope: CancelScope | None = None,
        running_steps: RunningSteps | None = None,
        reason: str,
    ) -> Any:
        if isinstance(run, TaskRunRef):
            sc: Literal['STOP_IF_RUNNING', 'ONLY_IF_NOT_RUNNING'] = (
                'ONLY_IF_NOT_RUNNING' if scope is CancelScope.ONLY_IF_NOT_RUNNING else 'STOP_IF_RUNNING'
            )
            meta, values = wo.encode_cancel_task_run(
                wo.CancelTaskRunReq(
                    run=run.id._uuid, expected=run.task_name or None, scope=sc, reason=reason
                )
            )
            answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
            return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_cancel_task_run_answer)
        rs: Literal['STOP_RUNNING_STEPS', 'LET_RUNNING_STEPS_FINISH'] = (
            'LET_RUNNING_STEPS_FINISH'
            if running_steps is RunningSteps.LET_RUNNING_STEPS_FINISH
            else 'STOP_RUNNING_STEPS'
        )
        meta, values = wo.encode_cancel_workflow_run(
            wo.CancelWorkflowRunReq(
                run=run.id._uuid, expected=run.workflow_name or None, running_steps=rs, reason=reason
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_cancel_workflow_run_answer)

    def pause(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = wo.encode_pause_workflow_run(
            wo.PauseWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_workflow_run_answer)

    def resume(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = wo.encode_resume_workflow_run(
            wo.ResumeWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_workflow_run_answer)

    def unblock(
        self, run: WorkflowRunRef[object, object, object], *, quarantine: QuarantineId, reason: str
    ) -> CommandResult[CommandApplied, UnblockRefusal]:
        meta, values = wo.encode_unblock_workflow_run(
            wo.UnblockWorkflowRunReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                quarantine=quarantine._event_seq,
                reason=reason,
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_unblock_workflow_run_answer)

    def fail(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState]:
        rs: Literal['STOP_RUNNING_STEPS', 'LET_RUNNING_STEPS_FINISH'] = (
            'LET_RUNNING_STEPS_FINISH'
            if running_steps is RunningSteps.LET_RUNNING_STEPS_FINISH
            else 'STOP_RUNNING_STEPS'
        )
        meta, values = wo.encode_fail_workflow_run(
            wo.FailWorkflowRunReq(
                run=run.id._uuid, expected=run.workflow_name or None, running_steps=rs, reason=reason
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_fail_workflow_run_answer)

    def request_end(
        self, run: WorkflowRunRef[object, object, object], *, window: timedelta, reason: str
    ) -> CommandResult[EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest]:
        meta, values = wo.encode_request_workflow_end(
            wo.RequestWorkflowEndReq(
                run=run.id._uuid, expected=run.workflow_name or None, window=window, reason=reason
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_request_end_reply(answered, ans_meta, ans_values)

    def move_to_version(
        self, run: WorkflowRunRef[object, object, object], *, version: int, reason: str
    ) -> CommandResult[VersionMoveRecorded, VersionMoveRefusal]:
        meta, values = wo.encode_move_workflow_to_version(
            wo.MoveWorkflowToVersionReq(
                run=run.id._uuid, expected=run.workflow_name or None, version=version, reason=reason
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values, _has_running_loop())
        return decode_move_to_version_reply(answered, ans_meta, ans_values)

    def serve(self) -> Ok[WorkerStopped] | InvalidCall | DeployError | TransientError:
        stop_signal = _core.CoreStopSignal()
        previous: list[tuple[int, Any]] = []

        def _on_stop(_signum: int, _frame: FrameType | None) -> None:
            stop_signal.trigger()

        for sig_name in ('SIGINT', 'SIGTERM'):
            sig = getattr(_signal_mod, sig_name, None)
            if sig is not None:
                try:
                    prev = _signal_mod.signal(sig, _on_stop)
                    previous.append((sig, prev))
                except (ValueError, OSError):
                    pass
        try:
            raw = self._core.serve_blocking(stop_signal, _has_running_loop())
        finally:
            for sig, prev in previous:
                try:
                    _signal_mod.signal(sig, prev)
                except (ValueError, OSError):
                    pass
        return decode_serve_outcome(raw)


_UNUSED_FINAL: Final[int] = 0
