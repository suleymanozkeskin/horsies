"""horsies public API, Python client: async app, configuration, caller transactions, checks, and sub-surfaces."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import signal as _signal_mod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from types import TracebackType
from typing import Any, Final, Literal, Never, Protocol, Self, cast, final, overload
from uuid import UUID
from zoneinfo import ZoneInfo

import horsies._core as _core
from horsies._catalog import defaults as _defaults
from horsies._catalog import wire_ops as wo
from horsies._catalog.catalog import CheckProblemCode as CheckProblemCode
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
    AnyTask,
    AnyWorkflow,
    Cap,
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
    CallerTransactionFailed,
    CallName,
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
    KeyConflict,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    KeyRunEnding,
    Ok,
    OutcomeUnknowable,
    OutcomeUnknown,
    OutcomeUnknownCallAgain,
    Refusal,
    RefusalCode,
    RefusalSubject,
    RepeatRefusedFirstCallNotCommitted,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunEndKind,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    ScheduleNameTaken,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding,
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
    Cancelled,
    CancelScope,
    ChangeToken,
    ChildStepReleased,
    CommandApplied,
    CreatedByNoRun,
    DeadlinePassed,
    EncodedValue,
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
    QuarantineReason,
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
    SystemFailure,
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
from horsies.core.caller_tx import AsyncStepConnection, make_async_driver_runner
from horsies.core.compile import (
    compile_check_inputs,
    compile_client_inputs,
    decode_config_problems,
    decode_invalid_config,
)
from horsies.core.events_conv import decode_feed_event_raw
from horsies.core.refusals import decode_refusal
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

type TaskWaitResult[T, E] = (
    Ok[T] | E | SystemFailure | Cancelled | DeadlinePassed | WaitTimedOut[TaskRunStateCode] | ValueErased | ReadRefusal
)
type WorkflowWaitResult[T, E] = (
    Ok[T]
    | E
    | SystemFailure
    | Cancelled
    | DeadlinePassed
    | EndJoinNotMet
    | WaitTimedOut[WorkflowRunStateCode]
    | ValueErased
    | ReadRefusal
)
type RerunRefusal = RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | KeyConflict | RunLimitFull | ReadRefusal
type _TaskRerunRepeatRefusal = (
    RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | RerunRefusedSourceCompleted
    | RerunRefusedSourceNotEnded
    | RunLimitFull
)
type _KeyedTaskRerunRepeatRefusal = _TaskRerunRepeatRefusal | KeyConflict
type _WorkflowRerunRepeatRefusal = _TaskRerunRepeatRefusal | RerunSourceIsChild
type _KeyedWorkflowRerunRepeatRefusal = _WorkflowRerunRepeatRefusal | KeyConflict
type _StepReadRefusal = StepNotInGraph | StepNotRecordedYet | GraphNotBuiltYet | ValueErased | ReadRefusal

_MAX_NOTICE_HANDLERS: Final[int] = 32


# --- Configuration


@final
class Database:
    """The horsies PostgreSQL database (never logged)."""

    __slots__ = (
        '_url',
        '_pool_size',
        '_acquire_timeout',
        '_recycle_after',
        '_tcp_user_timeout',
        '_pooler_session_url',
    )
    _url: str
    _pool_size: int
    _acquire_timeout: timedelta
    _recycle_after: timedelta
    _tcp_user_timeout: timedelta
    _pooler_session_url: str | None

    def __init__(
        self,
        *,
        url: str,
        pool_size: int = _defaults.DATABASE_POOL_SIZE,
        acquire_timeout: timedelta = _defaults.DATABASE_ACQUIRE_TIMEOUT,
        recycle_after: timedelta = _defaults.DATABASE_RECYCLE_AFTER,
        tcp_user_timeout: timedelta = _defaults.DATABASE_TCP_USER_TIMEOUT,
        pooler_session_url: str | None = None,
    ) -> None:
        self._url = url
        self._pool_size = pool_size
        self._acquire_timeout = acquire_timeout
        self._recycle_after = recycle_after
        self._tcp_user_timeout = tcp_user_timeout
        self._pooler_session_url = pooler_session_url


@final
class RelayWake:
    """How a worker learns that an app database's outbox has new rows."""

    __slots__ = ('_kind', '_session_url', '_every')
    _kind: Literal['LISTEN_ON_DATABASE_URL', 'LISTEN_ON_SESSION_URL', 'POLL']
    _session_url: str | None
    _every: timedelta | None

    def __init__(
        self,
        kind: Literal['LISTEN_ON_DATABASE_URL', 'LISTEN_ON_SESSION_URL', 'POLL'],
        *,
        session_url: str | None = None,
        every: timedelta | None = None,
    ) -> None:
        self._kind = kind
        self._session_url = session_url
        self._every = every

    @staticmethod
    def listen_on_database_url() -> RelayWake:
        return RelayWake('LISTEN_ON_DATABASE_URL')

    @staticmethod
    def listen_on_session_url(url: str) -> RelayWake:
        return RelayWake('LISTEN_ON_SESSION_URL', session_url=url)

    @staticmethod
    def poll(every: timedelta) -> RelayWake:
        return RelayWake('POLL', every=every)


@final
class AppDatabase:
    """A separate application database; caller transactions on it defer every call into its outbox table."""

    __slots__ = ('_name', '_url', '_relay_wake', '_schema')
    _name: str
    _url: str
    _relay_wake: RelayWake
    _schema: str

    def __init__(self, name: str, *, url: str, relay_wake: RelayWake, schema: str = 'public') -> None:
        self._name = name
        self._url = url
        self._relay_wake = relay_wake
        self._schema = schema


@final
class Cluster:
    """Cluster-wide settings registered by workers (all optional with defaults)."""

    __slots__ = (
        '_stored_value_limit_bytes',
        '_repeat_records',
        '_worker_snapshots',
        '_incident_records',
        '_batches_at_once',
        '_lock_entries_for_other_apps',
        '_cluster_cap',
    )
    _stored_value_limit_bytes: int
    _repeat_records: timedelta
    _worker_snapshots: timedelta
    _incident_records: timedelta
    _batches_at_once: int
    _lock_entries_for_other_apps: int
    _cluster_cap: Cap

    def __init__(
        self,
        *,
        stored_value_limit_bytes: int = _defaults.CLUSTER_STORED_VALUE_LIMIT_BYTES,
        repeat_records: timedelta = _defaults.CLUSTER_REPEAT_RECORDS,
        worker_snapshots: timedelta = _defaults.CLUSTER_WORKER_SNAPSHOTS,
        incident_records: timedelta = _defaults.CLUSTER_INCIDENT_RECORDS,
        batches_at_once: int = _defaults.CLUSTER_BATCHES_AT_ONCE,
        lock_entries_for_other_apps: int = _defaults.CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS,
        cluster_cap: Cap = Cap.UNLIMITED,
    ) -> None:
        self._stored_value_limit_bytes = stored_value_limit_bytes
        self._repeat_records = repeat_records
        self._worker_snapshots = worker_snapshots
        self._incident_records = incident_records
        self._batches_at_once = batches_at_once
        self._lock_entries_for_other_apps = lock_entries_for_other_apps
        self._cluster_cap = cluster_cap


_DEFAULT_CLUSTER: Final[Cluster] = Cluster()


@final
class WorkflowPolicy:
    """Workflow execution policy for a worker."""

    __slots__ = ('_wake_up_crash_limit', '_wake_up_time_limit', '_wake_up_time_slice', '_linger')
    _wake_up_crash_limit: int
    _wake_up_time_limit: timedelta
    _wake_up_time_slice: timedelta
    _linger: timedelta

    def __init__(
        self,
        *,
        wake_up_crash_limit: int,
        wake_up_time_limit: timedelta = _defaults.WORKFLOW_POLICY_WAKE_UP_TIME_LIMIT,
        wake_up_time_slice: timedelta = _defaults.WORKFLOW_POLICY_WAKE_UP_TIME_SLICE,
        linger: timedelta = _defaults.WORKFLOW_POLICY_LINGER,
    ) -> None:
        self._wake_up_crash_limit = wake_up_crash_limit
        self._wake_up_time_limit = wake_up_time_limit
        self._wake_up_time_slice = wake_up_time_slice
        self._linger = linger


@final
class SharedAsyncProcesses:
    """Shared child processes running `async def` bodies on async seats."""

    __slots__ = (
        '_count',
        '_seats_per_process',
        '_max_drain_time',
        '_database_step_connections',
        '_recycle_after_count',
        '_recycle_above_memory_bytes',
    )
    _count: int
    _seats_per_process: int
    _max_drain_time: timedelta
    _database_step_connections: int
    _recycle_after_count: int | None
    _recycle_above_memory_bytes: int | None

    def __init__(
        self,
        *,
        count: int,
        seats_per_process: int,
        max_drain_time: timedelta,
        database_step_connections: int = 0,
        recycle_after_count: int | None = None,
        recycle_above_memory_bytes: int | None = None,
    ) -> None:
        self._count = count
        self._seats_per_process = seats_per_process
        self._max_drain_time = max_drain_time
        self._database_step_connections = database_step_connections
        self._recycle_after_count = recycle_after_count
        self._recycle_above_memory_bytes = recycle_above_memory_bytes


@final
class SharedThreadProcesses:
    """Shared child processes running blocking `def` bodies on thread seats."""

    __slots__ = (
        '_count',
        '_seats_per_process',
        '_max_drain_time',
        '_database_step_connections',
        '_recycle_after_count',
        '_recycle_above_memory_bytes',
    )
    _count: int
    _seats_per_process: int
    _max_drain_time: timedelta
    _database_step_connections: int
    _recycle_after_count: int | None
    _recycle_above_memory_bytes: int | None

    def __init__(
        self,
        *,
        count: int,
        seats_per_process: int,
        max_drain_time: timedelta,
        database_step_connections: int = 0,
        recycle_after_count: int | None = None,
        recycle_above_memory_bytes: int | None = None,
    ) -> None:
        self._count = count
        self._seats_per_process = seats_per_process
        self._max_drain_time = max_drain_time
        self._database_step_connections = database_step_connections
        self._recycle_after_count = recycle_after_count
        self._recycle_above_memory_bytes = recycle_above_memory_bytes


@final
class IsolatedProcesses:
    """Dedicated child processes each running a single isolated attempt or workflow wake-up."""

    __slots__ = ('_count', '_recycle_after_count', '_recycle_above_memory_bytes')
    _count: int
    _recycle_after_count: int | None
    _recycle_above_memory_bytes: int | None

    def __init__(
        self,
        *,
        count: int,
        recycle_after_count: int | None = None,
        recycle_above_memory_bytes: int | None = None,
    ) -> None:
        self._count = count
        self._recycle_after_count = recycle_after_count
        self._recycle_above_memory_bytes = recycle_above_memory_bytes


@final
class ChildProcessStart:
    """Hook run once in each new child process before any work, within `max_duration`."""

    __slots__ = ('_function', '_max_duration')
    _function: Callable[[], None | Awaitable[None]]
    _max_duration: timedelta

    def __init__(self, function: Callable[[], None | Awaitable[None]], *, max_duration: timedelta) -> None:
        self._function = function
        self._max_duration = max_duration


class ParentCpu(Enum):
    """Where the worker's parent process runs."""

    SHARED = 'SHARED'
    OWN_CORE = 'OWN_CORE'


@final
class Worker:
    """Worker profile run by `app.serve()`."""

    __slots__ = (
        '_name',
        '_shared_async',
        '_shared_thread',
        '_isolated',
        '_workflows',
        '_prefetch_buffer',
        '_child_process_start',
        '_cluster',
        '_claim_lease',
        '_beat_interval',
        '_self_stop_after',
        '_liveness_margin',
        '_shutdown_wait_limit',
        '_parent_cpu',
    )
    _name: str
    _shared_async: SharedAsyncProcesses | None
    _shared_thread: SharedThreadProcesses | None
    _isolated: IsolatedProcesses | None
    _workflows: WorkflowPolicy | None
    _prefetch_buffer: int | None
    _child_process_start: ChildProcessStart | None
    _cluster: Cluster
    _claim_lease: timedelta
    _beat_interval: timedelta
    _self_stop_after: timedelta
    _liveness_margin: timedelta
    _shutdown_wait_limit: timedelta
    _parent_cpu: ParentCpu

    def __init__(
        self,
        name: str,
        *,
        shared_async: SharedAsyncProcesses | None = None,
        shared_thread: SharedThreadProcesses | None = None,
        isolated: IsolatedProcesses | None = None,
        workflows: WorkflowPolicy | None = None,
        prefetch_buffer: int | None = None,
        child_process_start: ChildProcessStart | None = None,
        cluster: Cluster = _DEFAULT_CLUSTER,
        claim_lease: timedelta = _defaults.WORKER_CLAIM_LEASE,
        beat_interval: timedelta = _defaults.WORKER_BEAT_INTERVAL,
        self_stop_after: timedelta = _defaults.WORKER_SELF_STOP_AFTER,
        liveness_margin: timedelta = _defaults.WORKER_LIVENESS_MARGIN,
        shutdown_wait_limit: timedelta = _defaults.WORKER_SHUTDOWN_WAIT_LIMIT,
        parent_cpu: ParentCpu = ParentCpu.SHARED,
    ) -> None:
        self._name = name
        self._shared_async = shared_async
        self._shared_thread = shared_thread
        self._isolated = isolated
        self._workflows = workflows
        self._prefetch_buffer = prefetch_buffer
        self._child_process_start = child_process_start
        self._cluster = cluster
        self._claim_lease = claim_lease
        self._beat_interval = beat_interval
        self._self_stop_after = self_stop_after
        self._liveness_margin = liveness_margin
        self._shutdown_wait_limit = shutdown_wait_limit
        self._parent_cpu = parent_cpu


@final
class Scheduler:
    """In-process schedule runner; multiple schedulers never fire the same slot twice."""

    __slots__ = ('_check_interval',)
    _check_interval: timedelta

    def __init__(self, *, check_interval: timedelta = _defaults.SCHEDULER_CHECK_INTERVAL) -> None:
        self._check_interval = check_interval


class LogFormat(Enum):
    TEXT = 'TEXT'
    JSON = 'JSON'


@final
class Telemetry:
    """Logging, Prometheus metrics port (bound on localhost when set), and OTLP trace export."""

    __slots__ = ('_logs', '_metrics_port', '_otlp_trace_endpoint')
    _logs: LogFormat
    _metrics_port: int | None
    _otlp_trace_endpoint: str | None

    def __init__(
        self,
        *,
        logs: LogFormat = LogFormat.TEXT,
        metrics_port: int | None = None,
        otlp_trace_endpoint: str | None = None,
    ) -> None:
        self._logs = logs
        self._metrics_port = metrics_port
        self._otlp_trace_endpoint = otlp_trace_endpoint


_DEFAULT_TELEMETRY: Final[Telemetry] = Telemetry()


class CodecRole(Enum):
    """Kind of stored value passed to `ValueCodec`."""

    INPUT = 'INPUT'
    OUTPUT = 'OUTPUT'
    ERROR_DATA = 'ERROR_DATA'
    SIGNAL_PAYLOAD = 'SIGNAL_PAYLOAD'
    REPLY = 'REPLY'
    PUBLISHED_VALUE = 'PUBLISHED_VALUE'
    RECORDED_VALUE = 'RECORDED_VALUE'
    OUTPUT_CHUNK = 'OUTPUT_CHUNK'
    STORED_SCHEDULE_INPUT = 'STORED_SCHEDULE_INPUT'
    KEY_TEXT = 'KEY_TEXT'
    MATCH_KEY_TEXT = 'MATCH_KEY_TEXT'


@final
@dataclass(frozen=True)
class CodecScheduleRoot:
    """(`CodecRoot`) The root of a `STORED_SCHEDULE_INPUT`: the schedule's id, before any run exists."""

    id: UUID

    def to_text(self) -> str:
        return f'sch_{self.id}'


@final
@dataclass(frozen=True)
class CodecHeldCallRoot:
    """(`CodecRoot`) The root of a signal held in a caller transaction."""

    id: UUID

    def to_text(self) -> str:
        return f'call_{self.id}'


type CodecRoot = TaskRunId | WorkflowRunId | CodecScheduleRoot | CodecHeldCallRoot
"""The root of the tree whose key protects a value."""


@final
@dataclass(frozen=True)
class CodecContext:
    """Metadata passed to `ValueCodec`: value `role` and the `root` of its tree."""

    role: CodecRole
    root: CodecRoot


class ValueCodec(Protocol):
    """Encrypts or compresses stored values; every process must configure the same codec."""

    def encode(self, data: bytes, context: CodecContext) -> bytes: ...
    def decode(self, data: bytes, context: CodecContext) -> bytes | None: ...


@final
@dataclass(frozen=True)
class ConfigProblem:
    """One check problem (`severity == "PROBLEM"` blocks check; `"FINDING"` is an advisory live-check warning)."""

    code: CheckProblemCode
    severity: Literal['PROBLEM', 'FINDING']
    subject: str
    detail: str


@final
@dataclass(frozen=True)
class InvalidConfig:
    """`create` or `check` found configuration or definition problems."""

    problems: tuple[ConfigProblem, *tuple[ConfigProblem, ...]]


@final
@dataclass(frozen=True)
class LiveCheckProblems:
    """`ops.check_live` found problems or findings against the live database."""

    problems: tuple[ConfigProblem, *tuple[ConfigProblem, ...]]


@final
@dataclass(frozen=True)
class CheckPassed:
    definitions: int
    builders_run: int
    findings: tuple[ConfigProblem, ...] = ()


def check(definitions: Definitions) -> Ok[CheckPassed] | InvalidConfig:
    """Static checks of `horsies check` with no worker and no database."""
    inputs = compile_check_inputs(definitions)
    raw = _core.check_definitions(inputs)
    if raw.get('ok'):
        raw_findings = cast('list[dict[str, str]]', raw.get('findings', []))
        return Ok(
            CheckPassed(
                definitions=int(cast('int', raw['definitions'])),
                builders_run=int(cast('int', raw['builders_run'])),
                findings=decode_config_problems(raw_findings),
            )
        )
    return decode_invalid_config(raw.get('problems', []))


# --- Caller transactions and outbox


class AsyncDbConnection(Protocol):
    """An async driver connection in an open transaction."""

    def execute(self, query: str, *params: object) -> Awaitable[object]: ...


@final
class DeferredCall[S = EncodedValue, R = Refusal]:
    """A deferred call written inside a caller's transaction."""

    __slots__ = ('_text', '_decoder')
    _text: str
    _decoder: Callable[[wo.CallAnswerAnsAppliedOutcome], S] | None

    def __init__(
        self,
        text: str,
        decoder: Callable[[wo.CallAnswerAnsAppliedOutcome], S] | None = None,
    ) -> None:
        self._text = text
        self._decoder = decoder

    def to_text(self) -> str:
        return self._text

    @staticmethod
    def parse(text: str) -> Ok[DeferredCall[EncodedValue, Refusal]] | InvalidCall:
        try:
            canon = _core.parse_deferred_call(text)
        except ValueError as exc:
            raw = str(exc)
            code_str, _, detail = raw.partition('|')
            try:
                code = RefusalCode(code_str)
            except ValueError:
                code = RefusalCode.TEXT_FORM_MALFORMED
            return InvalidCall(
                code=cast('Any', code),
                field='text',
                subject=RefusalSubject(call=CallName.PARSE, target=None),
                detail=detail or raw,
            )
        return Ok(DeferredCall(canon, None))

    def _answer(self) -> tuple[S, R]:
        raise HorsiesDefect('DeferredCall._answer', 'type-check marker only')

    def __eq__(self, other: object) -> bool:
        return isinstance(other, DeferredCall) and self._text == other._text

    def __hash__(self) -> int:
        return hash(('DeferredCall', self._text))

    def __repr__(self) -> str:
        return f'DeferredCall({self._text!r})'


@final
class SendItem[In]:
    """One item of `send_batch`."""

    __slots__ = ('_input', '_key', '_deadline', '_delay', '_priority', '_retention', '_queue')
    _input: In
    _key: Once | None
    _deadline: Deadline | None
    _delay: timedelta | datetime | None
    _priority: int | None
    _retention: Retention | None
    _queue: Queue | None

    def __init__(
        self,
        input: In,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> None:
        self._input = input
        self._key = key
        self._deadline = deadline
        self._delay = delay
        self._priority = priority
        self._retention = retention
        self._queue = queue


@final
class StartItem[In]:
    """One item of `start_batch`."""

    __slots__ = ('_input', '_key', '_deadline', '_delay', '_priority', '_retention')
    _input: In
    _key: Once | None
    _deadline: timedelta | None
    _delay: timedelta | datetime | None
    _priority: int | None
    _retention: Retention | None

    def __init__(
        self,
        input: In,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._input = input
        self._key = key
        self._deadline = deadline
        self._delay = delay
        self._priority = priority
        self._retention = retention


type _CallerTransactionRefusal = CallerTransactionFailed | InvalidCall | DeployError | TransientError
type _TxBatchRefusal = BatchItemRefused | CallerTransactionFailed | InvalidCall | DeployError | TransientError
type _UnkeyedSendApplyRefusal = RunLimitFull | IdRangeClosed
type _KeyedSendApplyRefusal = KeyConflict | RunLimitFull | IdRangeClosed
type _StartApplyRefusal = RunLimitFull | IdRangeClosed
type _KeyedStartApplyRefusal = KeyConflict | RunLimitFull | IdRangeClosed
type _SignalApplyRefusal = (
    RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | SignalRefusedWorkflowRunEnding
    | RunAlreadyEnded
    | SignalBufferFull
    | SignalDedupKeyConflict
    | ValueErased
)
type _SignalOrStartApplyRefusal = (
    KeyConflict
    | KeyRunEnding
    | KeyRunEndedInsideWindow
    | KeyRunEndedKeyKeptForever
    | RunLimitFull
    | SignalBufferFull
    | SignalDedupKeyConflict
    | IdRangeClosed
    | ValueErased
)
type _UnkeyedTaskRerunApplyRefusal = _TaskRerunRepeatRefusal | IdRangeClosed
type _TaskRerunApplyRefusal = _KeyedTaskRerunRepeatRefusal | IdRangeClosed
type _UnkeyedWorkflowRerunApplyRefusal = _WorkflowRerunRepeatRefusal | IdRangeClosed
type _WorkflowRerunApplyRefusal = _KeyedWorkflowRerunRepeatRefusal | IdRangeClosed
type _BatchApplyRefusal = BatchItemRefused | BatchItemRunLimitFull | IdRangeClosed


@final
class AsyncCallerTransaction[C: AsyncDbConnection = AsyncDbConnection]:
    """Caller transaction on the horsies database."""

    __slots__ = ('_core', '_conn', '_runner', '_database', '_step_tx')
    _core: _core.CoreClient | None
    _conn: C
    _runner: Callable[[dict[str, object]], Awaitable[dict[str, object]]]
    _database: str | None
    _step_tx: _core.CoreStepTx | None

    def __init__(
        self,
        core_client: _core.CoreClient | None,
        connection: C,
        *,
        database: str | None = None,
        step_tx: _core.CoreStepTx | None = None,
    ) -> None:
        self._core = core_client
        self._conn = connection
        self._runner = make_async_driver_runner(connection)
        self._database = database
        self._step_tx = step_tx

    @staticmethod
    def _for_database_step(conn: AsyncStepConnection, step_tx: _core.CoreStepTx) -> AsyncCallerTransaction[Any]:
        return AsyncCallerTransaction(None, conn, database=None, step_tx=step_tx)

    async def _run_caller_wire(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        if self._step_tx is not None:
            return await self._step_tx.run_caller_wire_async(meta, values)
        if self._core is None:
            raise HorsiesDefect('AsyncCallerTransaction', 'caller transaction has neither CoreClient nor CoreStepTx')
        return await self._core.run_caller_wire_async(meta, values, self._runner)

    @property
    def connection(self) -> C:
        return self._conn

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        _ = (kind, error, trace)

    @overload
    async def send[In, T, E](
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
    async def send[In, T, E](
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
    async def send(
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
        answered, meta, values = await self._run_caller_wire(built[0], built[1])
        return decode_send_in_caller_reply(answered, meta, values, task)

    @overload
    async def start[In, T, E](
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
    async def start[In, T, E](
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
    async def start(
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
        answered, meta, values = await self._run_caller_wire(built[0], built[1])
        return decode_start_in_caller_reply(answered, meta, values, workflow)

    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalSent, _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    async def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalAwaitingReply[R], _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    async def signal(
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
        answered, meta, values = await self._run_caller_wire(built[0], built[1])
        return decode_signal_in_caller_reply(answered, meta, values, run, payload)

    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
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
    async def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]], _SignalOrStartApplyRefusal]] | _CallerTransactionRefusal: ...
    async def signal_or_start(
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
        answered, meta, values = await self._run_caller_wire(built[0], built[1])
        return decode_signal_or_start_in_caller_reply(answered, meta, values, workflow, payload)

    @overload
    async def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RecordedRefusal | _CallerTransactionRefusal: ...
    @overload
    async def rerun[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RerunSourceIsChild | RecordedRefusal | _CallerTransactionRefusal: ...
    async def rerun(self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str) -> Any:
        meta, values = build_rerun_in_caller_call(self._database, source, reason=reason, key=None)
        answered, ans_meta, ans_values = await self._run_caller_wire(meta, values)
        return decode_rerun_in_caller_reply(answered, ans_meta, ans_values, source)

    @overload
    async def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _TaskRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _WorkflowRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    async def rerun_keyed(
        self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str, key: Once
    ) -> Any:
        meta, values = build_rerun_in_caller_call(self._database, source, reason=reason, key=key)
        answered, ans_meta, ans_values = await self._run_caller_wire(meta, values)
        return decode_rerun_in_caller_reply(answered, ans_meta, ans_values, source)

    async def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> Ok[BatchSent[Sent[TaskRunRef[In, T, E]]]] | Ok[DeferredCall[BatchSent[Sent[TaskRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        built = build_send_batch_in_caller_call(self._database, task, items)
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = await self._run_caller_wire(built[0], built[1])
        return decode_send_batch_in_caller_reply(answered, meta, values, task)

    async def start_batch[In, T, E](
        self, workflow: Workflow[In, T, E], items: Sequence[StartItem[In]]
    ) -> Ok[DeferredCall[BatchSent[Started[WorkflowRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        built = build_start_batch_in_caller_call(self._database, workflow, items)
        if isinstance(built, InvalidCall):
            return built
        answered, meta, values = await self._run_caller_wire(built[0], built[1])
        return decode_start_batch_in_caller_reply(answered, meta, values, workflow)


@final
class AsyncOutboxTransaction[C: AsyncDbConnection = AsyncDbConnection]:
    """Caller transaction on a separate `AppDatabase`; every call returns `DeferredCall`."""

    __slots__ = ('_inner',)
    _inner: AsyncCallerTransaction[C]

    def __init__(self, core_client: _core.CoreClient, connection: C, *, database: str) -> None:
        self._inner = AsyncCallerTransaction(core_client, connection, database=database)

    @property
    def connection(self) -> C:
        return self._inner.connection

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        _ = (kind, error, trace)

    @overload
    async def send[In, T, E](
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
    async def send[In, T, E](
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
    async def send(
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
        return await self._inner.send(
            task, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention, queue=queue
        )

    @overload
    async def start[In, T, E](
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
    async def start[In, T, E](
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
    async def start(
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
        return await self._inner.start(
            workflow, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention
        )

    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalSent, _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    async def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignalAwaitingReply[R], _SignalApplyRefusal]] | _CallerTransactionRefusal: ...
    async def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        return await self._inner.signal(run, payload, match_key=match_key, dedup_key=dedup_key)

    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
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
    async def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[DeferredCall[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]], _SignalOrStartApplyRefusal]] | _CallerTransactionRefusal: ...
    async def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        return await self._inner.signal_or_start(
            workflow, input, payload, key=key, match_key=match_key, dedup_key=dedup_key
        )

    @overload
    async def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _UnkeyedTaskRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    async def rerun[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _UnkeyedWorkflowRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    async def rerun(self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str) -> Any:
        return await self._inner.rerun(source, reason=reason)

    @overload
    async def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Sent[TaskRunRef[In, T, E]], _TaskRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[DeferredCall[Started[WorkflowRunRef[In, T, E]], _WorkflowRerunApplyRefusal]] | _CallerTransactionRefusal: ...
    async def rerun_keyed(
        self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str, key: Once
    ) -> Any:
        return await self._inner.rerun_keyed(source, reason=reason, key=key)

    async def send_batch[In, T, E](
        self, task: Task[In, T, E], items: Sequence[SendItem[In]]
    ) -> Ok[DeferredCall[BatchSent[Sent[TaskRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        return cast('Any', await self._inner.send_batch(task, items))

    async def start_batch[In, T, E](
        self, workflow: Workflow[In, T, E], items: Sequence[StartItem[In]]
    ) -> Ok[DeferredCall[BatchSent[Started[WorkflowRunRef[In, T, E]]], _BatchApplyRefusal]] | _TxBatchRefusal:
        return await self._inner.start_batch(workflow, items)


# --- Lists, sub-surfaces, and operations


type _OpenTaskState = Literal[
    TaskRunStateCode.WAITING,
    TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
    TaskRunStateCode.CLAIMED,
    TaskRunStateCode.RUNNING,
    TaskRunStateCode.CANCELLING,
]

_EMPTY_QUARANTINE_REASONS: Final[frozenset[QuarantineReason]] = frozenset()


def _task_target(task: AnyTask | str | None) -> wo.ListRunsReqFilterTaskRunsTarget:
    if task is None:
        return wo.ListRunsReqFilterTaskRunsTargetEveryTask()
    name = task if isinstance(task, str) else task.name
    return wo.ListRunsReqFilterTaskRunsTargetTask(name=name)


def _wf_target(workflow: AnyWorkflow | str | None) -> wo.ListRunsReqFilterWorkflowRunsTarget:
    if workflow is None:
        return wo.ListRunsReqFilterWorkflowRunsTargetEveryWorkflow()
    if isinstance(workflow, str):
        return wo.ListRunsReqFilterWorkflowRunsTargetAllVersions(name=workflow)
    return wo.ListRunsReqFilterWorkflowRunsTargetOneVersion(name=workflow.name, version=workflow.version)


def _quar_target(workflow: AnyWorkflow | str | None) -> wo.ListRunsReqFilterQuarantinedTarget:
    if workflow is None:
        return wo.ListRunsReqFilterQuarantinedTargetEveryWorkflow()
    if isinstance(workflow, str):
        return wo.ListRunsReqFilterQuarantinedTargetAllVersions(name=workflow)
    return wo.ListRunsReqFilterQuarantinedTargetOneVersion(name=workflow.name, version=workflow.version)


def _nc_wf_target(workflow: AnyWorkflow | str | None) -> wo.ListRunsReqFilterNotCompletedWorkflowRunsTarget:
    if workflow is None:
        return wo.ListRunsReqFilterNotCompletedWorkflowRunsTargetEveryWorkflow()
    if isinstance(workflow, str):
        return wo.ListRunsReqFilterNotCompletedWorkflowRunsTargetAllVersions(name=workflow)
    return wo.ListRunsReqFilterNotCompletedWorkflowRunsTargetOneVersion(name=workflow.name, version=workflow.version)


@final
class RunFilter:
    """Filter for `ops.list_runs`."""

    __slots__ = ('_wire_filter',)
    _wire_filter: wo.ListRunsReqFilter

    def __init__(self, wire_filter: wo.ListRunsReqFilter) -> None:
        self._wire_filter = wire_filter

    @staticmethod
    def task_runs(
        *,
        task: AnyTask | str | None = None,
        state: _OpenTaskState | None = None,
        before: datetime | None = None,
    ) -> RunFilter:
        scope: wo.ListRunsReqFilterTaskRunsScope = (
            wo.ListRunsReqFilterTaskRunsScopeOpenAndNotCompleted()
            if state is None
            else wo.ListRunsReqFilterTaskRunsScopeOpenInState(state=cast('Any', state.value))
        )
        return RunFilter(wo.ListRunsReqFilterTaskRuns(target=_task_target(task), scope=scope, before=before))

    @staticmethod
    def workflow_runs(
        *,
        workflow: AnyWorkflow | str | None = None,
        state: WorkflowRunStateCode | None = None,
        end: RunEndKind | None = None,
        before: datetime | None = None,
    ) -> RunFilter:
        scope: wo.ListRunsReqFilterWorkflowRunsScope
        if end is not None:
            scope = wo.ListRunsReqFilterWorkflowRunsScopeEndedAs(end=cast('Any', end.value))
        elif state is not None:
            scope = wo.ListRunsReqFilterWorkflowRunsScopeInState(state=cast('Any', state.value))
        else:
            scope = wo.ListRunsReqFilterWorkflowRunsScopeEveryRun()
        return RunFilter(wo.ListRunsReqFilterWorkflowRuns(target=_wf_target(workflow), scope=scope, before=before))

    @staticmethod
    def quarantined(
        *,
        workflow: AnyWorkflow | str | None = None,
        reasons: frozenset[QuarantineReason] = _EMPTY_QUARANTINE_REASONS,
        before: datetime | None = None,
    ) -> RunFilter:
        reason_vals = [cast('Any', r.value) for r in reasons]
        return RunFilter(
            wo.ListRunsReqFilterQuarantined(target=_quar_target(workflow), reasons=reason_vals, before=before)
        )

    @staticmethod
    def not_completed_task_runs(
        *, task: AnyTask | str | None = None, before: datetime | None = None
    ) -> RunFilter:
        return RunFilter(
            wo.ListRunsReqFilterTaskRuns(
                target=_task_target(task),
                scope=wo.ListRunsReqFilterTaskRunsScopeNotCompleted(end=None),
                before=before,
            )
        )

    @staticmethod
    def not_completed_workflow_runs(
        *, workflow: AnyWorkflow | str | None = None, before: datetime | None = None
    ) -> RunFilter:
        return RunFilter(
            wo.ListRunsReqFilterNotCompletedWorkflowRuns(target=_nc_wf_target(workflow), end=None, before=before)
        )

    @staticmethod
    def live_task_runs(*, task: AnyTask | str | None = None) -> RunFilter:
        target: wo.ListRunsReqFilterLiveTaskRunsTarget = (
            wo.ListRunsReqFilterLiveTaskRunsTargetEveryTask()
            if task is None
            else wo.ListRunsReqFilterLiveTaskRunsTargetTask(name=task if isinstance(task, str) else task.name)
        )
        return RunFilter(wo.ListRunsReqFilterLiveTaskRuns(target=target, before=None))

    @staticmethod
    def children_of(run: WorkflowRunRef[object, object, object]) -> RunFilter:
        return RunFilter(wo.ListRunsReqFilterChildrenOf(parent=run.id._uuid))

    @staticmethod
    def steps_of(run: WorkflowRunRef[object, object, object]) -> RunFilter:
        return RunFilter(wo.ListRunsReqFilterStepsOf(run=run.id._uuid))

    @staticmethod
    def reruns_of(run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> RunFilter:
        kind: Literal['task', 'workflow'] = 'task' if isinstance(run, TaskRunRef) else 'workflow'
        return RunFilter(
            wo.ListRunsReqFilterRerunsOf(source=wo.ListRunsReqFilterRerunsOfSource(kind=kind, id=run.id._uuid))
        )


@final
@dataclass(frozen=True)
class ScheduleCreated:
    first_fire_at: datetime


type _ScheduleRefusal = ScheduleWasRemoved | InvalidCall | DeployError | TransientError


@final
class AsyncSchedules:
    """Runtime schedule operations."""

    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    @overload
    async def create[In, T, E](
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
    async def create[In, T, E](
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
    async def create(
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        return decode_create_schedule_reply(answered, meta, values)

    @overload
    async def change[In, T, E](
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
    async def change[In, T, E](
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
    async def change(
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        return decode_command_applied_reply(answered, meta, values, wo.decode_change_schedule_answer)

    async def remove(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | ScheduleOwnedByCode | OutcomeUnknown[CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_remove_schedule(wo.RemoveScheduleReq(name=name, reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_remove_schedule_answer)

    async def pause(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_pause_schedule(wo.PauseScheduleReq(name=name, reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_schedule_answer)

    async def resume(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_resume_schedule(wo.ResumeScheduleReq(name=name, reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_schedule_answer)

    async def fire(
        self, name: str, *, fire_time: datetime, reason: str
    ) -> Ok[FiredRun] | FireTimeTakenByAnotherRun | IdRangeClosed | RunLimitFull | OutcomeUnknown[FiredRun, FireTimeTakenByAnotherRun | IdRangeClosed | RunLimitFull | ScheduleWasRemoved] | _ScheduleRefusal:
        meta, values = wo.encode_fire_schedule(wo.FireScheduleReq(name=name, fire_time=fire_time, reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_fire_schedule_reply(answered, ans_meta, ans_values)

    async def state(self, name: str) -> Ok[ScheduleState] | _ScheduleRefusal:
        meta, values = wo.encode_read_schedule_state(wo.ReadScheduleStateReq(name=name))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_schedule_state_reply(answered, ans_meta, ans_values)

    async def fires(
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
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_schedule_fires_reply(answered, ans_meta, ans_values)


@final
class AsyncQueues:
    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    async def state(self, name: str) -> Ok[QueueState] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_read_queue_state(wo.ReadQueueStateReq(name=name))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_queue_state_reply(answered, ans_meta, ans_values)

    async def pause(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, Never] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_pause_queue(wo.PauseQueueReq(name=name, reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_queue_answer)

    async def resume(
        self, name: str, *, reason: str
    ) -> Ok[CommandApplied] | OutcomeUnknown[CommandApplied, Never] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_resume_queue(wo.ResumeQueueReq(name=name, reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_queue_answer)


@final
class AsyncLimits:
    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    async def set_max_open(
        self, name: str, *, max_open: int, reason: str
    ) -> Ok[MaxOpenChanged] | OutcomeUnknown[MaxOpenChanged, Never] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_set_max_open(wo.SetMaxOpenReq(name=name, max_open=max_open, reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_set_max_open_reply(answered, ans_meta, ans_values)

    async def state(self, name: str) -> Ok[RunLimitState] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_read_limit_state(wo.ReadLimitStateReq(name=name))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_limit_state_reply(answered, ans_meta, ans_values)

    async def list_runs(
        self,
        name: str,
        *,
        role: Literal[LimitPlace.HOLDS_PLACE, LimitPlace.WAITS_FOR_PLACE] | None = None,
        key: str | int | TaskRunId | WorkflowRunId | CreatedByNoRun | None = None,
        page_size: int,
        after: PageCursor | None = None,
    ) -> Ok[RunPage] | InvalidCall | DeployError | TransientError:
        meta, values = build_list_limit_runs_call(name, role=role, key=key, page_size=page_size, after=after)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_list_limit_runs_reply(answered, ans_meta, ans_values)


type _FeedRefusal = OutcomeUnknownCallAgain | InvalidCall | DeployError | TransientError


@final
class AsyncFeed:
    """Sequenced event feed."""

    __slots__ = ('_core',)
    _core: _core.CoreClient

    def __init__(self, core_client: _core.CoreClient) -> None:
        self._core = core_client

    async def register(
        self, name: str, *, start: FeedStart | FeedPosition, max_lag: timedelta
    ) -> Ok[FeedReaderRegistered] | _FeedRefusal:
        meta, values = build_register_feed_call(name, start=start, max_lag=max_lag)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_register_feed_reply(answered, ans_meta, ans_values)

    async def unregister(self, name: str) -> Ok[FeedReaderRemoved] | _FeedRefusal:
        meta, values = wo.encode_unregister_feed_reader(wo.UnregisterFeedReaderReq(name=name))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_unregister_feed_reply(answered, ans_meta, ans_values)

    async def read(
        self, name: str, *, after: FeedPosition, max_wait: timedelta
    ) -> Ok[FeedWindow] | FeedEmpty | FeedGap | FeedReaderNotRegistered | FeedPositionAheadOfReader | _FeedRefusal:
        meta, values = wo.encode_read_feed(wo.ReadFeedReq(name=name, after=after.to_text(), max_wait=max_wait))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_read_feed_reply(answered, ans_meta, ans_values)

    async def current_position(self) -> Ok[FeedPosition] | DeployError | TransientError:
        meta, values = wo.encode_read_feed_position(wo.ReadFeedPositionReq())
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_feed_position_reply(answered, ans_meta, ans_values)


type _AsgiMessage = Mapping[str, object]


class AsgiApp(Protocol):
    """Standard ASGI 3.0 callable interface."""

    async def __call__(
        self,
        scope: _AsgiMessage,
        receive: Callable[[], Awaitable[_AsgiMessage]],
        send: Callable[[_AsgiMessage], Awaitable[None]],
    ) -> None: ...


@final
class AsyncOps:
    """Operator, deployment, and monitoring calls."""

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

    async def list_runs(
        self, filter: RunFilter, *, page_size: int, after: PageCursor | None = None
    ) -> Ok[RunPage] | InvalidCall | DeployError | TransientError:
        meta, values = build_list_runs_call(filter, page_size=page_size, after=after)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_list_runs_reply(answered, ans_meta, ans_values)

    async def health(self) -> Ok[HealthReport] | DeployError | TransientError:
        meta, values = wo.encode_read_health(wo.ReadHealthReq())
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_health_reply(answered, ans_meta, ans_values)

    async def drain_worker(
        self, worker: WorkerId, *, reason: str
    ) -> Ok[CommandApplied] | WorkerNotFound | WorkerAlreadyDeclaredDead | OutcomeUnknown[CommandApplied, WorkerNotFound | WorkerAlreadyDeclaredDead] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_drain_worker(wo.DrainWorkerReq(worker=worker.to_text(), reason=reason))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_drain_worker_answer)

    async def registered_workflow(
        self, name: str, *, version: int | None = None
    ) -> Ok[RegisteredWorkflow] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_read_registered_workflow(wo.ReadRegisteredWorkflowReq(name=name, version=version))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_registered_workflow_reply(answered, ans_meta, ans_values)

    async def database_time(self) -> Ok[datetime] | DeployError | TransientError:
        meta, values = wo.encode_read_database_time(wo.ReadDatabaseTimeReq())
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_database_time_reply(answered, ans_meta, ans_values)

    async def check_live(self) -> Ok[CheckPassed] | LiveCheckProblems | DeployError | TransientError:
        meta, values = wo.encode_check_live(wo.CheckLiveReq())
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_check_live_reply(answered, ans_meta, ans_values)

    async def replay_test(self, *, max_runs: int) -> Ok[ReplayReport] | InvalidCall | DeployError | TransientError:
        meta, values = wo.encode_replay_test(wo.ReplayTestReq(max_runs=max_runs))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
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
@dataclass(frozen=True)
class ReplayQuarantineGroup:
    """Live runs of one workflow version that would quarantine at the same first difference."""

    workflow_name: str
    workflow_version: int
    first_difference: str
    runs: tuple[WorkflowRunId, ...]
    total: int


class ReplayCouldNotTestReason(Enum):
    """Why a live run could not be replayed."""

    NO_BODY_IN_THIS_BUILD = 'NO_BODY_IN_THIS_BUILD'
    READ_FAILED = 'READ_FAILED'
    RUN_ENDED_DURING_TEST = 'RUN_ENDED_DURING_TEST'
    BODY_CALL_REFUSED = 'BODY_CALL_REFUSED'
    RECORD_UNREADABLE = 'RECORD_UNREADABLE'


@final
@dataclass(frozen=True)
class NoStepReached:
    """(`ReplayCouldNotTestGroup.step`) The replay stopped before it reached any step."""


@final
@dataclass(frozen=True)
class ReplayCouldNotTestGroup:
    """Live runs of one workflow version that stopped at the same step for the same reason."""

    workflow_name: str
    workflow_version: int
    step: int | NoStepReached
    reason: ReplayCouldNotTestReason
    runs: tuple[WorkflowRunId, ...]
    total: int


@final
@dataclass(frozen=True)
class ReplayReport:
    """Summary of a replay test run."""

    tested: int
    not_tested: int
    groups: tuple[ReplayQuarantineGroup, ...]
    could_not_test: tuple[ReplayCouldNotTestGroup, ...]

    @property
    def clean(self) -> bool:
        return self.not_tested == 0 and not self.groups and not self.could_not_test


class WorkerStopCause(Enum):
    STOP_SIGNAL = 'STOP_SIGNAL'
    DRAIN_REQUEST = 'DRAIN_REQUEST'


@final
@dataclass(frozen=True)
class WorkerStopped:
    cause: WorkerStopCause
    stopped_at: datetime


def decode_serve_outcome(raw: dict[str, object]) -> Ok[WorkerStopped] | InvalidCall | DeployError | TransientError:
    if raw.get('ok'):
        cause = WorkerStopCause(str(raw['cause']))
        us = int(cast('int', raw['stopped_at_us']))
        stopped_at = datetime.fromtimestamp(us / 1_000_000, tz=timezone.utc)
        return Ok(WorkerStopped(cause=cause, stopped_at=stopped_at))
    meta = cast('bytes', raw['refusal_meta'])
    return cast('InvalidCall | DeployError | TransientError', decode_refusal(meta))


# --- The app


@final
class AsyncHorsies:
    """The async horsies client. `async with app:` closes connections on exit."""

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
    _schedules: AsyncSchedules
    _queues: AsyncQueues
    _limits: AsyncLimits
    _feed: AsyncFeed
    _ops: AsyncOps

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
        self._schedules = AsyncSchedules(core_client)
        self._queues = AsyncQueues(core_client)
        self._limits = AsyncLimits(core_client)
        self._feed = AsyncFeed(core_client)
        self._ops = AsyncOps(core_client, worker, self._notice_handlers)

    @staticmethod
    def _from_test_runtime(core_client: _core.CoreClient, definitions: Definitions, url: str) -> AsyncHorsies:
        return AsyncHorsies(core_client, definitions, Database(url=url), None, None)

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
    ) -> Ok[AsyncHorsies] | InvalidConfig:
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
        return Ok(AsyncHorsies(core_client, definitions, database, worker, value_codec))

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        _ = (kind, error, trace)
        await self._core.close_async()

    @property
    def schedules(self) -> AsyncSchedules:
        return self._schedules

    @property
    def queues(self) -> AsyncQueues:
        return self._queues

    @property
    def limits(self) -> AsyncLimits:
        return self._limits

    @property
    def feed(self) -> AsyncFeed:
        return self._feed

    @property
    def ops(self) -> AsyncOps:
        return self._ops

    @overload
    async def send[In, T, E](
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
    async def send[In, T, E](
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
    async def send(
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        out = decode_send_task_reply(answered, meta, values, task)
        self._metrics.record_task_send(task.name, q_name, out, t0)
        return out

    @overload
    async def start[In, T, E](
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
    async def start[In, T, E](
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
    async def start(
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        out = decode_start_workflow_reply(answered, meta, values, workflow)
        self._metrics.record_workflow_start(workflow.name, out, t0)
        return out

    async def send_batch[In, T, E](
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        return decode_send_batch_reply(answered, meta, values, task)

    async def start_batch[In, T, E](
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        return decode_start_batch_reply(answered, meta, values, workflow)

    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalSent]: ...
    @overload
    async def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalAwaitingReply[R]]: ...
    async def signal(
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        return decode_signal_reply(answered, meta, values, run, payload)

    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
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
    async def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> _SignalOrStartResult[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]]]: ...
    async def signal_or_start(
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
        answered, meta, values = await self._core.run_wire_async(built[0], built[1])
        return decode_signal_or_start_reply(answered, meta, values, workflow, payload)

    @overload
    async def rerun[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | _TaskRerunRepeatRefusal | OutcomeUnknown[Sent[TaskRunRef[In, T, E]], _TaskRerunRepeatRefusal] | InvalidCall | DeployError | TransientError: ...
    @overload
    async def rerun[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | _WorkflowRerunRepeatRefusal | OutcomeUnknown[Started[WorkflowRunRef[In, T, E]], _WorkflowRerunRepeatRefusal] | InvalidCall | DeployError | TransientError: ...
    async def rerun(self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str) -> Any:
        meta, values = build_rerun_call(source, reason=reason, key=None)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_rerun_reply(answered, ans_meta, ans_values, source)

    @overload
    async def rerun_keyed[In, T, E](
        self, source: TaskRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | RerunRefusal | OutcomeUnknown[Sent[TaskRunRef[In, T, E]], _KeyedTaskRerunRepeatRefusal]: ...
    @overload
    async def rerun_keyed[In, T, E](
        self, source: WorkflowRunRef[In, T, E], *, reason: str, key: Once
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | RerunRefusal | RerunSourceIsChild | OutcomeUnknown[Started[WorkflowRunRef[In, T, E]], _KeyedWorkflowRerunRepeatRefusal]: ...
    async def rerun_keyed(
        self, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, reason: str, key: Once
    ) -> Any:
        meta, values = build_rerun_call(source, reason=reason, key=key)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_rerun_reply(answered, ans_meta, ans_values, source)

    async def repeat[S, R](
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
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_repeat_reply(answered, ans_meta, ans_values, lost)

    @overload
    async def run_for_key[In, T, E](
        self, definition: Task[In, T, E], key: str
    ) -> Ok[KeyedRun[TaskRunRef[In, T, E]]] | NoKeyRow | InvalidCall | DeployError | TransientError: ...
    @overload
    async def run_for_key[In, T, E](
        self, definition: Workflow[In, T, E], key: str
    ) -> Ok[KeyedRun[WorkflowRunRef[In, T, E]]] | NoKeyRow | InvalidCall | DeployError | TransientError: ...
    async def run_for_key(self, definition: Task[Any, Any, Any] | Workflow[Any, Any, Any], key: str) -> Any:
        meta, values = build_run_for_key_call(definition, key)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_run_for_key_reply(answered, ans_meta, ans_values, definition)

    @overload
    def transaction[C: AsyncDbConnection](self, connection: C, *, database: None = None) -> AsyncCallerTransaction[C]: ...
    @overload
    def transaction[C: AsyncDbConnection](self, connection: C, *, database: str) -> AsyncOutboxTransaction[C]: ...
    def transaction(self, connection: Any, *, database: str | None = None) -> Any:
        if database is None:
            return AsyncCallerTransaction(self._core, connection, database=None)
        return AsyncOutboxTransaction(self._core, connection, database=database)

    async def call_answer[S, R](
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
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_call_answer_reply(answered, ans_meta, ans_values, call)

    @overload
    async def wait[In, T, E](self, run: TaskRunRef[In, T, E], *, max_wait: timedelta) -> TaskWaitResult[T, E]: ...
    @overload
    async def wait[In, T, E](self, run: WorkflowRunRef[In, T, E], *, max_wait: timedelta) -> WorkflowWaitResult[T, E]: ...
    async def wait(self, run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], *, max_wait: timedelta) -> Any:
        meta, values = build_wait_call(run, max_wait)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_wait_reply_run(answered, ans_meta, ans_values, run)

    @overload
    async def wait_change(
        self, run: WorkflowRunRef[object, object, object], *, after: None = None, max_wait: timedelta
    ) -> Ok[Seen[WorkflowRunState]] | WaitTimedOut[WorkflowRunStateCode] | ReadRefusal: ...
    @overload
    async def wait_change(
        self, run: WorkflowRunRef[object, object, object], *, after: ChangeToken, max_wait: timedelta
    ) -> Ok[Seen[WorkflowRunState]] | WaitTimedOut[WorkflowRunStateCode] | TokenOfAnotherRun | ReadRefusal: ...
    async def wait_change(
        self,
        run: WorkflowRunRef[object, object, object],
        *,
        after: ChangeToken | None = None,
        max_wait: timedelta,
    ) -> Any:
        meta, values = build_wait_change_call(run, after=after, max_wait=max_wait)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_wait_change_reply(answered, ans_meta, ans_values, after is not None)

    @overload
    async def wait_published[V](
        self,
        run: TaskRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: None = None,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[TaskRunStateCode] | ValueErased | ReadRefusal: ...
    @overload
    async def wait_published[V](
        self,
        run: TaskRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: ChangeToken,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[TaskRunStateCode] | TokenOfAnotherRun | ValueErased | ReadRefusal: ...
    @overload
    async def wait_published[V](
        self,
        run: WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: None = None,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[WorkflowRunStateCode] | ValueErased | ReadRefusal: ...
    @overload
    async def wait_published[V](
        self,
        run: WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
        *,
        after: ChangeToken,
        max_wait: timedelta,
    ) -> Ok[Seen[V]] | WaitTimedOut[WorkflowRunStateCode] | TokenOfAnotherRun | ValueErased | ReadRefusal: ...
    async def wait_published(
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[Any],
        *,
        after: ChangeToken | None = None,
        max_wait: timedelta,
    ) -> Any:
        meta, values = build_wait_published_call(run, published, after=after, max_wait=max_wait)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_wait_published_reply(answered, ans_meta, ans_values, run, published, after is not None)

    async def wait_reply[R](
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
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_wait_signal_reply(answered, ans_meta, ans_values, sent)

    async def wait_output(
        self, run: TaskRunRef[object, object, object], *, after: OutputPosition | None = None, max_wait: timedelta
    ) -> Ok[OutputRead] | OutputDone | WaitTimedOut[TaskRunStateCode] | ValueErased | ReadRefusal:
        meta, values = build_wait_output_call(run, after=after, max_wait=max_wait)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_wait_output_reply(answered, ans_meta, ans_values)

    @overload
    async def state(self, run: TaskRunRef[object, object, object]) -> Ok[TaskRunState] | ReadRefusal: ...
    @overload
    async def state(self, run: WorkflowRunRef[object, object, object]) -> Ok[WorkflowRunState] | ReadRefusal: ...
    async def state(self, run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> Any:
        meta, values = build_state_call(run)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_state_reply(answered, ans_meta, ans_values, run)

    async def input[In](
        self, run: TaskRunRef[In, object, object] | WorkflowRunRef[In, object, object]
    ) -> Ok[In] | ValueErased | ReadRefusal:
        meta, values = build_input_call(run)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_input_reply(answered, ans_meta, ans_values, run)

    async def published[V](
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
    ) -> Ok[V] | NotPublishedYet | ValueErased | ReadRefusal:
        meta, values = build_published_call(run, published)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_published_reply(answered, ans_meta, ans_values, run, published)

    async def attempts(self, run: TaskRunRef[object, object, object]) -> Ok[tuple[AttemptFacts, ...]] | ReadRefusal:
        meta, values = wo.encode_read_attempts(
            wo.ReadAttemptsReq(run=run.id._uuid, expected=run.task_name or None)
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_attempts_reply(answered, ans_meta, ans_values)

    async def steps(
        self, run: WorkflowRunRef[object, object, object], *, page_size: int, after: PageCursor | None = None
    ) -> Ok[Page[StepFacts]] | GraphNotBuiltYet | ReadRefusal:
        meta, values = wo.encode_read_steps(
            wo.ReadStepsReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                page=wo.ReadStepsReqPage(size=page_size, after=None if after is None else after.to_text()),
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_steps_reply(answered, ans_meta, ans_values)

    @overload
    async def step[In, T, E](
        self,
        run: WorkflowRunRef[object, object, object],
        step: str | int,
        definition: Task[In, T, E] | DatabaseStepTask[In, T, E],
    ) -> Ok[StepState[T, E]] | _StepReadRefusal: ...
    @overload
    async def step[In, T, E](
        self,
        run: WorkflowRunRef[object, object, object],
        step: str | int,
        definition: Workflow[In, T, E],
    ) -> Ok[StepState[T, E, EndJoinNotMet | ChildStepReleased]] | _StepReadRefusal: ...
    async def step(
        self,
        run: WorkflowRunRef[object, object, object],
        step: str | int,
        definition: Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any] | Workflow[Any, Any, Any],
    ) -> Any:
        meta, values = build_step_call(run, step, definition)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_step_reply(answered, ans_meta, ans_values, definition)

    @overload
    async def end_hooks(
        self, run: WorkflowRunRef[object, object, object], *, step: None = None
    ) -> Ok[EndHooksStarted] | SubjectNotEnded | ReadRefusal: ...
    @overload
    async def end_hooks(
        self, run: WorkflowRunRef[object, object, object], *, step: str | int
    ) -> Ok[EndHooksStarted] | SubjectNotEnded | StepNotRecordedYet | StepNotInGraph | GraphNotBuiltYet | ReadRefusal: ...
    async def end_hooks(
        self, run: WorkflowRunRef[object, object, object], *, step: str | int | None = None
    ) -> Any:
        meta, values = build_end_hooks_call(run, step)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_end_hooks_reply(answered, ans_meta, ans_values, step is not None)

    async def history(
        self, run: WorkflowRunRef[object, object, object], *, page_size: int, after: PageCursor | None = None
    ) -> Ok[Page[tuple[datetime, WorkflowRunEvent]]] | ReadRefusal:
        meta, values = wo.encode_read_history(
            wo.ReadHistoryReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                page=wo.ReadHistoryReqPage(size=page_size, after=None if after is None else after.to_text()),
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_history_reply(answered, ans_meta, ans_values)

    @overload
    async def cancel(
        self, run: TaskRunRef[object, object, object], *, scope: CancelScope, reason: str
    ) -> CommandResult[CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun]: ...
    @overload
    async def cancel(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState]: ...
    async def cancel(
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
            answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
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
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_cancel_workflow_run_answer)

    async def pause(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = wo.encode_pause_workflow_run(
            wo.PauseWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_workflow_run_answer)

    async def resume(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = wo.encode_resume_workflow_run(
            wo.ResumeWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_workflow_run_answer)

    async def unblock(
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
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_unblock_workflow_run_answer)

    async def fail(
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
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_fail_workflow_run_answer)

    async def request_end(
        self, run: WorkflowRunRef[object, object, object], *, window: timedelta, reason: str
    ) -> CommandResult[EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest]:
        meta, values = wo.encode_request_workflow_end(
            wo.RequestWorkflowEndReq(
                run=run.id._uuid, expected=run.workflow_name or None, window=window, reason=reason
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_request_end_reply(answered, ans_meta, ans_values)

    async def move_to_version(
        self, run: WorkflowRunRef[object, object, object], *, version: int, reason: str
    ) -> CommandResult[VersionMoveRecorded, VersionMoveRefusal]:
        meta, values = wo.encode_move_workflow_to_version(
            wo.MoveWorkflowToVersionReq(
                run=run.id._uuid, expected=run.workflow_name or None, version=version, reason=reason
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_move_to_version_reply(answered, ans_meta, ans_values)

    async def serve(self) -> Ok[WorkerStopped] | InvalidCall | DeployError | TransientError:
        stop_signal = _core.CoreStopSignal()
        loop = asyncio.get_running_loop()
        installed: list[int] = []
        for sig_name in ('SIGINT', 'SIGTERM'):
            sig = getattr(_signal_mod, sig_name, None)
            if sig is not None:
                try:
                    loop.add_signal_handler(sig, stop_signal.trigger)
                    installed.append(sig)
                except (NotImplementedError, ValueError, RuntimeError):
                    pass
        try:
            raw = await self._core.serve_async(stop_signal)
        finally:
            for sig in installed:
                try:
                    loop.remove_signal_handler(sig)
                except (NotImplementedError, ValueError, RuntimeError):
                    pass
        return decode_serve_outcome(raw)
